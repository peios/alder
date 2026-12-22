//! Restore the allocation of sparse copies without asking the filesystem to
//! reserve all the space a second time. XFS can return ENOSPC for fallocate
//! even on a completely allocated file. SEEK_HOLE cannot distinguish holes
//! from preallocated, unwritten extents. FIEMAP can.
//!
//! Only called on an exclusively held regular file after sync and any
//! required truncation. Make known shared ranges private before relying on
//! overwrite capacity, where the filesystem can. This cannot protect against
//! a snapshot taken later, unreported sharing, a thinly provisioned device
//! or a filesystem that writes every overwrite to new blocks.

use rustix::fs::{FallocateFlags, fallocate};
use rustix::io::Errno;
use rustix::ioctl::{Opcode, Updater, ioctl, opcode};
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;

const BATCH: usize = 32;
const LAST: u32 = 1;
const UNKNOWN: u32 = 2;
const DELALLOC: u32 = 4;
const SHARED: u32 = 0x2000;

// linux/fiemap.h. The opcode encodes the header size alone.
#[repr(C)]
#[derive(Default)]
struct Header {
    start: u64,
    length: u64,
    flags: u32,
    mapped: u32,
    capacity: u32,
    reserved: u32,
}

#[repr(C)]
#[derive(Default)]
struct Extent {
    logical: u64,
    physical: u64,
    length: u64,
    reserved: [u64; 2],
    flags: u32,
    pad: [u32; 3],
}

#[repr(C)]
#[derive(Default)]
struct Map {
    header: Header,
    extents: [Extent; BATCH],
}

const FIEMAP: Opcode = opcode::read_write::<Header>(b'f', 11);
const _: () = {
    assert!(size_of::<Header>() == 32);
    assert!(size_of::<Extent>() == 56);
    assert!(size_of::<Map>() == 32 + 56 * BATCH);
};

impl Map {
    #[allow(unsafe_code)]
    fn query(&mut self, file: &File, start: u64, through: u64) -> rustix::io::Result<()> {
        self.header = Header {
            start,
            length: through - start,
            capacity: BATCH as u32,
            ..Header::default()
        };
        // SAFETY: FS_IOC_FIEMAP on a regular file takes a fiemap header
        // followed by fm_extent_count writable fiemap_extents. Both have
        // their Linux C layouts. The advertised count equals the array
        // capacity, every field is an integer (all bit patterns valid),
        // and the exclusive borrow covers this synchronous syscall.
        unsafe { ioctl(file, Updater::<FIEMAP, _>::new(self)) }
    }
}

pub(super) fn restore(file: &File, through: u64) -> io::Result<()> {
    // A sparse restore can have thousands of alternating small holes.
    // Let the filesystem fill them together when possible. st_blocks is
    // only a hint. Metadata, sharing and delayed allocation can fool it.
    if file.metadata()?.blocks().saturating_mul(512) < through
        && let Err(e) = allocate(file, 0, through, FallocateFlags::empty())
        && !matches!(
            e.kind(),
            io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
        )
    {
        return Err(e);
    }
    ranges(file, 0, through, |start, end, flags| {
        match allocate(file, start, end, flags) {
            // XFS can finish unsharing, then fail to reserve the whole
            // range again. Only accept that result if a fresh extent
            // walk proves that every byte is now privately allocated.
            Err(e)
                if flags == FallocateFlags::UNSHARE_RANGE
                    && matches!(
                        e.kind(),
                        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
                    ) =>
            {
                let mut private = true;
                ranges(file, start, end, |_, _, _| {
                    private = false;
                    Ok(())
                })?;
                if private { Ok(()) } else { Err(e) }
            }
            result => result,
        }
    })
}

fn allocate(file: &File, start: u64, end: u64, flags: FallocateFlags) -> io::Result<()> {
    loop {
        match fallocate(file, flags, start, end - start) {
            Err(Errno::INTR) => continue,
            Ok(()) => return Ok(()),
            // Zero filling would destroy user data, so a filesystem without
            // preallocation keeps what it has. One that reports sharing and
            // cannot end it (btrfs) puts every overwrite in new blocks, so
            // no reservation could hold there anyway. Refusing the file
            // would only make a copied database unopenable, and its source
            // with it, since the source's blocks are shared too. An
            // overwrite that later finds no space still stops the instance.
            Err(Errno::OPNOTSUPP | Errno::NOSYS) => return Ok(()),
            Err(e) => return Err(e.into()),
        }
    }
}

fn ranges(
    file: &File,
    mut pos: u64,
    through: u64,
    mut reserve: impl FnMut(u64, u64, FallocateFlags) -> io::Result<()>,
) -> io::Result<()> {
    let fill = FallocateFlags::empty();
    let mut map = Map::default();
    while pos < through {
        match map.query(file, pos, through) {
            Ok(()) => (),
            Err(Errno::INTR) => continue,
            // No FIEMAP support, or the sandbox blocks the ioctl. Use
            // ordinary fallocate, which is safe for existing bytes too.
            Err(Errno::NOTTY | Errno::OPNOTSUPP | Errno::NOSYS | Errno::PERM) => {
                return reserve(pos, through, fill);
            }
            Err(e) => return Err(e.into()),
        }
        let Some(batch) = map.extents.get(..map.header.mapped as usize) else {
            return Err(io::Error::other("invalid extent count"));
        };
        if batch.is_empty() {
            return reserve(pos, through, fill);
        }
        for extent in batch {
            // An extent can straddle either boundary of the query.
            let end = extent.logical.saturating_add(extent.length).min(through);
            if end <= pos || extent.length == 0 {
                return Err(io::Error::other("non-advancing extent map"));
            }
            let start = extent.logical.clamp(pos, through);
            if start > pos {
                reserve(pos, start, fill)?;
            }
            if start < end {
                if extent.flags & SHARED != 0 {
                    reserve(start, end, FallocateFlags::UNSHARE_RANGE)?;
                } else if extent.flags & (UNKNOWN | DELALLOC) != 0 {
                    reserve(start, end, fill)?;
                }
            }
            pos = end;
            if pos == through {
                return Ok(());
            }
            if extent.flags & LAST != 0 {
                return reserve(pos, through, fill);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::FileExt;

    #[cfg(not(any(target_arch = "sparc", target_arch = "sparc64")))]
    #[test]
    fn reserve_shared_extents_before_returning_a_reflinked_database() {
        let dir = super::super::tests::temp_dir();
        let source = File::create_new(dir.path().join("source")).unwrap();
        let copy = File::create_new(dir.path().join("copy")).unwrap();
        let bytes = vec![0xd7; 256 * 1024];
        let end = bytes.len() as u64;
        source.write_all_at(&bytes, 0).unwrap();
        source.sync_all().unwrap();
        match rustix::fs::ioctl_ficlone(&copy, &source) {
            Ok(()) => (),
            // ext4 and tmpfs, for example, don't support reflinks.
            Err(Errno::OPNOTSUPP | Errno::NOTTY | Errno::NOSYS | Errno::PERM) => return,
            Err(e) => panic!("clone failed: {e}"),
        }
        copy.sync_all().unwrap();
        let mut shared = 0;
        ranges(&copy, 0, end, |a, b, flags| {
            if flags == FallocateFlags::UNSHARE_RANGE {
                shared += b - a;
            }
            Ok(())
        })
        .unwrap();
        if shared == 0 {
            // A successful clone does not require physical block sharing.
            return;
        }
        // btrfs reports the sharing and cannot end it. Ask on a second clone,
        // so that the copy is still shared when `restore` meets it.
        let probe = File::create_new(dir.path().join("probe")).unwrap();
        rustix::fs::ioctl_ficlone(&probe, &source).unwrap();
        let can_unshare = !matches!(
            fallocate(&probe, FallocateFlags::UNSHARE_RANGE, 0, end),
            Err(Errno::OPNOTSUPP | Errno::NOSYS)
        );
        restore(&copy, end).unwrap();
        copy.sync_all().unwrap();
        if can_unshare {
            ranges(&copy, 0, end, |a, b, _| {
                panic!("still unreserved at {a}..{b}")
            })
            .unwrap();
        }
        for file in [&copy, &source] {
            let mut got = vec![0; bytes.len()];
            file.read_exact_at(&mut got, 0).unwrap();
            assert_eq!(got, bytes);
        }
    }

    #[test]
    fn a_refused_unshare_leaves_the_file_usable() {
        let dir = super::super::tests::temp_dir();
        let f = File::create_new(dir.path().join("plain")).unwrap();
        let bytes = vec![0x5b; 64 * 1024];
        let end = bytes.len() as u64;
        f.write_all_at(&bytes, 0).unwrap();
        f.sync_all().unwrap();
        // ext4 and tmpfs refuse the request and XFS grants it. Neither is an error.
        allocate(&f, 0, end, FallocateFlags::UNSHARE_RANGE).unwrap();
        restore(&f, end).unwrap();
        let mut got = vec![0; bytes.len()];
        f.read_exact_at(&mut got, 0).unwrap();
        assert_eq!(got, bytes);
    }

    #[test]
    fn restore_multiple_batches_of_holes_without_touching_reserved_ranges() {
        let dir = super::super::tests::temp_dir();
        let f = File::create_new(dir.path().join("sparse")).unwrap();
        let unit = f.metadata().unwrap().blksize().max(4096);
        let count = (BATCH * 3) as u64;
        let end = unit * (2 * count + 1);
        f.set_len(end).unwrap();
        for i in 0..count {
            f.write_all_at(&i.to_le_bytes(), (2 * i + 1) * unit)
                .unwrap();
        }
        f.sync_all().unwrap();
        let supported = Map::default().query(&f, 0, end).is_ok();
        if supported {
            let mut holes = Vec::new();
            ranges(&f, 0, end, |a, b, flags| {
                assert!(flags.is_empty());
                holes.push((a, b));
                Ok(())
            })
            .unwrap();
            assert!(holes.iter().all(|&(a, b)| a < b && b <= end));
            for i in 0..count {
                let offset = (2 * i + 1) * unit;
                assert!(!holes.iter().any(|&(a, b)| a <= offset && offset < b));
            }
        }
        restore(&f, end).unwrap();
        f.sync_all().unwrap();
        if supported && f.metadata().unwrap().blocks() * 512 >= end {
            ranges(&f, 0, end, |a, b, _| {
                panic!("tried to reserve {a}..{b} again")
            })
            .unwrap();
        }
        for i in 0..count {
            let mut got = [0; 8];
            f.read_exact_at(&mut got, (2 * i + 1) * unit).unwrap();
            assert_eq!(got, i.to_le_bytes());
        }
    }
}
