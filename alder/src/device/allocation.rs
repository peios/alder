//! Restore the allocation of sparse copies without asking the filesystem to
//! reserve all the space a second time. XFS can return ENOSPC for fallocate
//! even on a completely allocated file. SEEK_HOLE cannot distinguish holes
//! from preallocated, unwritten extents. FIEMAP can.
//!
//! Only called on an exclusively held regular file after sync and any
//! required truncation. Shared extents and thin provisioning still require
//! external headroom. See the file backend's storage assumptions.

use rustix::fs::{FallocateFlags, fallocate};
use rustix::io::Errno;
use rustix::ioctl::{Opcode, Updater, ioctl, opcode};
use std::fs::File;
use std::io;

const BATCH: usize = 32;
const LAST: u32 = 1;
const UNKNOWN: u32 = 2;
const DELALLOC: u32 = 4;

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
    gaps(file, through, |start, end| {
        loop {
            match fallocate(file, FallocateFlags::empty(), start, end - start) {
                Err(Errno::INTR) => continue,
                // Preserve the existing policy on filesystems without
                // preallocation. Zero filling here would destroy user data.
                Ok(()) | Err(Errno::OPNOTSUPP | Errno::NOSYS) => return Ok(()),
                Err(e) => return Err(e.into()),
            }
        }
    })
}

fn gaps(
    file: &File,
    through: u64,
    mut reserve: impl FnMut(u64, u64) -> io::Result<()>,
) -> io::Result<()> {
    let mut map = Map::default();
    let mut pos = 0;
    while pos < through {
        match map.query(file, pos, through) {
            Ok(()) => (),
            Err(Errno::INTR) => continue,
            // No FIEMAP support, or the sandbox blocks the ioctl. Use
            // ordinary fallocate, which is safe for existing bytes too.
            Err(Errno::NOTTY | Errno::OPNOTSUPP | Errno::NOSYS | Errno::PERM) => {
                return reserve(pos, through);
            }
            Err(e) => return Err(e.into()),
        }
        let Some(batch) = map.extents.get(..map.header.mapped as usize) else {
            return Err(io::Error::other("invalid extent count"));
        };
        if batch.is_empty() {
            return reserve(pos, through);
        }
        for extent in batch {
            // An extent can straddle either boundary of the query.
            let end = extent.logical.saturating_add(extent.length).min(through);
            if end <= pos || extent.length == 0 {
                return Err(io::Error::other("non-advancing extent map"));
            }
            if extent.flags & (UNKNOWN | DELALLOC) != 0 {
                reserve(pos, end)?;
            } else if extent.logical > pos {
                reserve(pos, extent.logical.min(through))?;
            }
            pos = end;
            if pos == through {
                return Ok(());
            }
            if extent.flags & LAST != 0 {
                return reserve(pos, through);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{FileExt, MetadataExt};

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
            let mut ranges = Vec::new();
            gaps(&f, end, |a, b| {
                ranges.push((a, b));
                Ok(())
            })
            .unwrap();
            assert!(ranges.iter().all(|&(a, b)| a < b && b <= end));
            for i in 0..count {
                let offset = (2 * i + 1) * unit;
                assert!(!ranges.iter().any(|&(a, b)| a <= offset && offset < b));
            }
        }
        restore(&f, end).unwrap();
        f.sync_all().unwrap();
        if supported && f.metadata().unwrap().blocks() * 512 >= end {
            gaps(&f, end, |a, b| panic!("tried to reserve {a}..{b} again")).unwrap();
        }
        for i in 0..count {
            let mut got = [0; 8];
            f.read_exact_at(&mut got, (2 * i + 1) * unit).unwrap();
            assert_eq!(got, i.to_le_bytes());
        }
    }
}
