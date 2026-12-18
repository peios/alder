//! Overlap packing and hashing with the writes of a large checkpoint.
//! Only the caller chooses slots and constructs pointers. A single helper
//! receives immutable copies in order and must finish before the data sync.
use super::{BLOCK_SIZE, Device, FileId, RUN_PAGES, Writeback};
use crate::{Error, Result};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread;

// Fill, write and return a buffer without allocating per page. Keep at
// most 192 KiB of page bytes, including work being sent to the device.
const BATCH: usize = RUN_PAGES * BLOCK_SIZE;
const BUFFERS: usize = 3;

#[derive(Default)]
struct Batch {
    bytes: Vec<u8>,
    runs: Vec<(u64, usize)>,
}

impl Batch {
    fn write(&mut self, device: &dyn Device, hints: &mut Writeback) -> Result<()> {
        let mut rest = self.bytes.as_slice();
        for (offset, len) in self.runs.drain(..) {
            let (run, tail) = rest.split_at(len);
            device.write(FileId::Data, offset, run)?;
            if let Some((start, size)) = hints.sent(offset, len) {
                device.start_writeback(start, size)?;
            }
            rest = tail;
        }
        debug_assert!(rest.is_empty());
        self.bytes.clear();
        Ok(())
    }
}

pub(super) struct Queue {
    batch: Batch,
    limit: usize,
    submit: SyncSender<Batch>,
    free: Receiver<Batch>,
}

impl Queue {
    pub(super) fn push(&mut self, addr: u64, bytes: &[u8; BLOCK_SIZE]) -> Result<()> {
        if self.batch.bytes.len() == BATCH {
            self.submit
                .send(std::mem::take(&mut self.batch))
                .map_err(|_| Error::Stopped)?;
            self.batch = self.free.recv().map_err(|_| Error::Stopped)?;
        }
        if let Some((first, len)) = self.batch.runs.last_mut()
            && *len < self.limit
            && *first + *len as u64 == addr
        {
            *len += BLOCK_SIZE;
        } else {
            self.batch.runs.push((addr, BLOCK_SIZE));
        }
        self.batch.bytes.extend_from_slice(bytes);
        Ok(())
    }

    pub(super) fn finish(self) -> Result<()> {
        if !self.batch.bytes.is_empty() {
            self.submit.send(self.batch).map_err(|_| Error::Stopped)?;
        }
        Ok(())
    }
}

pub(super) fn run<T>(
    device: &dyn Device,
    coalesce: bool,
    emit: impl FnOnce(Option<Box<Queue>>) -> Result<T>,
) -> Result<T> {
    thread::scope(|scope| {
        let (submit, pending) = sync_channel::<Batch>(BUFFERS);
        let (recycle, free) = sync_channel(BUFFERS);
        // Every buffer is either in one channel or held by one endpoint.
        // Both channels can hold all of them, even if the other end stops.
        for _ in 1..BUFFERS {
            recycle.send(Batch::default()).unwrap();
        }
        let worker = thread::Builder::new().spawn_scoped(scope, move || -> Result<()> {
            let mut hints = Writeback::default();
            for mut batch in pending {
                batch.write(device, &mut hints)?;
                // The caller can finish producing before we finish writing.
                // Drain all outstanding work even after it drops the pool.
                let _ = recycle.send(batch);
            }
            Ok(())
        });
        let Ok(worker) = worker else {
            // No page has been emitted. We can still run on the caller.
            return emit(None);
        };
        let result = emit(Some(Box::new(Queue {
            batch: Batch::default(),
            limit: if coalesce {
                RUN_PAGES * BLOCK_SIZE
            } else {
                BLOCK_SIZE
            },
            submit,
            free,
        })));
        // A closed channel on the caller side can conceal the I/O error.
        // Report that error before considering the caller's result.
        worker.join().unwrap()?;
        result
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::device::FileId::Data;
    use crate::fault::{Call, Fault, FaultDevice, Image};
    use std::io::ErrorKind;

    fn write(d: &dyn Device, pages: usize, coalesce: bool) -> Result<()> {
        run(d, coalesce, |queue| {
            let mut queue = queue.expect("test requires the worker");
            for n in 0..pages {
                // Holes across runs, in the middle and at the end of buffers.
                let at = n + n / 23;
                queue.push((at * BLOCK_SIZE) as u64, &[(1 + n % 255) as u8; BLOCK_SIZE])?;
            }
            queue.finish()
        })
    }

    #[test]
    fn no_batch_loss_or_writes_into_holes() -> Result<()> {
        for coalesce in [false, true] {
            for n in [0, 1, 16, 23, 32, 33, 95, 96, 97, 379] {
                let d = FaultDevice::new(Image::empty());
                let mut want = vec![0xdb; (n + n / 23 + 1) * BLOCK_SIZE];
                d.grow(Data, want.len() as u64)?;
                d.write(Data, 0, &want)?;
                for i in 0..n {
                    let start = (i + i / 23) * BLOCK_SIZE;
                    want[start..start + BLOCK_SIZE].fill((1 + i % 255) as u8);
                }
                write(&d, n, coalesce)?;
                assert!(
                    d.image().read(Data, 0, want.len()) == want,
                    "{coalesce} {n}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn report_the_first_io_error_even_if_the_producer_is_waiting_or_done() -> Result<()> {
        let n = 131;
        let size = ((n + n / 23) * BLOCK_SIZE) as u64;
        for coalesce in [false, true] {
            let ok = FaultDevice::new(Image::empty());
            ok.grow(Data, size)?;
            write(&ok, n, coalesce)?;
            let writes = ok.calls().len() - 1;
            if coalesce {
                assert!(writes < n);
            } else {
                assert_eq!(writes, n);
            }
            for k in [0, 1, 3, writes / 2, writes - 1] {
                let d = FaultDevice::new(Image::empty());
                d.grow(Data, size)?;
                d.inject(
                    Fault::on(Call::Write)
                        .after(k)
                        .kind(ErrorKind::WriteZero)
                        .partial(512),
                );
                let result = write(&d, n, coalesce);
                assert!(matches!(result, Err(Error::Io(e)) if e.kind() == ErrorKind::WriteZero));
                assert_eq!(d.calls().len(), 2 + k);
            }
        }
        Ok(())
    }
}
