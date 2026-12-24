//! Physical restore runs before the new directory has a public name.
//! Nothing here is an in-place change of identity. Any error before
//! publication discards the entire pair and leaves the source untouched.
use super::{Anchor, DATA_START, Limits, Record, Storage, Witness, fresh_id, meta};
use crate::device::{Device, FileId};
use crate::{Error, Result};

impl Storage {
    /// Populate a fresh staging pair. The caller must recover it and check
    /// its contents before making the result available to the application.
    pub(crate) fn restore(src: &dyn Device, dst: &dyn Device, limits: Limits) -> Result<()> {
        let (base, witnesses, _, verified) = Self::inspect(src, limits)?;
        if dst.len(FileId::Data)? != 0 || dst.len(FileId::Log)? != 0 {
            return Err(Error::AlreadyExists);
        }
        let db = fresh_id()?;
        let anchor = Anchor {
            db,
            generation: 1,
            ..base.record
        };
        let proof = Witness {
            db,
            generation: 1,
            tip: verified.end,
            ..witnesses.record
        };
        dst.grow(FileId::Data, proof.data_len)?;
        dst.grow(FileId::Log, proof.log_len)?;

        // A physical restore preserves data slots and the recovery budget
        // reserved by the source. Skip the old identifiers, stale frames
        // and optional allocation map. Normal open will walk the entire
        // checkpoint since the destination has no map.
        let mut buffer = vec![0; 256 << 10];
        let (from, end) = (anchor.tip.offset, proof.tip.offset);
        // A chain that went back to the start of the log has two runs.
        let (first, second) = match verified.left {
            Some(left) => ((from, left), (anchor.tip.layout.start(), end)),
            None => ((from, end), (end, end)),
        };
        for (file, mut start, end) in [
            (FileId::Data, DATA_START, proof.data_len),
            (FileId::Log, first.0, first.1),
            (FileId::Log, second.0, second.1),
        ] {
            while start < end {
                let n = (end - start).min(buffer.len() as u64) as usize;
                src.read(file, start, &mut buffer[..n])?;
                dst.write(file, start, &buffer[..n])?;
                start += n as u64;
            }
        }

        // The primary frame can have been torn while its complete copy
        // survived in a witness. Repair only the staged copy. Also keep
        // any verified successors beyond the original durable boundary.
        if let Some((offset, frame)) = verified.repair {
            dst.write(FileId::Log, offset, &frame[..])?;
        }
        dst.sync(FileId::Log)?;
        dst.write(FileId::Log, meta::header(0), &proof.bytes())?;
        proof.write(dst, 1)?;
        dst.write(FileId::Data, meta::header(0), &anchor.bytes())?;
        anchor.write(dst, 1)?;
        Ok(())
    }
}
