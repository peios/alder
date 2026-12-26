//! Whether an instance has stopped, and why.
//!
//! The thread that writes a checkpoint beside commits shares this with the
//! instance. A stop ends its work before the next step, and a step that
//! fails there stops the instance without waiting for a writer to look.
use crate::Error;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering::*};

#[derive(Default)]
pub(crate) struct Halt {
    stopped: AtomicBool,
    /// The failure that nobody has been told yet, because it happened on a
    /// thread without a caller.
    cause: Mutex<Option<Error>>,
}

impl Halt {
    #[inline]
    pub(crate) fn stopped(&self) -> bool {
        self.stopped.load(Acquire)
    }

    pub(crate) fn stop(&self) {
        self.stopped.store(true, Release);
    }

    /// Stop because of a failure that no caller has seen. [Error::Stopped]
    /// is not one: it says that somebody else has or had the cause.
    pub(crate) fn fail(&self, cause: Error) {
        if !matches!(cause, Error::Stopped) {
            let mut untold = self.cause.lock().unwrap_or_else(|e| e.into_inner());
            untold.get_or_insert(cause);
        }
        self.stop();
    }

    /// What to answer a call that a stop refuses. The first one after
    /// [Self::fail] learns the cause.
    #[cold]
    pub(crate) fn why(&self) -> Error {
        let mut untold = self.cause.lock().unwrap_or_else(|e| e.into_inner());
        untold.take().unwrap_or(Error::Stopped)
    }

    /// Put the cause in place of [Error::Stopped] if it is still untold.
    pub(crate) fn explain(&self, error: Error) -> Error {
        match error {
            Error::Stopped => self.why(),
            error => error,
        }
    }
}
