//! A host-managed control for engines that can benefit from grouping.
//! Each client submits one prepared rename request. Whoever leads the
//! queue runs one batch of requests in order with read-your-writes, and
//! replies only after the single enclosing transaction has committed.
//! Every rename is valid in every serial order in this trace. There are
//! no arbitrary callbacks or independently failing business conditions.
use crate::engines::Engine;
use crate::workload::{Config, Op};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::mpsc::{SyncSender, sync_channel};

#[derive(Default)]
pub struct GroupWriter {
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    active: bool,
    ready: VecDeque<(Op, SyncSender<Reply>)>,
}

enum Reply {
    Committed,
    Lead,
}

struct Turn<'a>(&'a GroupWriter);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut queue = self.0.queue.lock().unwrap();
        if std::thread::panicking() {
            // Wake followers even if a workload assertion failed.
            queue.ready.clear();
        }
        if let Some((_, next)) = queue.ready.pop_front() {
            next.send(Reply::Lead).unwrap();
        } else {
            queue.active = false;
        }
    }
}

impl GroupWriter {
    /// Returns one only for the client that committed this batch.
    pub fn submit(&self, db: &impl Engine, cfg: &Config, op: Op) -> u64 {
        let mut queue = self.queue.lock().unwrap();
        if queue.active {
            let (send, wait) = sync_channel(1);
            queue.ready.push_back((op, send));
            drop(queue);
            if matches!(wait.recv().unwrap(), Reply::Committed) {
                return 0;
            }
            queue = self.queue.lock().unwrap();
        } else {
            queue.active = true;
        }
        let _turn = Turn(self);
        let n = queue.ready.len().min(cfg.group - 1);
        let followers: Vec<_> = queue.ready.drain(..n).collect();
        drop(queue);
        // This is the only writer, so a conflict would indicate a broken
        // assumption about the baseline. Never suppress such a failure.
        assert!(db.write(cfg.durable, |tx| {
            op.apply(tx, cfg);
            for (next, _) in &followers {
                next.apply(tx, cfg);
            }
        }));
        for (_, send) in followers {
            send.send(Reply::Committed).unwrap();
        }
        1
    }
}
