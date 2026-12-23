//! Resident branches share small runs of edges. A change to one child
//! therefore does not touch the reference counts of every other subtree.
//! Runs are private to memory. They never affect page boundaries or disk
//! layout, and a split or minimum-key change still uses the normal packer.
use super::{Child, Counts, Link, Node, NodeKind};
use std::cmp::Ordering;
use std::ops::Index;
use std::sync::Arc;

const RUN: usize = 8;

#[derive(Clone)]
pub(super) struct Branch {
    runs: Box<[Run]>,
    // The first four bytes after the common prefix, in numeric sort order.
    // A head can narrow a search but can never prove equality.
    heads: Arc<[u32]>,
    prefix: usize,
}

#[inline]
fn head(bytes: &[u8]) -> u32 {
    if bytes.len() >= 4 {
        return u32::from_be_bytes(bytes[..4].try_into().unwrap());
    }
    let mut pad = [0; 4];
    pad[..bytes.len()].copy_from_slice(bytes);
    u32::from_be_bytes(pad)
}

#[derive(Clone)]
struct Run {
    edges: Arc<[Child]>,
    local: usize,
    shared: usize,
    dirty: u64,
    /// Counted for `epoch` alone. A branch of a later epoch that still
    /// shares this run finds nothing fresh in it.
    fresh: u64,
    epoch: u32,
    height: u8,
}

impl Run {
    fn new(edges: Arc<[Child]>, epoch: u32) -> Self {
        let mut run = Self {
            edges,
            local: 0,
            shared: 0,
            dirty: 0,
            fresh: 0,
            epoch,
            height: 0,
        };
        run.local = size_of::<Run>()
            + 16
            + run
                .edges
                .iter()
                .map(|e| size_of::<Child>() + 16 + e.minimum.len())
                .sum::<usize>();
        run.recount(epoch);
        run
    }

    fn recount(&mut self, epoch: u32) {
        self.shared = 0;
        self.dirty = 0;
        self.fresh = 0;
        self.epoch = epoch;
        self.height = 0;
        for child in self.edges.iter() {
            let (count, bytes) = child.target.cost();
            self.shared += bytes;
            self.dirty += count;
            self.fresh += child.target.fresh(epoch);
            self.height = self.height.max(child.target.height());
        }
    }
}

impl Index<usize> for Branch {
    type Output = Child;
    fn index(&self, index: usize) -> &Child {
        &self.runs[index / RUN].edges[index % RUN]
    }
}

impl Branch {
    pub(super) fn new(children: Vec<Child>, epoch: u32) -> Self {
        debug_assert!(!children.is_empty());
        let mut runs = Vec::with_capacity(children.len().div_ceil(RUN));
        let prefix = children[0]
            .minimum
            .iter()
            .zip(children.last().unwrap().minimum.iter())
            .take_while(|(a, b)| a == b)
            .count();
        let heads: Arc<[u32]> = children
            .iter()
            .map(|c| head(&c.minimum[prefix..]))
            .collect();
        let mut source = children.into_iter();
        while source.len() != 0 {
            runs.push(Run::new(source.by_ref().take(RUN).collect(), epoch));
        }
        Self {
            runs: runs.into_boxed_slice(),
            heads,
            prefix,
        }
    }

    #[cfg(test)]
    pub(super) fn overhead(n: usize) -> usize {
        16 + n * 4 + n.div_ceil(RUN) * (size_of::<Run>() + 16)
    }

    pub(super) fn len(&self) -> usize {
        self.heads.len()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Child> {
        self.runs.iter().flat_map(|r| r.edges.iter())
    }

    pub(super) fn unshared(&self) -> impl Iterator<Item = &Child> {
        self.runs
            .iter()
            .filter(|r| Arc::strong_count(&r.edges) == 1)
            .flat_map(|r| r.edges.iter())
    }

    // Route to the greatest lower bound, clamping a new minimum to
    // child zero. Trailing zeros in a short key may be padding or data.
    pub(super) fn route(&self, key: &[u8]) -> usize {
        // For a small branch the extra probe costs more than it avoids.
        if self.len() <= 32 {
            return self.full_search(key, self.len());
        }
        let prefix = &self[0].minimum[..self.prefix];
        match key[..key.len().min(self.prefix)].cmp(prefix) {
            Ordering::Less => return 0,
            Ordering::Greater => return self.len() - 1,
            Ordering::Equal => (),
        }
        let probe = head(&key[self.prefix..]);
        let k = self
            .heads
            .partition_point(|&h| h <= probe)
            .saturating_sub(1);
        if self.heads[k] != probe || self[k].minimum.as_ref() <= key {
            return k;
        }
        if k == 0 || self.heads[k - 1] != probe {
            return k.saturating_sub(1);
        }
        // At least two separators share this head. We already know the
        // rightmost full key was too large.
        self.full_search(key, k)
    }

    fn full_search(&self, key: &[u8], mut hi: usize) -> usize {
        let mut lo = 0;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self[mid].minimum.as_ref() <= key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.saturating_sub(1)
    }

    pub(super) fn replace(&mut self, index: usize, next: Link, epoch: u32) {
        let run = &mut self.runs[index / RUN];
        Arc::make_mut(&mut run.edges)[index % RUN].target = next;
        run.recount(epoch);
    }

    /// Bytes charged to the nodes below this branch.
    pub(super) fn shared(&self) -> usize {
        self.runs.iter().map(|r| r.shared).sum()
    }

    /// Replace links run by run, where `next` gives a replacement. A run
    /// with nothing below it from before `epoch` is passed over unread, and a
    /// changed run is counted once.
    pub(super) fn relink(
        &mut self,
        epoch: u32,
        mut next: impl FnMut(&Link) -> crate::Result<Option<Link>>,
    ) -> crate::Result<()> {
        for run in self.runs.iter_mut() {
            let fresh = if run.epoch == epoch { run.fresh } else { 0 };
            if run.dirty == fresh {
                continue;
            }
            let mut changed = false;
            for i in 0..run.edges.len() {
                if let Some(link) = next(&run.edges[i].target)? {
                    Arc::make_mut(&mut run.edges)[i].target = link;
                    changed = true;
                }
            }
            if changed {
                run.recount(epoch);
            }
        }
        Ok(())
    }

    /// Charge a whole logical branch even when its runs are shared.
    pub(super) fn finish(self, epoch: u32) -> (Node, usize) {
        let mut local = size_of::<Node>() + 16 + 16 + size_of_val(&*self.heads);
        let mut shared = 0;
        let mut dirty = 1;
        let mut fresh = 1;
        let mut height = 0;
        for r in &self.runs {
            local += r.local;
            shared += r.shared;
            dirty += r.dirty;
            if r.epoch == epoch {
                fresh += r.fresh;
            }
            height = height.max(r.height);
        }
        let counts = Counts {
            dirty,
            fresh,
            memory: local + shared,
        };
        (
            Node::new(
                NodeKind::Branch(self),
                height.saturating_add(1),
                epoch,
                counts,
            ),
            local,
        )
    }
}
