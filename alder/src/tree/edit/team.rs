//! Independent bottom-up edits on the submitters already waiting for a
//! group. Workers never publish, validate transactions, or mutate storage.
//! Their input is a contiguous set of complete child subtrees. Rebuilding
//! parents in their original order is essential for deterministic replay.
use super::*;
use crate::format::Originals;
use std::ops::Range;

/// One or two levels of resident routing nodes. A recently split root may
/// have only two children. Keep their boundaries even when dividing up the
/// next level, since the ordinary editor packs each branch independently.
struct Frontier {
    children: Arc<[Child]>,
    widths: Vec<usize>,
}

struct Section {
    children: Arc<[Child]>,
    edges: Range<usize>,
    edits: Range<usize>,
    depth: usize,
    plan: usize,
    history: usize,
    epoch: u32,
}

struct Piece {
    // None here means untouched. Some(Empty) removes the child.
    replacements: Vec<Option<Rewritten>>,
    used: usize,
    retired: Vec<u64>,
    replaced: Vec<Frozen>,
    before: Originals,
}

impl Frontier {
    fn new(top: &Branch) -> Self {
        let mut children = Vec::new();
        let mut widths = Vec::new();
        if top.len() < 10 {
            for edge in top.iter() {
                let Link::Dirty(node) = &edge.target else {
                    break;
                };
                let NodeKind::Branch(branch) = &node.kind else {
                    break;
                };
                widths.push(branch.len());
                children.extend(branch.iter().cloned());
            }
        }
        if widths.len() != top.len() {
            widths.clear();
            children.clear();
            children.extend(top.iter().cloned());
        }
        Self {
            children: children.into(),
            widths,
        }
    }

    /// Prefer a contiguous split with similar copying cost. Keep small
    /// slices on the adjacent worker and use one writer for a single hot
    /// subtree. Weights influence scheduling only, never eligibility.
    fn splits(&self, rows: &[Edit<'_>], helpers: usize) -> Vec<(usize, usize)> {
        let lanes = (helpers + 1).min(self.children.len());
        let mut split = vec![(0, 0)];
        if lanes < 2 {
            return split;
        }
        let mut cuts = Vec::with_capacity(self.children.len() + 1);
        cuts.push((0, 0, 0u64));
        let mut weight = 0u64;
        let mut prev = 0;
        for i in 1..=self.children.len() {
            let offset = self.children.get(i).map_or(rows.len(), |child| {
                rows.partition_point(|(k, _)| *k < child.minimum.as_ref())
            });
            for (k, v) in &rows[prev..offset] {
                weight += (224 + k.len() + v.map_or(0, |val| val.len().min(4096))) as u64;
            }
            cuts.push((i, offset, weight));
            prev = offset;
        }
        for i in 1..lanes {
            let goal = weight * i as u64 / lanes as u64;
            let &(edge, index, _) = cuts
                .iter()
                .min_by_key(|(_, _, v)| v.abs_diff(goal))
                .unwrap();
            if index > split.last().unwrap().1 + 64 && index + 64 < rows.len() {
                split.push((edge, index));
            }
        }
        split.push((self.children.len(), rows.len()));
        split
    }

    /// The frontier may have opened the second level without a call to
    /// `rewrite`. A frozen branch there that is rebuilt leaves the tree, as
    /// its checkpointed page would on replay.
    fn rebuild(
        &self,
        top: &Branch,
        changes: Vec<Option<Rewritten>>,
        left: &mut usize,
        epoch: u32,
        replaced: &mut Vec<Frozen>,
    ) -> Result<Rewritten> {
        assert_eq!(changes.len(), self.children.len());
        let mut parts = changes.into_iter();
        let mut edges = Vec::with_capacity(top.len());
        let mut original = self.children.iter();
        let apply = |dest: &mut Vec<Child>, old: &mut std::slice::Iter<'_, Child>, part| {
            let child = old.next().unwrap();
            match part {
                Some(replacement) => Rewritten::extend_into(replacement, dest),
                None => dest.push(child.clone()),
            }
        };
        if self.widths.is_empty() {
            for part in parts {
                apply(&mut edges, &mut original, part);
            }
        } else {
            for (i, &len) in self.widths.iter().enumerate() {
                // Untouched parent pages are shared and have no new
                // planning cost. A touched page must be billed in full.
                if parts.as_slice()[..len].iter().all(Option::is_none) {
                    edges.push(top[i].clone());
                    parts.nth(len - 1);
                    original.nth(len - 1);
                } else {
                    retire_frozen(&top[i].target, epoch, left, replaced)?;
                    let mut sub = Vec::with_capacity(len);
                    for part in parts.by_ref().take(len) {
                        apply(&mut sub, &mut original, part);
                    }
                    parents(sub, left, epoch)?.extend_into(&mut edges);
                }
            }
        }
        parents(edges, left, epoch)
    }
}

impl Section {
    fn run(
        &self,
        src: &Input<'_>,
        changes: &Changes,
        mut rows: &[Edit<'_>],
        buffers: &mut Buffers,
    ) -> Result<Option<Piece>> {
        let mut patch = Patch {
            src,
            buffers,
            remaining: self.plan,
            epoch: self.epoch,
            retired: Vec::new(),
            replaced: Vec::new(),
            capture: capture::Capture::piece(
                changes,
                self.edits.start,
                self.edits.len(),
                self.history,
            ),
        };
        let mut replacements = Vec::with_capacity(self.edges.len());
        for i in self.edges.clone() {
            let n = if i + 1 == self.edges.end {
                rows.len()
            } else {
                rows.partition_point(|(k, _)| *k < self.children[i + 1].minimum.as_ref())
            };
            let edge = &self.children[i];
            replacements.push(if n == 0 {
                None
            } else {
                match patch.rewrite(&edge.target, Some(&edge.minimum), &rows[..n], self.depth) {
                    Ok(r) => Some(r),
                    Err(Error::Pressure(crate::Pressure::Planning { .. })) => return Ok(None),
                    Err(e) => return Err(e),
                }
            });
            rows = &rows[n..];
        }
        let Some(before) = patch.capture.take_piece() else {
            return Ok(None);
        };
        assert_eq!(before.len(), self.edits.len());
        Ok(Some(Piece {
            replacements,
            used: self.plan - patch.remaining,
            retired: patch.retired,
            replaced: patch.replaced,
            before,
        }))
    }
}

impl Patch<'_, '_> {
    #[inline(never)]
    pub(super) fn parallel(
        &mut self,
        top: &Branch,
        rows: &[Edit<'_>],
    ) -> Result<Option<Rewritten>> {
        let Some(helper) = &self.src.help else {
            return Ok(None);
        };
        let frontier = Frontier::new(top);
        let split = frontier.splits(rows, helper.tree_helpers());
        let lanes = split.len() - 1;
        if lanes < 2 {
            return Ok(None);
        }
        // Division can reject a skewed input. Retry it serially after
        // dropping all partial plans, with the original pooled budget.
        let plan = self.remaining / lanes;
        let history = self.capture.quota() / lanes;
        let section = |i: usize| Section {
            children: frontier.children.clone(),
            edges: split[i].0..split[i + 1].0,
            edits: split[i].1..split[i + 1].1,
            depth: if frontier.widths.is_empty() { 1 } else { 2 },
            plan,
            history,
            epoch: self.epoch,
        };
        let mut waiting = Vec::with_capacity(lanes - 1);
        for i in 1..lanes {
            let part = section(i);
            let mut spare = self.buffers.split(lanes - i + 1);
            waiting.push(helper.submit(i - 1, move |pager, changes| {
                let rows: Vec<_> = changes
                    .iter()
                    .skip(part.edits.start)
                    .take(part.edits.len())
                    .map(|(k, v)| (k.as_ref(), v.as_ref()))
                    .collect();
                part.run(&pager.into(), changes, &rows, &mut spare)
            }));
        }

        // Join *all* work even on failure. Never drop an I/O error from
        // another section on the serial fallback path.
        let mut all = Vec::with_capacity(lanes);
        all.push(section(0).run(
            self.src,
            helper.changes(),
            &rows[..split[1].1],
            self.buffers,
        ));
        for wait in waiting {
            all.push(wait.recv().unwrap_or_else(|_| {
                Err(Error::Io(std::io::Error::other(
                    "tree preparation interrupted",
                )))
            }));
        }
        let pieces = all.into_iter().collect::<Result<Vec<_>>>()?;
        let Some(pieces) = pieces.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };

        let mut children = Vec::with_capacity(frontier.children.len());
        for part in pieces {
            self.remaining -= part.used;
            self.retired.extend(part.retired);
            self.replaced.extend(part.replaced);
            self.capture.join(part.before);
            children.extend(part.replacements);
        }
        frontier
            .rebuild(
                top,
                children,
                &mut self.remaining,
                self.epoch,
                &mut self.replaced,
            )
            .map(Some)
    }
}
