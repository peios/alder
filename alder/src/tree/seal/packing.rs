//! Pack adjacent dirty leaves before a checkpoint resets the redo chain.
//! Private staging can also use this path. Never change splits during replay.
use super::{
    Block, Branch, Kind, Link, NodeKind, Output, Page, Result, Sink, SplitEntry, put_page,
};
use crate::tree::{Child, edit::fitting_prefix};
use std::ops::Range;

// Rows taken into one run, and planned under one branch. They bound the
// scratch and the fit searches that a single parent can cause.
const RUN_ROWS: usize = 1024;
const BRANCH_ROWS: usize = 4 * RUN_ROWS;

/// Sibling leaves `start..end` become the new leaves `groups`.
struct Run {
    start: usize,
    end: usize,
    groups: Range<usize>,
}

/// Each new leaf contributes its minimum to the parent.
struct Group<'a> {
    rows: usize,
    separator: SplitEntry<'a>,
}

// Repartition runs of adjacent leaves that are already being rewritten,
// wherever they fit in fewer pages. Never read or move a clean neighbour,
// and keep each run's first minimum. Plan and check the whole parent before
// the first write, so a refusal falls back without wasting a slot.
#[inline(never)]
pub(super) fn pack_runs(
    sink: &mut impl Sink,
    edges: &Branch,
    depth: usize,
    saved: &mut u64,
) -> Result<Option<Block>> {
    let mut runs = Vec::new();
    let mut groups = Vec::new();
    let mut scratch = Vec::new();
    let mut budget = BRANCH_ROWS;
    let mut i = 0;
    while i < edges.len() && budget > 0 {
        let (end, rows, used) = run_from(edges, i, budget.min(RUN_ROWS));
        let whole = i == 0 && end == edges.len() && end >= 4;
        if end > i + 1 && may_fit(end - i, rows, used, whole) {
            budget -= rows;
            fill(&mut scratch, edges, i..end);
            if let Some(planned) = plan(&mut groups, &scratch, &edges[i].minimum, end - i, whole) {
                runs.push(Run {
                    start: i,
                    end,
                    groups: planned,
                });
            }
        }
        i = end.max(i + 1);
    }
    if runs.is_empty() {
        return Ok(None);
    }
    // New separator keys can be longer, and a changed entry can shorten
    // the parent's shared prefix. Check the complete parent.
    let mut parent = Vec::with_capacity(edges.len());
    let mut next = runs.iter().peekable();
    let mut i = 0;
    while i < edges.len() {
        if let Some(run) = next.next_if(|r| r.start == i) {
            parent.extend(groups[run.groups.clone()].iter().map(|g| g.separator));
            i = run.end;
        } else {
            parent.push(SplitEntry {
                key_head: &edges[i].minimum,
                key_tail: &[],
                value: &[0; Block::WIDTH],
                overflow: false,
            });
            i += 1;
        }
    }
    if !Page::fits_split(&parent) {
        return Ok(None);
    }
    // Write in key order, so new leaves stay next to their dirty siblings.
    let mut pointers = Vec::with_capacity(parent.len());
    let mut next = runs.iter().peekable();
    let mut i = 0;
    while i < edges.len() {
        if let Some(run) = next.next_if(|r| r.start == i) {
            // When all the siblings are in this run, the planning pass
            // already left exactly their rows in scratch.
            if run.start != 0 || run.end != edges.len() {
                fill(&mut scratch, edges, run.start..run.end);
            }
            let mut rest = scratch.as_slice();
            for leaf in &groups[run.groups.clone()] {
                let (group, tail) = rest.split_at(leaf.rows);
                pointers.push(put_page(sink, Kind::Leaf, group, 1)?.encode());
                rest = tail;
            }
            debug_assert!(rest.is_empty());
            *saved += (run.end - run.start - run.groups.len()) as u64;
            i = run.end;
        } else {
            let target = &edges[i].target;
            pointers.push(target.seal(sink, depth, &mut Output::Exact)?.encode());
            i += 1;
        }
    }
    for (entry, ptr) in parent.iter_mut().zip(&pointers) {
        entry.value = ptr;
    }
    put_page(sink, Kind::Branch, &parent, 2).map(Some)
}

// The end of the run of plain dirty leaves from `i`, with its row count
// and the bytes its pages use.
fn run_from(edges: &Branch, i: usize, cap: usize) -> (usize, usize, usize) {
    let (mut end, mut rows, mut used) = (i, 0, 0);
    while end < edges.len() {
        let Some(page) = plain(&edges[end]) else {
            break;
        };
        if rows + page.len() > cap {
            break;
        }
        rows += page.len();
        used += page.used();
        end += 1;
    }
    (end, rows, used)
}

// Whether `leaves` might fit in one page fewer at their fill limit, before
// taking any rows. A refused run is skipped whole, not searched in parts.
// Two rows always share a page if they fit, whatever their size.
fn may_fit(leaves: usize, rows: usize, used: usize, whole: bool) -> bool {
    let room = (leaves - 1) * crate::format::BLOCK_SIZE;
    if whole {
        used <= room
    } else {
        used * 5 <= room * 4 || rows <= 2 * (leaves - 1)
    }
}

fn plain(edge: &Child) -> Option<&Page> {
    let Link::Dirty(node) = &edge.target else {
        return None;
    };
    let NodeKind::Leaf(leaf) = &node.kind else {
        return None;
    };
    (leaf.pending.is_empty() && leaf.suffixes.is_empty()).then_some(&leaf.page)
}

fn fill<'a>(entries: &mut Vec<SplitEntry<'a>>, edges: &'a Branch, run: Range<usize>) {
    entries.clear();
    for page in run.map(|i| plain(&edges[i]).expect("run of plain leaves")) {
        for j in 0..page.len() {
            let (key_head, key_tail) = page.key_parts(j);
            entries.push(SplitEntry {
                key_head,
                key_tail,
                value: page.value(j),
                overflow: page.overflow(j),
            });
        }
    }
}

// Add groups for `entries` only if there are fewer than `limit` and
// the first still starts at the run's minimum. `whole` marks a run
// over every child of a parent with at least four.
fn plan<'a>(
    groups: &mut Vec<Group<'a>>,
    entries: &[SplitEntry<'a>],
    minimum: &[u8],
    limit: usize,
    whole: bool,
) -> Option<Range<usize>> {
    let first = entries.first()?;
    if first.key_head.len() + first.key_tail.len() != minimum.len()
        || !minimum.starts_with(first.key_head)
        || !minimum.ends_with(first.key_tail)
    {
        return None;
    }
    let start = groups.len();
    let mut rest = entries;
    while let Some(first) = rest.first() {
        if groups.len() - start + 1 >= limit {
            groups.truncate(start);
            return None;
        }
        let n = group_len(rest, whole);
        groups.push(Group {
            rows: n,
            separator: SplitEntry {
                value: &[0; Block::WIDTH],
                overflow: false,
                ..*first
            },
        });
        rest = &rest[n..];
    }
    Some(start..groups.len())
}

fn group_len(rest: &[SplitEntry<'_>], whole: bool) -> usize {
    let n = fitting_prefix(rest);
    if whole {
        // On pages with at least six rows, leave space for one more
        // typical insert. Filling every page makes random additions split
        // most of the new tree. Keep the final page together if it fits.
        return if n >= 6 && n < rest.len() { n - 1 } else { n };
    }
    // Partial runs sit among clean pages that keep growing. Pack them no
    // denser than the edit's own split rule, or later inserts split them
    // again into lopsided pages. Estimate the capacity of a final group.
    let capacity = if n < rest.len() {
        n
    } else {
        Page::split_len(rest).map_or(n, |len| n * crate::page::SIZE / len)
    };
    n.min((capacity * 4 / 5).max(2))
}
