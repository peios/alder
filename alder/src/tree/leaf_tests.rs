//! Resident leaves hold their page rounded to the allocation unit.
use super::*;
use crate::format::Changes;
use crate::page::ALLOCATION_UNIT;

fn leaves<'a>(link: &'a Link, out: &mut Vec<&'a Arc<Node>>) {
    let Link::Dirty(node) = link else { return };
    match &node.kind {
        NodeKind::Leaf(leaf) => {
            out.push(node);
            for suffix in leaf.suffixes.iter() {
                leaves(suffix, out);
            }
        }
        NodeKind::Branch(edges) => {
            for edge in edges.iter() {
                leaves(&edge.target, out);
            }
        }
    }
}

fn resident(tree: &Tree) -> Vec<&Arc<Node>> {
    let mut out = Vec::new();
    if let Some(root) = &tree.root {
        leaves(root, &mut out);
    }
    out
}

fn leaf(node: &Node) -> &Leaf {
    let NodeKind::Leaf(leaf) = &node.kind else {
        unreachable!()
    };
    leaf
}

/// Physical allocations can shrink while the logical charge stays fixed.
fn check_allocation(tree: &Tree) {
    for node in resident(tree) {
        let leaf = leaf(node);
        let size = size_of_val(leaf);
        assert_eq!(size, size_of::<Leaf<[u8; 0]>>() + leaf.page.allocation());
        assert_eq!(size_of_val(&leaf.page), leaf.page.allocation());
        if leaf.pending.is_empty() && leaf.suffixes.is_empty() {
            assert_eq!(node.memory, Leaf::CHARGE);
            assert!(node.memory >= size + size_of::<Node>() + 16);
        }
    }
}

fn row(key: &[u8], len: usize, fill: u8) -> (Bytes, Option<Bytes>) {
    (Arc::from(key), Some(vec![fill; len].into()))
}

#[test]
fn sparse_and_full_leaves_keep_the_same_planning_charge() {
    let pager = Pager::new(None, 0);
    let tiny = Tree::default()
        .edit(&pager, &Changes::from([row(b"k", 20, 1)]))
        .unwrap()
        .tree;
    check_allocation(&tiny);
    let [node] = resident(&tiny)[..] else {
        panic!("one leaf")
    };
    assert_eq!(leaf(node).page.allocation(), ALLOCATION_UNIT);
    assert_eq!(tiny.memory(), Leaf::CHARGE);
    assert!(size_of_val(leaf(node)) < Leaf::CHARGE / 10);

    // Two disjoint keys of INLINE_LIMIT bytes each fill a page exactly.
    let full = Tree::default()
        .edit(
            &pager,
            &Changes::from([
                row(b"a", INLINE_LIMIT - 1, 2),
                row(b"b", INLINE_LIMIT - 1, 3),
            ]),
        )
        .unwrap()
        .tree;
    check_allocation(&full);
    let [node] = resident(&full)[..] else {
        panic!("one leaf")
    };
    assert_eq!(leaf(node).page.used(), SIZE);
    // Identical to the former inline 4 KiB array, so a group admitted
    // before compact leaves never needs a larger budget to replay.
    assert_eq!(size_of_val(leaf(node)), size_of::<Leaf<[u8; SIZE]>>());
    assert_eq!(full.memory(), tiny.memory());
}

#[test]
fn recycled_leaves_match_fresh_plans_across_allocation_sizes() {
    let pager = Pager::new(None, 0);
    let rows: Changes = (0..40u8).map(|k| row(&[b'r', k], 60, k)).collect();
    let mut tree = Tree::default().edit(&pager, &rows).unwrap().tree;
    let mut pool = Buffers::default();
    let (mut in_place, mut resized) = (0, 0);
    // Same-size rewrites, growth across the allocation unit and shrinkage.
    // A spare is the version two edits back, so runs of three reuse a page.
    let lens = [60, 60, 60, 260, 260, 260, 10, 10, 1500, 1500, 1500, 60];
    for (step, len) in lens.into_iter().enumerate() {
        let edits = Changes::from([row(&[b'r', 5], len, step as u8)]);
        let pooled: Vec<_> = pool
            .spares()
            .iter()
            .map(|n| (Arc::as_ptr(n), &raw const *leaf(n) as *const u8))
            .collect();
        let fresh = tree.edit(&pager, &edits).unwrap();
        let (recycled, _) = tree
            .edit_from(&(&pager).into(), &edits, usize::MAX, 0, &mut pool)
            .unwrap();
        assert_eq!(recycled.built, fresh.built);
        assert_eq!(recycled.tree.memory(), fresh.tree.memory());
        assert_eq!(recycled.tree.dirty_count(), fresh.tree.dirty_count());
        let (got, want) = (resident(&recycled.tree), resident(&fresh.tree));
        assert_eq!(got.len(), want.len());
        for (a, b) in got.iter().zip(&want) {
            assert_eq!(a.memory, b.memory);
            assert_eq!(leaf(a).page.expand().bytes(), leaf(b).page.expand().bytes());
        }
        check_allocation(&recycled.tree);
        for node in got {
            if let Some(&(_, page)) = pooled.iter().find(|(n, _)| *n == Arc::as_ptr(node)) {
                if page == &raw const *leaf(node) as *const u8 {
                    in_place += 1;
                } else {
                    resized += 1;
                }
            }
        }
        drop(fresh);
        let old = std::mem::replace(&mut tree, recycled.tree);
        pool.collect(old, 32 << 20);
    }
    assert_eq!((in_place, resized), (4, 7));
}

#[test]
fn recycling_pool_is_bounded_as_if_every_spare_held_a_full_page() {
    let mut pool = Buffers::default();
    let budget = 8 << 20;
    let limit = pool.limit(budget);
    assert_eq!(limit, budget / 8 / (Leaf::CHARGE + 16));
    assert!(limit * (Leaf::CHARGE + 16) <= budget / 8);
}
