//! Move blocks above a cutoff into lower holes. Work from children to
//! parents so the old root stays readable until both new anchors are safe.
//! The caller checks the entire source before allocating the first hole.
use super::{Blob, MAX_DEPTH, SEGMENT, Tree};
use crate::format::Block;
use crate::page::{Kind, Page, View};
use crate::pager::{Pager, Sink};
use crate::{Error, Result};

impl Tree {
    pub(crate) fn relocate(&self, src: &Pager, sink: &mut impl Sink, end: u64) -> Result<Tree> {
        let root = self
            .clean_root()
            .ok_or(Error::Corrupt("expected a clean root"))?;
        let root = node(src, sink, root, end, 0)?;
        Ok(Tree::from_disk(Some(root)))
    }
}

// Keep the large page temporary out of recursive frames. Only parents
// whose child actually moved need a mutable copy.
#[inline(never)]
fn copy(page: &View) -> Box<Page> {
    Box::new(page.expand())
}

fn node(src: &Pager, sink: &mut impl Sink, at: Block, end: u64, depth: usize) -> Result<Block> {
    if depth >= MAX_DEPTH {
        return Err(Error::Corrupt("excessive tree depth"));
    }
    let page = src.fetch(at)?;
    let mut changed = None;
    for i in 0..page.len() {
        let (head, tail) = page.key_parts(i);
        let value = page.value(i);
        if page.kind() == Kind::Branch || head.len() + tail.len() == SEGMENT {
            let old = Block::decode(value)?;
            let new = node(src, sink, old, end, depth + 1)?;
            if old != new {
                changed
                    .get_or_insert_with(|| copy(&page))
                    .value_mut(i)
                    .copy_from_slice(&new.encode());
            }
        } else if page.overflow(i)
            && let Some(new) = Blob::decode(value)?.relocate(src, sink, end)?
        {
            changed
                .get_or_insert_with(|| copy(&page))
                .value_mut(i)
                .copy_from_slice(&new.encode());
        }
    }
    if at.slot < end && changed.is_none() {
        return Ok(at);
    }
    sink.put_page(&changed.unwrap_or_else(|| copy(&page)), at.height)
}
