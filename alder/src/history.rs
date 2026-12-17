#[cfg(test)]
use crate::format::Changes;
use crate::format::{Bytes, Originals};
use crate::range::Interval;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};

/// Billed overhead of a retained key: map slot, key allocation header and the
/// version list header.
const KEY_COST: usize = 96;
/// Billed overhead of one retained version: its record, the value allocation
/// header and its key reference in the group index.
pub(crate) const VERSION_COST: usize = 64;
/// Billed overhead of one group index entry.
const GROUP_COST: usize = 64;

/// Old values that published groups overwrote, retained for older views.
///
/// Snapshots are group boundaries: a view at `s` sees every group whose end is
/// at most `s`. A version `(end, value)` of a key records that the group ending
/// at `end` wrote the key, and that before it the key held `value`. A reader at
/// `s` therefore takes the first version strictly after `s`, or the current
/// data when there is none.
///
/// Invariants:
/// - every version list is non-empty and strictly ascending by end;
/// - `groups` holds exactly the retained versions, indexed by end, with each
///   list sorted by key;
/// - `bytes` and `versions` match a recount of the retained records;
/// - for every view that is protected (passed as `newest`, or included in each
///   `prune`), the first write after it to any key is retained whenever one
///   exists. Answers for unprotected snapshots are unspecified.
///
/// The caller serialises access under its publication lock.
#[derive(Debug, Default)]
pub(crate) struct History {
    keys: BTreeMap<Bytes, Versions>,
    groups: BTreeMap<u64, Vec<Bytes>>,
    bytes: usize,
    versions: usize,
    last: Option<u64>,
    // Only views before the latest retained group can read a preimage.
    // Repeated refusals with the same readers need no second full walk.
    pruned_for: Vec<u64>,
}

type Version = (u64, Option<Bytes>);
#[derive(Debug, Default)]
enum Versions {
    #[default]
    Empty,
    One(Version),
    Many(VecDeque<Version>),
}

impl Versions {
    fn after(&self, seq: u64) -> Option<&Option<Bytes>> {
        match self {
            Self::Empty => None,
            Self::One((end, val)) => (*end > seq).then_some(val),
            Self::Many(v) => v.get(v.partition_point(|v| v.0 <= seq)).map(|v| &v.1),
        }
    }
    fn back(&self) -> Option<&Version> {
        match self {
            Self::Empty => None,
            Self::One(v) => Some(v),
            Self::Many(v) => v.back(),
        }
    }
    fn push_back(&mut self, v: Version) {
        match self {
            Self::Empty => *self = Self::One(v),
            Self::Many(t) => t.push_back(v),
            Self::One(_) => {
                let Self::One(first) = std::mem::take(self) else {
                    unreachable!()
                };
                *self = Self::Many([first, v].into());
            }
        }
    }
    fn compact(&mut self) {
        if let Self::Many(t) = self {
            match t.len() {
                0 => *self = Self::Empty,
                1 => *self = Self::One(t.pop_front().unwrap()),
                n if t.capacity() > 2 * n => t.shrink_to_fit(),
                _ => {}
            }
        }
    }
    fn retain(&mut self, mut keep: impl FnMut(&Version) -> bool) {
        match self {
            Self::Many(t) => t.retain(keep),
            Self::One(v) if !keep(v) => *self = Self::Empty,
            _ => {}
        }
        self.compact();
    }
    fn pop(&mut self) -> Version {
        if let Self::Many(t) = self {
            let v = t.pop_front().unwrap();
            self.compact();
            return v;
        }
        let Self::One(v) = std::mem::take(self) else {
            unreachable!()
        };
        v
    }
    fn iter(&self) -> impl Iterator<Item = &Version> {
        let (a, b): (&[_], &[_]) = match self {
            Self::Empty => (&[], &[]),
            Self::One(v) => (std::slice::from_ref(v), &[]),
            Self::Many(v) => v.as_slices(),
        };
        a.iter().chain(b)
    }
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

/// Sufficient even when all keys are new. The exact check is still
/// obligatory if this deliberately high estimate exceeds free capacity.
pub(crate) fn upper_bound(rows: &Originals) -> usize {
    rows.iter().fold(GROUP_COST, |sum, (k, v)| {
        sum.saturating_add(key_cost(k))
            .saturating_add(version_cost(v))
    })
}

fn key_cost(key: &[u8]) -> usize {
    KEY_COST + key.len()
}

fn version_cost(value: &Option<Bytes>) -> usize {
    VERSION_COST + value.as_ref().map_or(0, |v| v.len())
}

/// Whether a write must be recorded for the held views up to `newest`. It is
/// redundant when the key's latest retained version already follows them all.
fn wanted(versions: Option<&Versions>, newest: u64) -> bool {
    versions
        .and_then(|v| v.back())
        .is_none_or(|&(end, _)| end <= newest)
}

/// Whether a sorted key list contains a key inside `range`.
fn hits(keys: &[Bytes], range: &Interval) -> bool {
    let i = keys.partition_point(|k| range.before(k));
    keys.get(i).is_some_and(|k| !range.after(k))
}

impl History {
    pub(crate) fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.keys.keys().map(AsRef::as_ref)
    }

    pub(crate) fn changed_since(&self, seq: u64) -> bool {
        self.groups
            .last_key_value()
            .is_some_and(|(end, _)| *end > seq)
    }

    /// Include obsolete keys in the scan work budget. A second, older
    /// snapshot may still need them even when this reader sees no rows.
    pub(crate) fn horizon(&self, s: u64, range: &Interval, reverse: bool) -> Option<Bytes> {
        const LIMIT: usize = 256;
        if self.keys.len() <= LIMIT || *self.groups.last_key_value()?.0 <= s {
            return None;
        }
        let mut keys = self.keys.range::<[u8], _>(range.bounds());
        let (edge, _) = if reverse {
            keys.nth_back(LIMIT - 1)?
        } else {
            keys.nth(LIMIT - 1)?
        };
        Some(edge.clone())
    }

    /// Estimated memory held by retained versions.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Number of retained versions.
    pub(crate) fn versions(&self) -> usize {
        self.versions
    }

    /// The value of `key` at snapshot `s`. `None` means the current data
    /// answers; `Some(None)` means the key was absent.
    pub(crate) fn before(&self, s: u64, key: &[u8]) -> Option<Option<&[u8]>> {
        self.prior(s, key).map(Option::as_deref)
    }

    pub(crate) fn prior(&self, s: u64, key: &[u8]) -> Option<&Option<Bytes>> {
        self.keys.get(key)?.after(s)
    }

    /// Whether any group after snapshot `s` wrote a key inside `range`,
    /// including writes that left the value unchanged.
    pub(crate) fn touched(&self, s: u64, range: &Interval) -> bool {
        if range.empty() {
            return false;
        }
        // Either walk ends the search, so alternate them and stop at the
        // first answer: the cost is bounded by the smaller of the later
        // groups and the retained keys in range.
        let mut later = self
            .groups
            .range((Excluded(s), Unbounded))
            .map(|(_, keys)| hits(keys, range));
        let mut keys = self
            .keys
            .range::<[u8], _>(range.bounds())
            .map(|(_, v)| v.back().is_some_and(|l| l.0 > s));
        loop {
            for walk in [&mut later as &mut dyn Iterator<Item = bool>, &mut keys] {
                match walk.next() {
                    None => return false,
                    Some(true) => return true,
                    Some(false) => {}
                }
            }
        }
    }

    /// The keys in `range` changed after snapshot `s`, in key order, each with
    /// its value at `s`. Merge them over the current data to read at `s`.
    pub(crate) fn overlay<'a>(
        &'a self,
        s: u64,
        range: &Interval,
    ) -> impl DoubleEndedIterator<Item = (&'a Bytes, Option<&'a Bytes>)> + use<'a> {
        let live = !range.empty() && self.groups.range((Excluded(s), Unbounded)).next().is_some();
        live.then(|| self.keys.range::<[u8], _>(range.bounds()))
            .into_iter()
            .flatten()
            .filter_map(move |(key, versions)| versions.after(s).map(|v| (key, v.as_ref())))
    }

    /// The exact increase in `bytes` that `publish` with these arguments
    /// would cause.
    #[cfg(test)]
    pub(crate) fn additional(&self, newest: Option<u64>, before: &Changes) -> usize {
        let rows: Originals = before.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let n = self.extra(newest, &rows);
        assert!(n <= upper_bound(&rows));
        n
    }

    pub(crate) fn extra(&self, newest: Option<u64>, before: &Originals) -> usize {
        let Some(newest) = newest else {
            return 0;
        };
        let mut total = 0;
        for (key, value) in before {
            let versions = self.keys.get(key);
            if wanted(versions, newest) {
                total += version_cost(value) + versions.map_or(key_cost(key), |_| 0);
            }
        }
        if total > 0 { total + GROUP_COST } else { 0 }
    }

    /// Record the group ending at `end`. `before` maps every key the group
    /// wrote to its prior value, and `newest` is the latest protected view
    /// older than `end`. Without one, nothing needs recording.
    pub(crate) fn publish(
        &mut self,
        newest: Option<u64>,
        end: u64,
        before: impl IntoIterator<Item = (Bytes, Option<Bytes>)>,
    ) {
        debug_assert!(self.last.is_none_or(|last| end > last));
        debug_assert!(newest.is_none_or(|n| n < end));
        self.last = Some(end);
        let Some(newest) = newest else {
            return;
        };
        let before = before.into_iter();
        if self.keys.is_empty() && before.size_hint().0 >= 128 {
            let mut group = Vec::with_capacity(before.size_hint().0);
            let mut bytes = GROUP_COST;
            self.keys = before
                .map(|(key, value)| {
                    bytes += key_cost(&key) + version_cost(&value);
                    group.push(key.clone());
                    (key, Versions::One((end, value)))
                })
                .collect();
            self.versions = group.len();
            self.bytes = bytes;
            self.groups.insert(end, group);
            self.pruned_for.clear();
            return;
        }
        let mut group = Vec::new();
        for (key, value) in before {
            let versions = match self.keys.entry(key.clone()) {
                std::collections::btree_map::Entry::Occupied(e) => {
                    if !wanted(Some(e.get()), newest) {
                        continue;
                    }
                    e.into_mut()
                }
                std::collections::btree_map::Entry::Vacant(e) => {
                    self.bytes += key_cost(&key);
                    e.insert(Versions::default())
                }
            };
            self.bytes += version_cost(&value);
            self.versions += 1;
            versions.push_back((end, value));
            group.push(key);
        }
        if !group.is_empty() {
            self.pruned_for.clear();
            self.bytes += GROUP_COST;
            self.groups.insert(end, group);
        }
    }

    /// Bound the work on the normal publication path. The oldest reader
    /// cannot need a version whose ending group is already in its view.
    /// Remove from the back of each sorted key list, so a partial pass
    /// leaves a valid index even for a group of hundreds of thousands.
    pub(crate) fn reclaim(&mut self, oldest: u64, mut limit: usize) {
        while limit > 0 {
            let Some(mut group) = self.groups.first_entry() else {
                break;
            };
            let end = *group.key();
            if end > oldest {
                break;
            }
            let keys = group.get_mut();
            let count = limit.min(keys.len());
            for key in keys.drain(keys.len() - count..) {
                let std::collections::btree_map::Entry::Occupied(mut entry) = self.keys.entry(key)
                else {
                    unreachable!("history group missing key")
                };
                let (written, value) = entry.get_mut().pop();
                debug_assert_eq!(written, end);
                self.bytes -= version_cost(&value);
                self.versions -= 1;
                if entry.get().is_empty() {
                    self.bytes -= key_cost(entry.key());
                    entry.remove();
                }
            }
            if keys.is_empty() {
                group.remove();
                self.bytes -= GROUP_COST;
            }
            limit -= count;
        }
    }

    /// Drop every version that no view in `protected` reads. A version is
    /// read by the views from its predecessor's end up to before its own.
    pub(crate) fn prune(&mut self, protected: &BTreeSet<u64>) {
        let Some((&end, _)) = self.groups.last_key_value() else {
            return;
        };
        if protected.first().is_none_or(|&s| s >= end) {
            *self = Self {
                last: self.last,
                ..Self::default()
            };
            return;
        }
        if self.pruned_for.iter().eq(protected.range(..end)) {
            return;
        }
        let mut groups = BTreeMap::<u64, Vec<Bytes>>::new();
        let (mut bytes, mut count) = (0, 0);
        self.keys.retain(|key, versions| {
            let mut low = Unbounded;
            versions.retain(|&(end, _)| {
                let read = protected.range((low, Excluded(end))).next().is_some();
                low = Included(end);
                read
            });
            if versions.is_empty() {
                return false;
            }
            bytes += key_cost(key);
            for (end, value) in versions.iter() {
                bytes += version_cost(value);
                count += 1;
                groups.entry(*end).or_default().push(key.clone());
            }
            true
        });
        self.bytes = bytes + groups.len() * GROUP_COST;
        self.versions = count;
        self.groups = groups;
        self.pruned_for.clear();
        if let Some((&end, _)) = self.groups.last_key_value() {
            self.pruned_for.extend(protected.range(..end).copied());
        }
    }

    /// Forget all history.
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_prunes_ignore_newer_views_but_react_to_new_writes_and_releases() {
        let mut history = History::default();
        let key = Bytes::from(&b"key"[..]);
        let publish = |h: &mut History, s, value: &[u8]| {
            h.publish(
                Some(s),
                s + 1,
                Changes::from([(key.clone(), Some(value.into()))]),
            );
        };
        publish(&mut history, 1, b"old");
        history.prune(&BTreeSet::from([1, 2]));
        let ptr = history.groups[&2].as_ptr();
        history.prune(&BTreeSet::from([1, 2, 4]));
        assert_eq!(history.groups[&2].as_ptr(), ptr);
        publish(&mut history, 2, b"new");
        history.prune(&BTreeSet::from([1, 3]));
        assert_eq!(history.versions(), 1);
        assert_eq!(history.before(1, &key), Some(Some(b"old".as_slice())));
        history.prune(&BTreeSet::from([2, 3]));
        assert_eq!(history.versions(), 0);
        assert_eq!(history.bytes(), 0);
    }
    use std::ops::Bound;
    use std::sync::Arc;

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn chance(&mut self, percent: usize) -> bool {
            self.below(100) < percent
        }
    }

    const KEYS: &[&[u8]] = &[
        b"",
        b"\0",
        b"a",
        b"ab",
        b"b",
        b"b\0",
        b"c",
        b"cc",
        b"d",
        b"\xff",
        b"\xff\xff",
    ];
    const PROBES: &[&[u8]] = &[b"", b"\0", b"a", b"aa", b"b", b"bb", b"c", b"z", b"\xff"];
    const VALUES: &[Option<&[u8]>] = &[None, Some(b""), Some(b"x"), Some(b"y"), Some(b"xy")];

    fn bytes(b: &[u8]) -> Bytes {
        Arc::from(b)
    }

    fn interval(rng: &mut Rng) -> Interval {
        let bound = |rng: &mut Rng| {
            let key = bytes(PROBES[rng.below(PROBES.len())]);
            match rng.below(4) {
                0 => Bound::Unbounded,
                1 => Bound::Included(key),
                _ => Bound::Excluded(key),
            }
        };
        if rng.chance(10) {
            return Interval::prefix(PROBES[rng.below(PROBES.len())]);
        }
        Interval {
            low: bound(rng),
            high: bound(rng),
        }
    }

    fn inside(range: &Interval, key: &[u8]) -> bool {
        !range.before(key) && !range.after(key)
    }

    /// The complete write log, against which retained history is checked.
    #[derive(Default)]
    struct Model {
        log: Vec<(u64, Changes)>,
        current: BTreeMap<Bytes, Bytes>,
    }

    impl Model {
        fn first(&self, s: u64, key: &[u8]) -> Option<(u64, Option<Bytes>)> {
            self.log
                .iter()
                .filter(|(end, _)| *end > s)
                .find_map(|(end, c)| c.get(key).map(|v| (*end, v.clone())))
        }

        fn touched(&self, s: u64, range: &Interval) -> bool {
            self.log
                .iter()
                .any(|(end, c)| *end > s && c.keys().any(|k| inside(range, k)))
        }

        fn overlay(&self, s: u64, range: &Interval) -> Vec<(Bytes, Option<Bytes>)> {
            KEYS.iter()
                .filter(|k| inside(range, k))
                .filter_map(|k| self.first(s, k).map(|(_, v)| (bytes(k), v)))
                .collect()
        }
    }

    fn recount(h: &History) -> (usize, usize) {
        let mut b = h.groups.len() * GROUP_COST;
        let mut n = 0;
        let mut index = BTreeMap::<u64, Vec<Bytes>>::new();
        for (key, versions) in &h.keys {
            assert!(!versions.is_empty());
            assert!(versions.iter().map(|v| v.0).is_sorted_by(|a, b| a < b));
            b += key_cost(key);
            for (end, value) in versions.iter() {
                b += version_cost(value);
                n += 1;
                index.entry(*end).or_default().push(key.clone());
            }
        }
        assert_eq!(index, h.groups);
        (b, n)
    }

    fn collect<'a>(
        it: impl Iterator<Item = (&'a Bytes, Option<&'a Bytes>)>,
    ) -> Vec<(Bytes, Option<Bytes>)> {
        it.map(|(k, v)| (k.clone(), v.cloned())).collect()
    }

    fn check(
        h: &History,
        m: &Model,
        views: &BTreeMap<u64, (usize, BTreeMap<Bytes, Bytes>)>,
        rng: &mut Rng,
    ) {
        assert_eq!(recount(h), (h.bytes(), h.versions()));
        for (&s, (_, snapshot)) in views {
            for key in KEYS {
                let got = h.before(s, key);
                let want = m.first(s, key).map(|(_, v)| v);
                assert_eq!(
                    got,
                    want.as_ref().map(|v| v.as_deref()),
                    "before {s} {key:?}"
                );
                let resolved = match got {
                    Some(v) => v,
                    None => m.current.get(*key).map(|v| &v[..]),
                };
                assert_eq!(resolved, snapshot.get(*key).map(|v| &v[..]));
            }
            for _ in 0..6 {
                let range = interval(rng);
                assert_eq!(
                    h.touched(s, &range),
                    m.touched(s, &range),
                    "touched {s} {range:?}"
                );
                let want = m.overlay(s, &range);
                assert_eq!(collect(h.overlay(s, &range)), want);
                let mut reverse = collect(h.overlay(s, &range).rev());
                reverse.reverse();
                assert_eq!(reverse, want);
                // Alternate ends to exercise meeting in the middle.
                let mut it = h.overlay(s, &range);
                let (mut front, mut back) = (Vec::new(), Vec::new());
                loop {
                    let (side, next) = if rng.chance(50) {
                        (&mut front, it.next())
                    } else {
                        (&mut back, it.next_back())
                    };
                    match next {
                        Some(x) => side.push(x),
                        None => break,
                    }
                }
                let mut joined = collect(front.into_iter());
                joined.extend(collect(back.into_iter().rev()));
                assert_eq!(joined, want);
            }
        }
    }

    fn differential(seed: u64, steps: usize) {
        let mut rng = Rng(seed);
        let mut h = History::default();
        let mut m = Model::default();
        let mut views = BTreeMap::<u64, (usize, BTreeMap<Bytes, Bytes>)>::new();
        let mut end = 0u64;
        for _ in 0..steps {
            match rng.below(100) {
                0..50 => {
                    let mut before = Changes::new();
                    let mut after = Vec::new();
                    for _ in 0..rng.below(5) {
                        let key = bytes(KEYS[rng.below(KEYS.len())]);
                        let value = VALUES[rng.below(VALUES.len())].map(bytes);
                        before
                            .entry(key.clone())
                            .or_insert_with(|| m.current.get(&key).cloned());
                        after.push((key, value));
                    }
                    end += 1 + rng.below(3) as u64;
                    let newest = views.range(..end).next_back().map(|(s, _)| *s);
                    let estimate = h.additional(newest, &before);
                    let old = h.bytes();
                    h.publish(newest, end, before.clone());
                    assert_eq!(h.bytes() - old, estimate);
                    m.log.push((end, before));
                    for (key, value) in after {
                        match value {
                            Some(v) => m.current.insert(key, v),
                            None => m.current.remove(&key),
                        };
                    }
                }
                50..65 => {
                    let snapshot = m.current.clone();
                    views.entry(end).or_insert((0, snapshot)).0 += 1;
                }
                65..82 => {
                    if let Some(&s) = views.keys().nth(rng.below(views.len().max(1))) {
                        let held = views.get_mut(&s).unwrap();
                        held.0 -= 1;
                        if held.0 == 0 {
                            views.remove(&s);
                        }
                    }
                }
                82..89 => {
                    let oldest = views.keys().copied().next().unwrap_or(end);
                    let old = h.versions();
                    let limit = rng.below(6);
                    h.reclaim(oldest, limit);
                    assert!(old - h.versions() <= limit);
                }
                89..97 => {
                    let mut protected: BTreeSet<u64> = views.keys().copied().collect();
                    if rng.chance(30) {
                        protected.insert(end);
                    }
                    h.prune(&protected);
                    let mut minimal = BTreeSet::new();
                    for &s in &protected {
                        for key in KEYS {
                            if let Some((e, _)) = m.first(s, key) {
                                minimal.insert((*key, e));
                            }
                        }
                    }
                    assert_eq!(h.versions(), minimal.len());
                }
                _ => {
                    if views.is_empty() {
                        h.clear();
                        assert_eq!((h.bytes(), h.versions()), (0, 0));
                    }
                }
            }
            check(&h, &m, &views, &mut rng);
        }
    }

    #[test]
    fn reclaim_splits_large_groups_and_bills_each_version_once() {
        let mut h = History::default();
        let keys: Changes = (0..1000u32)
            .map(|i| (bytes(&i.to_be_bytes()), Some(bytes(&i.to_be_bytes()))))
            .collect();
        h.publish(Some(0), 1, keys.clone());
        h.publish(Some(1), 3, keys.clone());
        h.publish(Some(3), 5, keys.clone());
        while h.versions() > keys.len() {
            h.reclaim(3, 121);
            assert_eq!(recount(&h), (h.bytes(), h.versions()));
            for (key, value) in &keys {
                assert_eq!(h.before(3, key), Some(value.as_deref()));
            }
        }
        h.reclaim(3, 512);
        assert_eq!(h.versions(), keys.len());
        h.reclaim(5, keys.len());
        assert_eq!((h.versions(), h.bytes()), (0, 0));
    }

    #[test]
    fn matches_complete_log() {
        for seed in 0..100 {
            differential(seed, 300);
        }
    }

    #[test]
    fn long_churn_under_held_views() {
        differential(0xa1de7, 2000);
    }

    fn change(pairs: &[(&[u8], Option<&[u8]>)]) -> Changes {
        pairs
            .iter()
            .map(|(k, v)| (bytes(k), v.map(bytes)))
            .collect()
    }

    #[test]
    fn identical_and_absent_writes_conflict() {
        let mut h = History::default();
        // a: absent -> 1 at 1; view at 1; a: 1 -> 2 at 2; a: 2 -> 1 at 3.
        h.publish(None, 1, change(&[(b"a", None)]));
        assert_eq!(h.versions(), 0);
        h.publish(Some(1), 2, change(&[(b"a", Some(b"1")), (b"z", None)]));
        h.publish(Some(1), 3, change(&[(b"a", Some(b"2"))]));
        assert_eq!(h.before(1, b"a"), Some(Some(&b"1"[..])));
        assert_eq!(h.before(1, b"z"), Some(None));
        assert_eq!(h.before(3, b"a"), None);
        assert_eq!(h.versions(), 2, "later write to a kept no new version");
        assert!(h.touched(1, &Interval::prefix(b"a")));
        assert!(h.touched(1, &Interval::prefix(b"z")));
        assert!(!h.touched(3, &Interval::default()));
        h.prune(&BTreeSet::from([1]));
        assert_eq!(h.versions(), 2);
        h.prune(&BTreeSet::from([3]));
        assert_eq!((h.versions(), h.bytes()), (0, 0));
    }

    #[test]
    fn empty_and_inverted_ranges() {
        let mut h = History::default();
        h.publish(Some(0), 1, change(&[(b"b", Some(b"1"))]));
        let b = || bytes(b"b");
        for range in [
            Interval {
                low: Bound::Excluded(b()),
                high: Bound::Excluded(b()),
            },
            Interval {
                low: Bound::Included(b()),
                high: Bound::Excluded(b()),
            },
            Interval {
                low: Bound::Excluded(b()),
                high: Bound::Included(b()),
            },
            Interval {
                low: Bound::Included(bytes(b"c")),
                high: Bound::Included(bytes(b"a")),
            },
            Interval {
                low: Bound::Excluded(bytes(b"c")),
                high: Bound::Excluded(bytes(b"a")),
            },
        ] {
            assert!(!h.touched(0, &range));
            assert_eq!(h.overlay(0, &range).count(), 0);
            assert_eq!(h.overlay(0, &range).rev().count(), 0);
        }
        let single = Interval {
            low: Bound::Included(b()),
            high: Bound::Included(b()),
        };
        assert!(h.touched(0, &single));
        assert_eq!(h.overlay(0, &single).count(), 1);
        assert!(!h.touched(u64::MAX, &single));
        assert_eq!(h.overlay(u64::MAX, &single).count(), 0);
        assert_eq!(h.before(u64::MAX, b"b"), None);
    }
}
