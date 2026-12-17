use super::*;

// The independent answer only enumerates writes in the input log. It does
// not ask the history index or either conflict implementation for an answer.
#[test]
fn check_conflicts_against_all_writes() -> Result<()> {
    let db = crate::Database::memory()?;
    let mut state = 0x85df_47c3_1cdd_7889u64;
    let mut draw = |upper: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as usize % upper
    };
    let mut keys = vec![];
    for store in [[0u8; 16], [1; 16], [255; 16]] {
        for i in 0..32u8 {
            let mut k = store.to_vec();
            if i > 0 {
                k.extend([0, i, 255]);
            }
            if i == 20 {
                k.resize(2821, 0);
            }
            keys.push(Bytes::from(k));
        }
    }
    let mut yes = 0;
    for step in 0..32768 {
        let mut history = History::default();
        let mut records = Vec::new();
        let base = draw(5) as u64;
        let mut earlier = Changes::new();
        for end in 1..=5 {
            let mut rows = Changes::new();
            for _ in 0..draw(7) {
                let k = keys[draw(keys.len())].clone();
                let value = if draw(2) == 0 {
                    None
                } else {
                    Some(Bytes::from(&b"x"[..]))
                };
                rows.insert(k, value);
            }
            if end > base {
                records.extend(rows.keys().cloned());
            }
            if end < 5 {
                history.publish(Some(end - 1), end, rows);
            } else {
                earlier = rows;
            }
        }
        // Keep evidence for the observed snapshot. Retained stale history
        // and earlier proposals may each be the only source of a conflict.
        if draw(2) == 0 {
            history.prune(&BTreeSet::from([base]));
        }
        history.reclaim(base, draw(9));
        let serial = draw(2) == 0;
        let mut request = Pending::new(db.inner.clone(), serial);
        let mut points = BTreeSet::new();
        for _ in 0..draw(16) {
            let k = &keys[draw(keys.len())];
            request.set(k.clone(), None)?;
            points.insert(k.clone());
            if draw(2) == 0 {
                request.observe(k)?;
            }
        }
        for _ in 0..draw(16) {
            let k = &keys[draw(keys.len())];
            request.observe(k)?;
            if serial {
                points.insert(k.clone());
            }
        }
        let mut prefixes = Vec::new();
        if serial {
            for _ in 0..draw(3) {
                let k = &keys[draw(keys.len())];
                let p = &k[..draw(5).min(k.len() - 16) + 16];
                request.observe_span(&mut None, Interval::prefix(p))?;
                prefixes.push(p.to_vec());
            }
            if draw(4) == 0 {
                request.observe_span(
                    &mut None,
                    Interval {
                        low: Bound::Excluded(keys[16].clone()),
                        high: Bound::Included(keys[4].clone()),
                    },
                )?;
            }
        } else if draw(4) == 0 {
            let id: Id = keys[draw(keys.len())][..16].try_into().unwrap();
            request.dropped.push(id);
            prefixes.push(id.to_vec());
        }
        let expected = records
            .iter()
            .any(|k| points.contains(k) || prefixes.iter().any(|p| k.starts_with(p)));
        assert_eq!(
            request.conflict(base, &history, &earlier),
            expected,
            "step {step}, snapshot {base}"
        );
        assert_eq!(
            crate::commit::teams::check_filter(&request, base, &history, &earlier),
            expected,
            "filtered step {step}, snapshot {base}"
        );
        yes += usize::from(expected);
    }
    assert!(yes > 5000 && yes < 30000, "insufficient variation {yes}");
    eprintln!("log oracle: {yes} conflicts, {} accepted", 32768 - yes);
    Ok(())
}
