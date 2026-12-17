use super::*;

fn uncached() -> Options {
    Options {
        cache_bytes: 0,
        ..Options::default()
    }
}

fn wait_for_queued(db: &Database, target: usize) -> crate::Stats {
    let start = Instant::now();
    loop {
        let stats = db.stats();
        if stats.queued_writers >= target || start.elapsed() > SAFETY {
            return stats;
        }
        std::thread::yield_now();
    }
}

#[test]
fn disjoint_small_commit_completes_while_cold_blind_writer_waits_for_storage() {
    for (label, opts, expected_reads) in [
        ("uncached", uncached(), 4usize),
        ("cached", cached(), 3usize),
    ] {
        for skip in [0usize, 1] {
            let (db, dev, s, _) = fixture(opts.clone());
            if opts.cache_bytes > 0 {
                cold(&db, &s);
            }
            let (db, s, dev) = (&db, &s, &dev);
            scope(|sc| {
                let (entered, release) = dev.episode();
                let slow = bg(sc, move || {
                    let mut tx = db.write().unwrap();
                    for i in [5, 700, 1500] {
                        tx.put(s, key(i), val(i, 1)).unwrap();
                    }
                    SEEN.set(0);
                    ARM.set(Some(skip));
                    let r = tx.commit_with(Volatile);
                    (r, SEEN.get())
                });
                let held = within(&entered, SAFETY, "cold blind writer data read");
                let during = db.stats();
                assert!(
                    !during.publishing && during.queued_writers == 0,
                    "{label} skip={skip}: cold staging should stay outside serial queue"
                );
                let fast = bg(sc, move || {
                    let mut tx = db.write().unwrap();
                    tx.put(s, key(1000), val(1000, 2)).unwrap();
                    tx.commit_with(Volatile)
                });
                let fast_res = within(&fast, SAFETY, "disjoint small commit");
                let read_during = db.read().unwrap().get(s, key(1000)).unwrap();
                drop(release);
                let (slow_res, slow_reads) =
                    within(&slow, SAFETY, "released cold blind writer").unwrap();
                held.unwrap();
                let fast_receipt = fast_res
                    .unwrap_or_else(|e| panic!("{label} skip={skip}: {e}"))
                    .unwrap();
                let slow_receipt = slow_res.unwrap();
                assert_eq!(read_during, Some(val(1000, 2)));
                assert!(slow_receipt.sequence() > fast_receipt.sequence());
                assert_eq!(
                    slow_reads, expected_reads,
                    "{label} skip={skip}: physical reads for 3-key cold blind commit"
                );
            });
            for i in [5, 700, 1500] {
                assert_eq!(db.read().unwrap().get(s, key(i)).unwrap(), Some(val(i, 1)));
            }
            assert_eq!(
                db.read().unwrap().get(s, key(1000)).unwrap(),
                Some(val(1000, 2))
            );
            assert_eq!(db.stats().prefetch_pages, 0);
            db.verify().unwrap();
            assert!(!db.stats().stopped);
        }
    }
}

#[test]
fn racing_same_leaf_and_conflicting_commits_while_cold_blind_writer_stalls() {
    // Same leaf, disjoint key: both commit and preserve both values.
    let (db, dev, s, _) = fixture(uncached());
    scope(|sc| {
        let (db, s, dev) = (&db, &s, &dev);
        let (entered, release) = dev.episode();
        let slow = bg(sc, move || {
            let mut tx = db.write().unwrap();
            for i in [5, 700] {
                tx.put(s, key(i), val(i, 1)).unwrap();
            }
            SEEN.set(0);
            // Hold on the leaf read for key(700), after key(5)'s leaf is already staged.
            ARM.set(Some(2));
            (tx.commit_with(Volatile), SEEN.get())
        });
        within(&entered, SAFETY, "cold blind writer leaf read").unwrap();
        let racer = bg(sc, move || commit(db, s, &vec![put(key(6), val(6, 2))]));
        let racer_r = within(&racer, SAFETY, "same-leaf disjoint commit")
            .unwrap()
            .unwrap();
        drop(release);
        let (slow_r, slow_reads) = within(&slow, SAFETY, "released slow writer").unwrap();
        assert!(slow_r.unwrap().sequence() > racer_r.sequence());
        // Root + leaf(5) + leaf(700) = 3 reads; leaf(5) is now dirty so publish does 0 reads.
        assert_eq!(slow_reads, 3);
    });
    assert_eq!(db.read().unwrap().get(&s, key(5)).unwrap(), Some(val(5, 1)));
    assert_eq!(db.read().unwrap().get(&s, key(6)).unwrap(), Some(val(6, 2)));
    assert_eq!(
        db.read().unwrap().get(&s, key(700)).unwrap(),
        Some(val(700, 1))
    );
    assert_eq!(db.stats().prefetch_pages, 0);
    db.verify().unwrap();

    // Same key: racing writer wins and stalled writer reports Conflict.
    let (db, dev, s, _) = fixture(uncached());
    scope(|sc| {
        let (db, s, dev) = (&db, &s, &dev);
        let (entered, release) = dev.episode();
        let slow = bg(sc, move || {
            let mut tx = db.write().unwrap();
            tx.put(s, key(5), val(5, 1)).unwrap();
            ARM.set(Some(1));
            tx.commit_with(Volatile)
        });
        within(&entered, SAFETY, "conflicting cold blind writer").unwrap();
        let racer = bg(sc, move || commit(db, s, &vec![put(key(5), val(5, 2))]));
        within(&racer, SAFETY, "winning commit").unwrap().unwrap();
        drop(release);
        let err = within(&slow, SAFETY, "conflicting writer")
            .unwrap()
            .unwrap_err();
        assert!(err.is_conflict(), "expected conflict, got {err:?}");
    });
    assert_eq!(db.read().unwrap().get(&s, key(5)).unwrap(), Some(val(5, 2)));
    assert_eq!(db.stats().prefetch_pages, 0);
    db.verify().unwrap();
}

#[test]
fn group_commit_and_cache_eviction_reuse_staged_frames_without_rereading() {
    // Uncached group commit: two staged followers share one group with 0 reads in publish.
    let (db, dev, s, _) = fixture(uncached());
    let (db_ref, s_ref) = (&db, &s);
    scope(|sc| {
        let (entered, release) = dev.episode();
        let leader = bg(sc, move || {
            let mut tx = db_ref.write().unwrap();
            tx.put(s_ref, key(1900), val(1900, 1)).unwrap();
            HOLD_SYNC.set(true);
            tx.commit()
        });
        within(&entered, SAFETY, "leader flush").unwrap();
        let f1 = bg(sc, move || {
            commit(db_ref, s_ref, &vec![put(key(5), val(5, 1))])
        });
        let f2 = bg(sc, move || {
            commit(db_ref, s_ref, &vec![put(key(700), val(700, 1))])
        });
        let qstats = wait_for_queued(db_ref, 2);
        assert_eq!(qstats.queued_writers, 2);
        assert!(db_ref.stats().prefetch_pages >= 3);
        let reads_before_release = db_ref.stats().page_reads;
        let groups_before_release = db_ref.stats().groups;
        drop(release);
        within(&leader, SAFETY, "leader").unwrap().unwrap();
        within(&f1, SAFETY, "follower 1").unwrap().unwrap();
        within(&f2, SAFETY, "follower 2").unwrap().unwrap();
        let after = db_ref.stats();
        assert_eq!(
            after.page_reads, reads_before_release,
            "followers should not re-read staged blocks inside serial publish"
        );
        assert_eq!(
            after.groups,
            groups_before_release + 2,
            "leader plus one shared group for both followers"
        );
    });
    assert_eq!(db.stats().prefetch_pages, 0);
    db.verify().unwrap();

    // Cached DB where shared cache is evicted to 0 while follower waits in queue.
    let (db, dev, s, _) = fixture(cached());
    db.resize_cache(0);
    db.resize_cache(CACHE);
    let (db_ref, s_ref) = (&db, &s);
    scope(|sc| {
        let (entered, release) = dev.episode();
        let leader = bg(sc, move || {
            let mut tx = db_ref.write().unwrap();
            tx.put(s_ref, key(1900), val(1900, 1)).unwrap();
            HOLD_SYNC.set(true);
            tx.commit()
        });
        within(&entered, SAFETY, "leader flush").unwrap();
        let follower = bg(sc, move || {
            commit(db_ref, s_ref, &vec![put(key(5), val(5, 1))])
        });
        let qstats = wait_for_queued(db_ref, 1);
        assert_eq!(qstats.queued_writers, 1);
        db_ref.resize_cache(0);
        let reads_after_evict = db_ref.stats().page_reads;
        drop(release);
        within(&leader, SAFETY, "leader").unwrap().unwrap();
        within(&follower, SAFETY, "evicted follower")
            .unwrap()
            .unwrap();
        assert_eq!(
            db_ref.stats().page_reads,
            reads_after_evict,
            "retained staged frames must survive shared-cache eviction while queued"
        );
    });
    assert_eq!(db.read().unwrap().get(&s, key(5)).unwrap(), Some(val(5, 1)));
    assert_eq!(db.stats().prefetch_pages, 0);
    db.verify().unwrap();
}

#[test]
fn staged_bounds_io_errors_journals_long_keys_and_tight_history() {
    // Per-request and global staged frame bounds under concurrency.
    let (db, dev, s, _) = fixture(uncached());
    let (db_ref, s_ref) = (&db, &s);
    scope(|sc| {
        let (entered, release) = dev.episode();
        let leader = bg(sc, move || {
            let mut tx = db_ref.write().unwrap();
            tx.put(s_ref, key(1999), val(1999, 1)).unwrap();
            HOLD_SYNC.set(true);
            tx.commit()
        });
        within(&entered, SAFETY, "leader flush").unwrap();
        let mut waiters = Vec::new();
        for w in 0..6u32 {
            waiters.push(bg(sc, move || {
                let edits: Edits = (0..25u32)
                    .map(|j| {
                        let idx = (w * 25 + j) * 10 + 1;
                        put(key(idx), val(idx, 2))
                    })
                    .collect();
                commit(db_ref, s_ref, &edits)
            }));
        }
        let qstats = wait_for_queued(db_ref, 6);
        assert_eq!(qstats.queued_writers, 6);
        let staged_now = db_ref.stats().prefetch_pages;
        assert!(
            staged_now > 0 && staged_now <= 64,
            "staged frames {staged_now} exceeded global cap"
        );
        drop(release);
        within(&leader, SAFETY, "leader").unwrap().unwrap();
        for h in waiters {
            within(&h, SAFETY, "bounded waiter").unwrap().unwrap();
        }
    });
    assert_eq!(db.stats().prefetch_pages, 0);
    db.verify().unwrap();

    // Transient read IO error during staging does not stop the DB or leak frames.
    let (db, _, s, _) = fixture(uncached());
    let mut tx = db.write().unwrap();
    tx.put(&s, key(5), val(5, 9)).unwrap();
    FAIL_READ.set(true);
    let err = tx.commit_with(Volatile).unwrap_err();
    assert!(matches!(err, Error::Io(_)), "expected Io, got {err:?}");
    assert!(!db.stats().stopped);
    assert_eq!(db.stats().prefetch_pages, 0);
    commit(&db, &s, &vec![put(key(5), val(5, 9))]).unwrap();
    assert_eq!(db.read().unwrap().get(&s, key(5)).unwrap(), Some(val(5, 9)));

    // Tight history budget (publish_tight), journals, and long segmented keys on uncached DB.
    let (db, _, s, _) = fixture(Options {
        cache_bytes: 0,
        history_bytes: 2048,
        ..Options::default()
    });
    let journal = db.create_journal("j").unwrap();
    let long_key = vec![b'L'; 900];
    let mut tx = db.write().unwrap();
    tx.put(&s, &long_key, b"long-0").unwrap();
    tx.append(&journal, b"ev-0").unwrap();
    tx.commit().unwrap();
    db.checkpoint().unwrap();

    let held = db.read().unwrap();
    // Overwrite key(1200) with a 24 KiB blob first so a subsequent overwrite
    // exceeds the 2048-byte capture budget for late readers and enters publish_tight.
    commit(&db, &s, &vec![put(key(1200), big(1))]).unwrap();
    let mut tx = db.write().unwrap();
    tx.put(&s, &long_key, b"long-1").unwrap();
    tx.put(&s, key(1200), val(1200, 2)).unwrap();
    tx.append(&journal, b"ev-1").unwrap();
    tx.commit().unwrap();
    assert_eq!(held.get(&s, &long_key).unwrap(), Some(b"long-0".to_vec()));
    assert_eq!(held.get(&s, key(1200)).unwrap(), Some(val(1200, 0)));
    assert_eq!(
        db.read().unwrap().get(&s, &long_key).unwrap(),
        Some(b"long-1".to_vec())
    );
    assert_eq!(
        db.read().unwrap().get(&s, key(1200)).unwrap(),
        Some(val(1200, 2))
    );
    drop(held);
    assert_eq!(db.stats().prefetch_pages, 0);
    db.verify().unwrap();
}

#[test]
fn deterministic_read_and_hit_counts_match_baseline() {
    // 1. Cold 3-key blind commit, uncached: 4 reads, 0 hits.
    let (db, _, s, _) = fixture(uncached());
    let a = db.stats();
    commit(
        &db,
        &s,
        &vec![
            put(key(5), val(5, 1)),
            put(key(700), val(700, 1)),
            put(key(1500), val(1500, 1)),
        ],
    )
    .unwrap();
    let b = db.stats();
    assert_eq!(
        (b.page_reads - a.page_reads, b.cache_hits - a.cache_hits),
        (4, 0)
    );

    // Repeated blind writes to the same 3 keys hit Link::Dirty: 0 reads, 0 hits.
    let c = db.stats();
    for g in 2..5u32 {
        commit(
            &db,
            &s,
            &vec![
                put(key(5), val(5, g)),
                put(key(700), val(700, g)),
                put(key(1500), val(1500, g)),
            ],
        )
        .unwrap();
    }
    let d = db.stats();
    assert_eq!(
        (d.page_reads - c.page_reads, d.cache_hits - c.cache_hits),
        (0, 0)
    );

    // 2. Cold 3-key blind commit, cached (empty cache): 4 reads, 0 hits.
    let (db, _, s, _) = fixture(cached());
    db.resize_cache(0);
    db.resize_cache(CACHE);
    let a = db.stats();
    commit(
        &db,
        &s,
        &vec![
            put(key(5), val(5, 1)),
            put(key(700), val(700, 1)),
            put(key(1500), val(1500, 1)),
        ],
    )
    .unwrap();
    let b = db.stats();
    assert_eq!(
        (b.page_reads - a.page_reads, b.cache_hits - a.cache_hits),
        (4, 0)
    );

    // 3. Pure RMW (20 rounds, cached):Expected (21 reads, 21 hits).
    let (db, _, s, _) = fixture(cached());
    db.resize_cache(0);
    db.resize_cache(CACHE);
    let a = db.stats();
    for i in 0..20u32 {
        let mut tx = db.write().unwrap();
        let _ = tx.get(&s, key(i * 90)).unwrap();
        tx.put(&s, key(i * 90), val(i * 90, 1)).unwrap();
        tx.commit_with(Volatile).unwrap();
    }
    let b = db.stats();
    assert_eq!(
        (b.page_reads - a.page_reads, b.cache_hits - a.cache_hits),
        (21, 21)
    );

    // 4. Rename-like RMW + right-edge blind key (20 rounds, cached):
    //Expected (22 reads, 63 hits; no repeated hints).
    let (db, _, s, _) = fixture(cached());
    db.resize_cache(0);
    db.resize_cache(CACHE);
    let a = db.stats();
    for i in 0..20u32 {
        let mut tx = db.write().unwrap();
        let _ = tx.get(&s, key(i * 90)).unwrap();
        let _ = tx.get(&s, key(i * 90 + 1)).unwrap();
        let _ = tx.get(&s, key(i * 90 + 2)).unwrap();
        tx.put(&s, key(i * 90), val(i * 90, 1)).unwrap();
        tx.put(&s, key(i * 90 + 1), val(i * 90 + 1, 1)).unwrap();
        tx.put(&s, key(i * 90 + 2), val(i * 90 + 2, 1)).unwrap();
        tx.put(&s, format!("zzz_event_{i:08}").into_bytes(), b"ev")
            .unwrap();
        tx.commit_with(Volatile).unwrap();
    }
    let b = db.stats();
    assert_eq!(
        (b.page_reads - a.page_reads, b.cache_hits - a.cache_hits),
        (22, 63)
    );
}
