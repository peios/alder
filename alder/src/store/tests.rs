use super::*;
use std::collections::BTreeMap;

fn validate(c: &Catalog, model: &BTreeMap<String, Store>) {
    assert!(c.list().eq(model.values().map(|s| (s.name(), s.kind()))));
    let mut bytes = 0;
    for b in &c.blocks {
        assert!(!b.is_empty() && b.len() <= BLOCK);
        if c.blocks.len() > 1 {
            assert!(b.len() >= BLOCK / 4);
        }
        for s in &**b {
            let got = c.get(s.name(), s.0.owner.as_deref()).unwrap();
            assert!(Arc::ptr_eq(&model[s.name()].0, &got.0));
            c.check(s).unwrap();
            bytes += s.charge();
        }
    }
    assert_eq!(c.definitions, bytes);
    assert!(c.bytes() >= bytes);
}

#[test]
fn sorted_blocks_match_a_map_through_split_replacement_and_merge() {
    let mut rng = crate::campaign::Rng::from_env();
    let mut catalog = Catalog::default();
    let mut model = BTreeMap::<String, Store>::new();
    validate(&catalog, &model);
    for step in 0..24000 {
        let name = format!("prefix/α/{:04}", rng.below(2500));
        let removed = model.remove(&name);
        if let Some(old) = &removed {
            catalog.remove(old);
        }
        assert!(!catalog.has(&name));
        if removed.is_none() || rng.below(2) == 0 {
            let s = match rng.below(3) {
                0 => Store::fresh(&name, StoreKind::Bytes, None),
                1 => Store::fresh(&name, StoreKind::Journal, None),
                _ => Store::fresh(&name, StoreKind::Managed, Some("v1")),
            }
            .unwrap();
            catalog.insert(s.clone());
            model.insert(name, s);
        }
        if let Some(old) = &removed {
            assert!(matches!(catalog.check(old), Err(Error::StaleHandle)));
        }
        if step % 191 == 0 {
            validate(&catalog, &model);
        }
    }
    let saved = catalog.clone();
    let original = model.clone();
    while let Some((_, s)) = if rng.below(2) == 0 {
        model.pop_first()
    } else {
        model.pop_last()
    } {
        catalog.remove(&s);
        if model.len().is_multiple_of(43) {
            validate(&catalog, &model);
        }
    }
    assert!(catalog.blocks.is_empty());
    validate(&saved, &original);
}

#[test]
fn changing_a_large_catalog_clones_only_the_affected_handles() {
    let mut c = Catalog::default();
    for i in 0..10000 {
        c.insert(Store::fresh(&format!("{i:05}"), StoreKind::Bytes, None).unwrap());
    }
    let older = c.clone();
    let victim = c.get("04444", None).unwrap();
    let new = Store::fresh(victim.name(), StoreKind::Managed, Some("v2")).unwrap();
    c.remove(&victim);
    c.insert(new.clone());
    older.check(&victim).unwrap();
    c.check(&new).unwrap();
    assert!(matches!(c.get("04444", None), Err(Error::Managed)));
    assert!(matches!(c.check(&victim), Err(Error::StaleHandle)));
    assert!(matches!(older.check(&new), Err(Error::StaleHandle)));
    assert!(c.bytes() > older.bytes());
    assert_eq!(older.blocks.len(), c.blocks.len());
    assert_eq!(
        older
            .blocks
            .iter()
            .zip(&c.blocks)
            .filter(|(a, b)| !Arc::ptr_eq(a, b))
            .count(),
        1
    );
}
