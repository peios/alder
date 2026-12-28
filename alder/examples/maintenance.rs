//! Replace a membership list and its reverse index at a single boundary.
//! Run with `cargo run -p alder --example maintenance`.
use alder::{Database, MaintenanceOptions, Position, Result, Scan};

const GROUP: u64 = 7;
const MEMBERS: u64 = 2048;

fn pair(left: u64, right: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&left.to_be_bytes());
    bytes[8..].copy_from_slice(&right.to_be_bytes());
    bytes
}

fn main() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Database::create(tmp.path().join("groups"))?;
    let mut setup = db.write()?;
    let members = setup.create_store("members")?;
    let groups = setup.create_store("groups")?;
    let events = setup.create_journal("events")?;
    for person in 0..MEMBERS {
        setup.put(&members, pair(GROUP, person), [])?;
        setup.put(&groups, pair(person, GROUP), [])?;
    }
    setup.commit()?;

    let original = db.read_durable()?;
    let boundary = original.durable_position().unwrap();
    let mut limits = MaintenanceOptions::default();
    limits.expected = Some(boundary);
    limits.max_edits = MEMBERS * 4 + 1;
    limits.scratch_bytes = 8 << 20;
    let mut update = db.maintenance(limits)?;
    for old in 0..MEMBERS {
        let new = old + MEMBERS;
        update.remove(&members, pair(GROUP, old))?;
        update.remove(&groups, pair(old, GROUP))?;
        update.put(&members, pair(GROUP, new), [])?;
        update.put(&groups, pair(new, GROUP), [])?;
        if (old + 1) % 256 == 0 {
            update.stage()?;
        }
    }
    // The request ID belongs in the same publication as the data.
    update.append(&events, "replace-members-42")?;
    assert!(original.contains_key(&members, pair(GROUP, 0))?);
    assert!(!update.contains_key(&members, pair(GROUP, 0))?);
    assert!(update.contains_key(&groups, pair(MEMBERS, GROUP))?);
    let receipt = update.publish()?;
    drop(update);
    // A view from before the publication still reads the old members. The
    // space they take is reused only after it is gone.
    assert!(original.contains_key(&members, pair(GROUP, 0))?);
    assert!(db.stats().held_pages > 0);
    drop(original);

    let current = db.read_durable()?;
    assert_eq!(current.sequence(), receipt.sequence());
    assert_eq!(current.keys(&members, Scan::all())?.len(), MEMBERS as usize);
    for person in MEMBERS..MEMBERS * 2 {
        assert!(current.contains_key(&members, pair(GROUP, person))?);
        assert!(current.contains_key(&groups, pair(person, GROUP))?);
    }
    let saved = Position::decode(&boundary.encode())?;
    let mut tail = current.since(&events, saved)?;
    assert_eq!(tail.next().unwrap()?.1, b"replace-members-42");
    assert!(tail.next().is_none());
    println!("Published {MEMBERS} memberships and one journal entry");
    db.verify()?;
    let copy = current.backup(tmp.path().join("backup"))?;
    assert_ne!(copy.id(), db.id());
    copy.verify()?;
    println!("Verified the original database and an independent backup");
    Ok(())
}
