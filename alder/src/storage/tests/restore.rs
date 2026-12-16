use super::*;

fn restored(image: &Image) -> Result<Trial> {
    let src = FaultDevice::new(image.clone());
    let dst = FaultDevice::new(Image::empty());
    Storage::restore(&src, &dst, LIMITS)?;
    assert_eq!(src.position(), 0, "restore wrote to its source");
    let recovered = open(dst.image().after_power_loss(Survivors::Nothing))?;
    recovered.disk.verify()?;
    Ok(recovered)
}

#[test]
fn restore_recovers_the_same_prefix_as_open_through_nested_crashes() -> Result<()> {
    let mut original = open(empty())?;
    for i in 1..=5u8 {
        original.append(&batch(i), u64::from(i), i % 2 == 1)?;
        if i == 2 || i == 4 {
            original.seal()?;
        }
    }
    let plan = Cuts {
        samples: 2,
        ..Cuts::default()
    };
    let id = original.disk.id();
    let mut total = 0;
    for cut in original.dev.trace().crashes(plan) {
        let reference = open(cut.image.clone())?;
        let copy = restored(&cut.image)?;
        assert_ne!(copy.disk.id(), id);
        copy.check(reference.disk.seq() as u8);
        total += 1;
        if total % 37 == 0 {
            for next in reference.dev.trace().crashes(plan) {
                let recovered = open(next.image.clone())?;
                restored(&next.image)?.check(recovered.disk.seq() as u8);
            }
        }
    }
    assert!(total > 100);
    Ok(())
}

#[test]
fn restore_repairs_the_staged_frame_and_includes_the_weak_successor() -> Result<()> {
    let mut original = open(empty())?;
    original
        .disk
        .log
        .ensure(&original.dev, LIMITS, 32, 32 * BLOCK)?;
    let first = Changes::from([(key(1), Some(vec![9; 120].into()))]);
    let second = Changes::from([(key(2), Some(vec![5; 100].into()))]);
    original.append(&first, 1, true)?;
    original.append(&second, 2, false)?;
    let mut image = original.dev.image();
    image.overwrite(Wal, LOG_START, &[0; BLOCK_SIZE]);
    let copy = restored(&image)?;
    assert_eq!(copy.disk.seq(), 2);
    assert_eq!(copy.tree.get(&copy.pager, &key(1))?, Some(vec![9; 120]));
    assert_eq!(copy.tree.get(&copy.pager, &key(2))?, Some(vec![5; 100]));
    original.append(&batch(3), 3, true)?;
    // No embedded copy for the final two-block group.
    let mut image = original.dev.image();
    image.overwrite(Wal, LOG_START + 2 * BLOCK, &[0; BLOCK_SIZE]);
    assert!(matches!(restored(&image), Err(Error::Corrupt(_))));
    Ok(())
}
