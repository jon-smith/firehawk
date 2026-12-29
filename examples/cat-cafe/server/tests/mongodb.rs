use cat_cafe::{
    Action, Cafe, Care, Cat, PlayerId, ShiftId, ShiftRecord, Turn, TurnOutcome, TurnRejection,
};
use firehawk::{Error, Revision};
use mongodb::{Client, Database, bson::oid::ObjectId};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn database() -> Result<Database> {
    let uri = std::env::var("FIREHAWK_MONGODB_URI")?;
    let client = Client::with_uri_str(uri).await?;
    Ok(client.database(&format!("cat_cafe_test_{}", ObjectId::new().to_hex())))
}

fn played(outcome: TurnOutcome) -> Result<ShiftRecord> {
    match outcome {
        TurnOutcome::Played(shift) => Ok(shift),
        TurnOutcome::Rejected { reason, .. } => {
            Err(format!("unexpected rejection: {reason:?}").into())
        }
    }
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn full_shift_persists_and_replay_creates_a_fresh_record() -> Result<()> {
    let database = database().await?;
    let cafe = Cafe::new(&database).await?;
    let owner = PlayerId::new("owner")?;
    let player = cafe.with_player(&owner);
    let mut shift = player.open_shift().await?;
    let id = shift.id.clone();
    assert_eq!(shift.metadata.revision, Revision::INITIAL);
    assert_eq!(shift.data.owner(), &owner);

    for (cat, care) in [
        (Cat::Mochi, Care::Play),
        (Cat::Miso, Care::Feed),
        (Cat::Nori, Care::Rest),
        (Cat::Miso, Care::Rest),
        (Cat::Mochi, Care::Rest),
    ] {
        let introduce = Turn {
            cat,
            action: Action::Introduce,
        };
        assert_eq!(
            player
                .play_turn(&id, shift.metadata.revision, introduce)
                .await?,
            TurnOutcome::Rejected {
                shift: shift.clone(),
                reason: TurnRejection::NotReady(care)
            }
        );
        assert_eq!(player.get_shift(&id).await?, shift);
        shift = played(
            player
                .play_turn(
                    &id,
                    shift.metadata.revision,
                    Turn {
                        cat,
                        action: Action::Care(care),
                    },
                )
                .await?,
        )?;
        shift = played(
            player
                .play_turn(&id, shift.metadata.revision, introduce)
                .await?,
        )?;
        assert_eq!(shift.data.owner(), &owner);
    }

    let reopened = Cafe::new(&database).await?;
    let persisted = reopened
        .with_player(&PlayerId::new(owner.as_str())?)
        .get_shift(&ShiftId::new(id.as_str())?)
        .await?;
    assert_eq!(persisted, shift);
    assert_eq!(
        persisted.data.game().visits(),
        &[Cat::Mochi, Cat::Miso, Cat::Nori, Cat::Miso, Cat::Mochi]
    );
    assert_eq!(persisted.data.game().visitor(), None);
    assert_eq!(persisted.metadata.revision.get(), 11);
    assert_eq!(
        player
            .play_turn(
                &id,
                shift.metadata.revision,
                Turn {
                    cat: Cat::Mochi,
                    action: Action::Care(Care::Rest)
                }
            )
            .await?,
        TurnOutcome::Rejected {
            shift: shift.clone(),
            reason: TurnRejection::ShiftComplete
        }
    );

    let replay = player.open_shift().await?;
    assert_ne!(replay.id, id);
    assert_eq!(replay.data.game().visits(), []);
    assert_eq!(replay.metadata.revision, Revision::INITIAL);
    assert_eq!(player.get_shift(&id).await?, shift);
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn concurrent_turns_cannot_overwrite_each_other_or_bypass_ownership() -> Result<()> {
    let database = database().await?;
    let cafe = Cafe::new(&database).await?;
    let owner = PlayerId::new("owner")?;
    let other = PlayerId::new("other")?;
    let player = cafe.with_player(&owner);
    let second_tab = cafe.with_player(&owner);
    let intruder = cafe.with_player(&other);
    let shift = player.open_shift().await?;
    let revision = shift.metadata.revision;
    let mochi = Turn {
        cat: Cat::Mochi,
        action: Action::Care(Care::Play),
    };
    let miso = Turn {
        cat: Cat::Miso,
        action: Action::Care(Care::Feed),
    };

    assert!(matches!(
        intruder.get_shift(&shift.id).await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        intruder.play_turn(&shift.id, revision, mochi).await,
        Err(Error::Forbidden)
    ));

    let (first, second) = tokio::join!(
        player.play_turn(&shift.id, revision, mochi),
        second_tab.play_turn(&shift.id, revision, miso),
    );
    assert!(matches!(
        (&first, &second),
        (Ok(TurnOutcome::Played(_)), Err(Error::Conflict { expected }))
            | (Err(Error::Conflict { expected }), Ok(TurnOutcome::Played(_)))
                if *expected == revision
    ));

    let current = player.get_shift(&shift.id).await?;
    assert_eq!(current.metadata.revision.get(), 2);
    let game = current.data.game();
    assert_ne!(
        game.need(Cat::Miso).is_none(),
        game.need(Cat::Mochi).is_none()
    );
    assert!(matches!(
        player.play_turn(&shift.id, revision, Turn { cat: Cat::Nori, action: Action::Introduce }).await,
        Err(Error::Conflict { expected }) if expected == revision
    ));
    assert!(matches!(
        intruder.play_turn(&shift.id, revision, mochi).await,
        Err(Error::Forbidden)
    ));
    assert_eq!(player.get_shift(&shift.id).await?, current);
    database.drop().await?;
    Ok(())
}
