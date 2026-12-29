use std::{
    convert::Infallible,
    future::{Future, ready},
    sync::Mutex,
    time::SystemTime,
};

use firehawk::{
    BatchResult, Incarnation, Metadata, Policy, PolicyError, ServicePage, ServiceQuery, Storage,
    WriteTarget,
};

use super::*;
use crate::schema::UpdateShift;

struct TestStorage(Mutex<ShiftRecord>);

impl Storage<Shifts> for TestStorage {
    type Error = Infallible;

    fn get(
        &self,
        id: &ShiftId,
    ) -> impl Future<Output = Result<Option<ShiftRecord>, Error<Infallible>>> + Send {
        let record = self.0.lock().expect("test storage lock");
        ready(Ok((&record.id == id).then(|| record.clone())))
    }

    fn get_many(
        &self,
        ids: Vec<ShiftId>,
    ) -> impl Future<Output = BatchResult<ShiftRecord, Infallible>> + Send {
        let record = self.0.lock().expect("test storage lock");
        ready(Ok(ids
            .into_iter()
            .map(|id| {
                if id == record.id {
                    Ok(record.clone())
                } else {
                    Err(Error::NotFound)
                }
            })
            .collect()))
    }

    fn find(
        &self,
        _query: ServiceQuery<Shifts>,
    ) -> impl Future<Output = Result<ServicePage<Shifts>, Error<Infallible>>> + Send {
        ready(Err(Error::Unsupported("fixture query")))
    }
}

impl UpdateStorage<Shifts> for TestStorage {
    fn update(
        &self,
        target: WriteTarget<ShiftId>,
        input: UpdateShift,
    ) -> impl Future<Output = Result<ShiftRecord, Error<Infallible>>> + Send {
        ready(self.apply_update(&target, input))
    }
}

impl TestStorage {
    fn apply_update(
        &self,
        target: &WriteTarget<ShiftId>,
        input: UpdateShift,
    ) -> Result<ShiftRecord, Error<Infallible>> {
        let mut record = self.0.lock().expect("test storage lock");
        let expected = target
            .expected_revision()
            .ok_or(Error::InvalidResponse("missing revision guard"))?;
        if target.id != record.id
            || expected != record.metadata.revision
            || target.expected_incarnation() != Some(record.metadata.incarnation)
        {
            return Err(Error::Conflict { expected });
        }
        record.metadata.revision = expected.checked_next().ok_or(Error::RevisionExhausted)?;
        record.data.game = input.update.game;
        Ok(record.clone())
    }
}

fn fixture() -> (
    PlayerId,
    ShiftRecord,
    ServiceEngine<Shifts, TestStorage, OwnerPolicy>,
) {
    let owner = PlayerId::new("owner").expect("owner");
    let shift = ShiftRecord {
        id: ShiftId::new("shift").expect("shift ID"),
        data: Shift {
            owner: owner.clone(),
            game: Game::open(),
        },
        metadata: Metadata {
            incarnation: Incarnation::generate(),
            revision: Revision::INITIAL,
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
        },
    };
    let engine = ServiceEngine::new(TestStorage(Mutex::new(shift.clone())), OwnerPolicy);
    (owner, shift, engine)
}

#[tokio::test]
async fn rejected_turns_do_not_write_and_stale_turns_conflict() {
    let (owner, initial, engine) = fixture();
    let request = engine.with_context(&owner);
    let revision = initial.metadata.revision;
    let introduce = Turn {
        cat: Cat::Mochi,
        action: Action::Introduce,
    };
    let care = Turn {
        cat: Cat::Mochi,
        action: Action::Care(Care::Play),
    };

    assert_eq!(
        play_turn(&request, &initial.id, revision, introduce)
            .await
            .expect("invalid turn"),
        TurnOutcome::Rejected {
            shift: initial.clone(),
            reason: TurnRejection::NotReady(Care::Play)
        }
    );
    assert_eq!(request.get(&initial.id).await.expect("read"), initial);
    let missing = ShiftId::new("missing").expect("shift ID");
    assert!(matches!(
        play_turn(&request, &missing, revision, care).await,
        Err(Error::Conflict { expected }) if expected == revision
    ));
    let outcome = play_turn(&request, &initial.id, revision, care)
        .await
        .expect("care");
    assert!(
        matches!(outcome, TurnOutcome::Played(ref shift) if shift.metadata.revision.get() == 2)
    );
    assert!(matches!(
        play_turn(&request, &initial.id, revision, introduce).await,
        Err(Error::Conflict { expected }) if expected == revision
    ));
}

#[tokio::test]
async fn raw_updates_cannot_forge_progress_or_bypass_owner_and_revision_guards() {
    let (owner, initial, engine) = fixture();
    let request = engine.with_context(&owner);
    let stranger = PlayerId::new("stranger").expect("stranger");
    let intruder = engine.with_context(&stranger);
    let turn = Turn {
        cat: Cat::Mochi,
        action: Action::Care(Care::Play),
    };
    let game = initial.data.game.play(turn).expect("care");

    assert!(matches!(
        intruder.get(&initial.id).await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        play_turn(&intruder, &initial.id, Revision::INITIAL, turn).await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        intruder
            .update(
                WriteTarget::at_record(&initial),
                UpdateShift {
                    turn,
                    update: ShiftUpdate { game: game.clone() }
                }
            )
            .await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        request
            .update(
                initial.id.clone(),
                UpdateShift {
                    turn,
                    update: ShiftUpdate { game }
                }
            )
            .await,
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        request
            .update(
                WriteTarget::at_record(&initial),
                UpdateShift {
                    turn,
                    update: ShiftUpdate {
                        game: initial.data.game.clone()
                    }
                }
            )
            .await,
        Err(Error::Validation(_))
    ));
    assert_eq!(request.get(&initial.id).await.expect("read"), initial);
}

#[tokio::test]
async fn creation_policy_requires_the_authenticated_owner() {
    let owner = PlayerId::new("owner").expect("owner");
    let stranger = PlayerId::new("stranger").expect("stranger");
    let own = ShiftCreate {
        owner: owner.clone(),
    };
    let foreign = ShiftCreate { owner: stranger };
    assert!(OwnerPolicy.before_create(&owner, &[&own]).await.is_ok());
    assert!(matches!(
        OwnerPolicy.before_create(&owner, &[&own, &foreign]).await,
        Err(PolicyError::Forbidden)
    ));
}
