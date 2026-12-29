use std::{
    convert::Infallible,
    future::{Future, ready},
};

use firehawk::{
    Existing, Policy, PolicyError, Service, ServiceRecord, StateRequirement, UpdateCheck,
    ValidationError,
};
use firehawk_mongo::{MongoError, MongoQuery, MongoSchema, MongoWriteSchema};
use mongodb::bson::{self, Document, doc};

use crate::{Game, PlayerId, Shift, ShiftId, Turn};

pub struct Shifts;

pub struct UpdateShift {
    pub turn: Turn,
    pub game: Game,
}

impl Service for Shifts {
    type Id = ShiftId;
    type Data = Shift;
    type Create = PlayerId;
    type Update = UpdateShift;
    type Patch = Infallible;
    type Filter = Infallible;
    type Order = ();
    type Cursor = ();
}

impl MongoSchema for Shifts {
    const COLLECTION: &'static str = "cat_cafe_shifts";

    fn query(filter: Infallible, (): (), _after: Option<()>) -> MongoQuery {
        match filter {}
    }

    fn cursor(_record: &ServiceRecord<Self>) {}
}

impl MongoWriteSchema for Shifts {
    const MUTABLE_FIELDS: &'static [&'static str] = &["game"];

    fn create_data(owner: PlayerId) -> Shift {
        Shift {
            owner,
            game: Game::open(),
        }
    }

    fn update_fields(input: UpdateShift) -> Result<Document, MongoError> {
        Ok(doc! { "game": bson::to_bson(&input.game)? })
    }

    fn patch_fields(input: Infallible) -> Result<Document, MongoError> {
        match input {}
    }
}

pub struct OwnerPolicy;

impl Policy<Shifts> for OwnerPolicy {
    type Context = PlayerId;

    const UPDATE_STATE: StateRequirement = StateRequirement::Existing;

    fn before_get(
        &self,
        _player: &PlayerId,
        _ids: &[&ShiftId],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn after_read(
        &self,
        player: &PlayerId,
        records: &[&ServiceRecord<Shifts>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(authorize(
            records.iter().all(|record| record.data.owner() == player),
        ))
    }

    fn before_create(
        &self,
        player: &PlayerId,
        inputs: &[&PlayerId],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(authorize(inputs.iter().all(|owner| *owner == player)))
    }

    fn before_update(
        &self,
        _player: &PlayerId,
        inputs: &[UpdateCheck<'_, Shifts>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(inputs.iter().try_for_each(validate_update))
    }
}

const fn authorize(allowed: bool) -> Result<(), PolicyError> {
    if allowed {
        Ok(())
    } else {
        Err(PolicyError::Forbidden)
    }
}

fn validate_update(check: &UpdateCheck<'_, Shifts>) -> Result<(), PolicyError> {
    let Existing::Record(record) = check.existing else {
        return Err(PolicyError::Forbidden);
    };
    if check.target.expected_revision().is_none() {
        return Err(PolicyError::Validation(ValidationError(
            "a revision is required".into(),
        )));
    }
    if record.data.game.play(check.input.turn).as_ref() != Ok(&check.input.game) {
        return Err(PolicyError::Validation(ValidationError(
            "invalid turn result".into(),
        )));
    }
    Ok(())
}
