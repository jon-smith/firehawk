use std::{
    convert::Infallible,
    future::{Future, ready},
};

use firehawk::{
    Existing, MethodPolicy, Policy, PolicyError, Revision, SchemaService, Service, ServiceRecord,
    StateRequirement, UpdateCheck, UpdateMethod, ValidationError, WriteTarget,
};
use firehawk_mongo::{MongoError, MongoQuery, MongoSchema, MongoWriteSchema};
use mongodb::{IndexModel, bson::Document};

use crate::{PlayerId, Shift, ShiftCreate, ShiftFilter, ShiftId, ShiftUpdate, Turn, TurnRejection};

pub struct Shifts;

pub struct UpdateShift {
    pub turn: Turn,
    pub update: ShiftUpdate,
}

impl Service for Shifts {
    type Id = ShiftId;
    type Data = Shift;
    type Create = ShiftCreate;
    type Update = UpdateShift;
    type Patch = Infallible;
    type Filter = ShiftFilter;
    type Order = ();
    type Cursor = ShiftId;

    fn schema_metadata() -> Option<firehawk::SchemaMetadata> {
        SchemaService::<Shift>::schema_metadata()
    }
}

impl MongoSchema for Shifts {
    const COLLECTION: &'static str = <SchemaService<Shift> as MongoSchema>::COLLECTION;

    fn query(
        filter: ShiftFilter,
        (): (),
        after: Option<ShiftId>,
    ) -> Result<MongoQuery, MongoError> {
        SchemaService::<Shift>::query(filter, (), after)
    }

    fn cursor(record: &ServiceRecord<Self>) -> ShiftId {
        record.id.clone()
    }

    fn indexes() -> Vec<IndexModel> {
        SchemaService::<Shift>::indexes()
    }
}

impl MongoWriteSchema for Shifts {
    const MUTABLE_FIELDS: &'static [&'static str] =
        <SchemaService<Shift> as MongoWriteSchema>::MUTABLE_FIELDS;

    fn create_data(input: ShiftCreate) -> Shift {
        SchemaService::<Shift>::create_data(input)
    }

    fn update_fields(input: UpdateShift) -> Result<Document, MongoError> {
        SchemaService::<Shift>::update_fields(input.update)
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
        inputs: &[&ShiftCreate],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(authorize(inputs.iter().all(|input| &input.owner == player)))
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
    if record.data.game.play(check.input.turn).as_ref() != Ok(&check.input.update.game) {
        return Err(PolicyError::Validation(ValidationError(
            "invalid turn result".into(),
        )));
    }
    Ok(())
}

pub struct PlayTurn;

pub struct PlayTurnInput {
    pub id: ShiftId,
    pub revision: Revision,
    pub turn: Turn,
}

impl UpdateMethod<Shifts> for PlayTurn {
    const NAME: &'static str = "play_turn";
    type Input = PlayTurnInput;
    type Rejection = TurnRejection;

    fn target(input: &Self::Input) -> WriteTarget<ShiftId> {
        WriteTarget::at_revision(input.id.clone(), input.revision)
    }

    fn transform(
        input: Self::Input,
        record: &ServiceRecord<Shifts>,
    ) -> Result<UpdateShift, TurnRejection> {
        let game = record.data.game.play(input.turn)?;
        Ok(UpdateShift {
            turn: input.turn,
            update: ShiftUpdate { game },
        })
    }
}

impl MethodPolicy<Shifts, PlayTurn> for OwnerPolicy {
    fn before_method(
        &self,
        _player: &PlayerId,
        _input: &PlayTurnInput,
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }
}
