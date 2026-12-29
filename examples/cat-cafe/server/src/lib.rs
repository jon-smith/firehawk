mod game;
mod layout;
mod rooms;
mod schema;
pub mod web;

pub use game::{Action, Care, Cat, Game, Turn, TurnRejection};

use std::{num::NonZeroU16, sync::Arc};

use firehawk::{
    Error, ModifyOutcome, NonEmptyString, Record, Revision, Schema, ServiceEngine, ServiceRequest,
    UpdateStorage, ValidationError,
    subscription::{PublicationCoordinator, PublishingStorage},
};
use firehawk_mongo::{MongoError, MongoStorage};
use mongodb::Database;
use serde::{Deserialize, Serialize};

use schema::{OwnerPolicy, PlayTurn, PlayTurnInput, Shifts};

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PlayerId(NonEmptyString);

impl PlayerId {
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        NonEmptyString::new(value).map(Self)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ShiftId(NonEmptyString);

impl ShiftId {
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        NonEmptyString::new(value).map(Self)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, Schema)]
#[firehawk(name = "cat_cafe_shifts", id = ShiftId, serde, subscriptions)]
pub struct Shift {
    #[firehawk(immutable, channel)]
    owner: PlayerId,
    #[firehawk(create_with = Game::open)]
    game: Game,
}

impl Shift {
    #[must_use]
    pub const fn owner(&self) -> &PlayerId {
        &self.owner
    }

    #[must_use]
    pub const fn game(&self) -> &Game {
        &self.game
    }
}

pub type ShiftRecord = Record<ShiftId, Shift>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TurnOutcome {
    Played(ShiftRecord),
    Rejected {
        shift: ShiftRecord,
        reason: TurnRejection,
    },
}

type CafeStorage = PublishingStorage<Shifts, MongoStorage<Shifts>>;

pub struct Cafe {
    world: Arc<rooms::World>,
    publication: Arc<PublicationCoordinator<Shifts>>,
    engine: ServiceEngine<Shifts, CafeStorage, OwnerPolicy>,
}

impl Cafe {
    pub async fn new(database: &Database) -> Result<Self, MongoError> {
        let capacity = NonZeroU16::new(64).unwrap_or(NonZeroU16::MIN);
        let publication = Arc::new(PublicationCoordinator::new(capacity));
        let storage =
            PublishingStorage::new(MongoStorage::new(database).await?, Arc::clone(&publication));
        Ok(Self {
            world: Arc::new(rooms::World::new(database).await?),
            publication,
            engine: ServiceEngine::new(storage, OwnerPolicy),
        })
    }

    /// The player identity must come from the application's authenticated context.
    #[must_use]
    pub const fn with_player<'a>(&'a self, player: &'a PlayerId) -> CafeRequest<'a> {
        CafeRequest {
            request: self.engine.with_context(player),
            player,
        }
    }
}

pub struct CafeRequest<'a> {
    request: ServiceRequest<'a, Shifts, CafeStorage, OwnerPolicy>,
    player: &'a PlayerId,
}

impl CafeRequest<'_> {
    pub async fn open_shift(&self) -> Result<ShiftRecord, Error<MongoError>> {
        self.request
            .create(ShiftCreate {
                owner: self.player.clone(),
            })
            .await
    }

    pub async fn get_shift(&self, id: &ShiftId) -> Result<ShiftRecord, Error<MongoError>> {
        self.request.get(id).await
    }

    /// Invalid gameplay choices return the unchanged shift without advancing its revision.
    /// Stale revisions are rejected even when the action would be invalid.
    pub async fn play_turn(
        &self,
        id: &ShiftId,
        revision: Revision,
        turn: Turn,
    ) -> Result<TurnOutcome, Error<MongoError>> {
        play_turn(&self.request, id, revision, turn).await
    }
}

async fn play_turn<A: UpdateStorage<Shifts>>(
    request: &ServiceRequest<'_, Shifts, A, OwnerPolicy>,
    id: &ShiftId,
    revision: Revision,
    turn: Turn,
) -> Result<TurnOutcome, Error<A::Error>> {
    let outcome = request
        .call::<PlayTurn>(PlayTurnInput {
            id: id.clone(),
            revision,
            turn,
        })
        .await?;
    Ok(match outcome {
        ModifyOutcome::Updated(record) => TurnOutcome::Played(record),
        ModifyOutcome::Rejected { record, reason } => TurnOutcome::Rejected {
            shift: record,
            reason,
        },
    })
}

#[cfg(test)]
mod tests;
