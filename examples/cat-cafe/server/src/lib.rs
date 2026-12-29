mod game;
mod schema;
pub mod web;

pub use game::{Action, Care, Cat, Game, Turn, TurnRejection};

use std::sync::Arc;

use firehawk::{
    Error, ModifyOutcome, NonEmptyString, Record, Revision, Schema, ServiceEngine, ServiceRequest,
    UpdateStorage, ValidationError,
};
use firehawk_mongo::{MongoError, MongoStorage};
use mongodb::Database;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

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
#[firehawk(name = "cat_cafe_shifts", id = ShiftId, serde)]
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

pub struct Cafe {
    turns: broadcast::Sender<Arc<ShiftRecord>>,
    engine: ServiceEngine<Shifts, MongoStorage<Shifts>, OwnerPolicy>,
}

impl Cafe {
    pub async fn new(database: &Database) -> Result<Self, MongoError> {
        Ok(Self {
            turns: broadcast::channel(64).0,
            engine: ServiceEngine::new(MongoStorage::new(database).await?, OwnerPolicy),
        })
    }

    /// The player identity must come from the application's authenticated context.
    #[must_use]
    pub const fn with_player<'a>(&'a self, player: &'a PlayerId) -> CafeRequest<'a> {
        CafeRequest {
            request: self.engine.with_context(player),
            player,
            turns: &self.turns,
        }
    }
}

pub struct CafeRequest<'a> {
    request: ServiceRequest<'a, Shifts, MongoStorage<Shifts>, OwnerPolicy>,
    player: &'a PlayerId,
    turns: &'a broadcast::Sender<Arc<ShiftRecord>>,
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
        let outcome = play_turn(&self.request, id, revision, turn).await?;
        if let TurnOutcome::Played(record) = &outcome {
            let _ = self.turns.send(Arc::new(record.clone()));
        }
        Ok(outcome)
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
