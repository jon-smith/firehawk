mod game;
mod schema;

pub use game::{Action, Care, Cat, Game, Turn, TurnRejection};

use firehawk::{
    Error, NonEmptyString, Record, Revision, ServiceEngine, ServiceRequest, UpdateStorage,
    ValidationError, WriteTarget,
};
use firehawk_mongo::{MongoError, MongoStorage};
use mongodb::Database;
use serde::{Deserialize, Serialize};

use schema::{OwnerPolicy, Shifts, UpdateShift};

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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Shift {
    owner: PlayerId,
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
    engine: ServiceEngine<Shifts, MongoStorage<Shifts>, OwnerPolicy>,
}

impl Cafe {
    pub async fn new(database: &Database) -> Result<Self, MongoError> {
        Ok(Self {
            engine: ServiceEngine::new(MongoStorage::new(database).await?, OwnerPolicy),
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
    request: ServiceRequest<'a, Shifts, MongoStorage<Shifts>, OwnerPolicy>,
    player: &'a PlayerId,
}

impl CafeRequest<'_> {
    pub async fn open_shift(&self) -> Result<ShiftRecord, Error<MongoError>> {
        self.request.create(self.player.clone()).await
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
    let current = request.get(id).await.map_err(|error| match error {
        Error::NotFound => Error::Conflict { expected: revision },
        error => error,
    })?;
    if current.metadata.revision != revision {
        return Err(Error::Conflict { expected: revision });
    }
    match current.data.game.play(turn) {
        Ok(game) => request
            .update(WriteTarget::at_record(&current), UpdateShift { turn, game })
            .await
            .map(TurnOutcome::Played),
        Err(reason) => Ok(TurnOutcome::Rejected {
            shift: current,
            reason,
        }),
    }
}

#[cfg(test)]
mod tests;
