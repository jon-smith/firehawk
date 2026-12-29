//! Internal publication boundary for services whose writes share a single coordinator.

use std::{fmt, future::Future, num::NonZeroU16, sync::Arc};

use tokio::sync::{Mutex, broadcast};
use uuid::Uuid;

use crate::{Error, Service, ServiceRecord};

mod storage;

pub use crate::engine::subscriptions::{
    ProjectedChange, ProjectedPublication, ProjectedRecord, Subscription, SubscriptionEnd,
    SubscriptionPolicy, SubscriptionSnapshot,
};

pub use storage::{AtomicChangeStorage, BatchChangeStorage, PublishingStorage};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cursor {
    epoch: Uuid,
    position: u64,
}

pub enum Change<S: Service> {
    Created(ServiceRecord<S>),
    Updated(ServiceRecord<S>),
    /// The deleted record supplies its incarnation and immutable routing fields.
    /// Project the permitted deletion fields before sending to a client.
    Deleted(ServiceRecord<S>),
}

pub struct ChangeSet<S: Service> {
    first: Change<S>,
    rest: Vec<Change<S>>,
}

impl<S: Service> ChangeSet<S> {
    #[must_use]
    pub const fn new(first: Change<S>, rest: Vec<Change<S>>) -> Self {
        Self { first, rest }
    }

    pub fn iter(&self) -> impl Iterator<Item = &Change<S>> {
        std::iter::once(&self.first).chain(&self.rest)
    }
}

pub enum Commit<S: Service, T> {
    /// Supply every committed change in order. Use one set per independent write
    /// and one for an entire atomic batch.
    Confirmed {
        result: T,
        changes: Vec<ChangeSet<S>>,
    },
    /// The write outcome or required event data could not be established.
    Uncertain {
        result: T,
        /// Confirmed changes that can precede the gap in publication order.
        changes: Vec<ChangeSet<S>>,
    },
}

impl<S: Service, T> Commit<S, T> {
    pub const fn unchanged(result: T) -> Self {
        Self::Confirmed {
            result,
            changes: Vec::new(),
        }
    }

    pub const fn uncertain(result: T) -> Self {
        Self::Uncertain {
            result,
            changes: Vec::new(),
        }
    }

    pub fn changed(result: T, change: Change<S>) -> Self {
        Self::Confirmed {
            result,
            changes: vec![ChangeSet::new(change, Vec::new())],
        }
    }
}

pub struct Publication<S: Service> {
    pub cursor: Cursor,
    pub changes: ChangeSet<S>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Gap {
    Overflow,
    StreamEnded,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationError {
    Unavailable,
    TaskFailed,
}

impl fmt::Display for PublicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Unavailable => "subscription publication is unavailable",
            Self::TaskFailed => "subscription publication task failed",
        })
    }
}

impl std::error::Error for PublicationError {}

impl<E> From<PublicationError> for Error<E> {
    fn from(error: PublicationError) -> Self {
        match error {
            PublicationError::Unavailable => Self::PublicationUnavailable,
            PublicationError::TaskFailed => Self::PublicationFailed,
        }
    }
}

pub struct Snapshot<S: Service, T> {
    pub value: T,
    pub cursor: Cursor,
    pub feed: Feed<S>,
}

pub struct Feed<S: Service> {
    updates: Option<broadcast::Receiver<Arc<Publication<S>>>>,
}

impl<S: Service> Feed<S> {
    /// Reports a gap once, then ends. This is an unfiltered, trusted service feed.
    pub async fn next(&mut self) -> Option<Result<Arc<Publication<S>>, Gap>> {
        let updates = self.updates.as_mut()?;
        let gap = match updates.recv().await {
            Ok(publication) => return Some(Ok(publication)),
            Err(broadcast::error::RecvError::Lagged(_)) => Gap::Overflow,
            Err(broadcast::error::RecvError::Closed) => Gap::StreamEnded,
        };
        self.updates = None;
        Some(Err(gap))
    }
}

struct Epoch<S: Service> {
    cursor: Cursor,
    updates: broadcast::Sender<Arc<Publication<S>>>,
}

impl<S: Service> Epoch<S> {
    fn publish(&mut self, changes: Vec<ChangeSet<S>>) -> Option<()> {
        let count = u64::try_from(changes.len()).ok()?;
        self.cursor.position.checked_add(count)?;
        for changes in changes {
            self.cursor.position += 1;
            let _ = self.updates.send(Arc::new(Publication {
                cursor: self.cursor,
                changes,
            }));
        }
        Some(())
    }
}

/// Use one instance per service. Route every write for that service through it,
/// and take subscription snapshots against the same authoritative storage.
pub struct PublicationCoordinator<S: Service> {
    epoch: Arc<Mutex<Option<Epoch<S>>>>,
}

impl<S: Service + 'static> PublicationCoordinator<S> {
    #[must_use]
    pub fn new(capacity: NonZeroU16) -> Self {
        Self {
            epoch: Arc::new(Mutex::new(Some(Epoch {
                cursor: Cursor {
                    epoch: Uuid::now_v7(),
                    position: 0,
                },
                updates: broadcast::channel(usize::from(capacity.get())).0,
            }))),
        }
    }

    /// Takes the snapshot while writes are excluded. The read must include all
    /// committed writes, perform the required authorisation and avoid writing
    /// through this coordinator.
    pub async fn snapshot<T, E: From<PublicationError>>(
        &self,
        read: impl Future<Output = Result<T, E>>,
    ) -> Result<Snapshot<S, T>, E> {
        let guard = self.epoch.lock().await;
        let epoch = guard.as_ref().ok_or(PublicationError::Unavailable)?;
        let value = read.await?;
        let snapshot = Snapshot {
            value,
            cursor: epoch.cursor,
            feed: Feed {
                updates: Some(epoch.updates.subscribe()),
            },
        };
        drop(guard);
        Ok(snapshot)
    }

    /// Starts an owned task on the current Tokio runtime. Dropping the caller
    /// leaves the task to finish. An uncertain outcome seals the coordinator.
    pub async fn commit<T: Send + 'static>(
        &self,
        write: impl Future<Output = Commit<S, T>> + Send + 'static,
    ) -> Result<T, PublicationError> {
        let epoch = Arc::clone(&self.epoch);
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| PublicationError::Unavailable)?;
        runtime
            .spawn(async move {
                let mut guard = epoch.lock().await;
                // Leave the coordinator sealed if the write task unwinds or is dropped.
                let mut current = guard.take().ok_or(PublicationError::Unavailable)?;
                let result = match write.await {
                    Commit::Confirmed { result, changes } => {
                        *guard = current.publish(changes).is_some().then_some(current);
                        result
                    }
                    Commit::Uncertain { result, changes } => {
                        let _ = current.publish(changes);
                        drop(current);
                        result
                    }
                };
                drop(guard);
                Ok(result)
            })
            .await
            .map_err(|_| PublicationError::TaskFailed)?
    }
}

#[cfg(test)]
mod tests;
