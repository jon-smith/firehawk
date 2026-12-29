use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
};

use firehawk::{
    AtomicError, AtomicResult, BatchError, BatchOutcome, BatchResult, Error, Mutation,
    ServiceReceipt, ServiceRecord,
    subscription::{AtomicChangeStorage, BatchChangeStorage, Change, ChangeSet, Commit},
};
use futures_util::TryStreamExt;
use mongodb::{
    ClientSession,
    bson::Document,
    options::{ReadConcern, ReadPreference},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    MongoError, MongoStorage, MongoWriteSchema,
    atomic::{aborted, commit_error, operation_error},
    codec,
    plan::{self, PreparedWrite, WriteKind, WriteSpec},
    response::BulkReport,
    storage::{encode_id, ids_filter, storage_error},
};

type Outcome<S> = BatchOutcome<ServiceReceipt<S>, MongoError>;
type BatchCommit<S> = Commit<S, BatchResult<ServiceReceipt<S>, MongoError>>;
type AtomicCommit<S> = Commit<S, AtomicResult<ServiceReceipt<S>, MongoError>>;
type CapturedTransaction<S> = (Vec<ServiceReceipt<S>>, Option<ChangeSet<S>>);
type Images<S> = HashMap<<S as firehawk::Service>::Id, ServiceRecord<S>>;

impl<S> BatchChangeStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn write_many_with_changes(&self, mutations: Vec<Mutation<S>>) -> BatchCommit<S> {
        let count = mutations.len();
        let prepared = plan::prepare_batch::<S>(&self.collection.namespace(), mutations);
        let mut progress = BatchProgress::new(count);
        let writes = match prepared {
            Ok(writes) => writes,
            Err((_, error)) => return progress.interrupted(error, false),
        };
        for wave in capture_waves(writes) {
            let (specs, models): (Vec<_>, Vec<_>) = wave.into_iter().unzip();
            let deleted = match self.read_images(delete_ids(&specs), None).await {
                Ok(deleted) => deleted,
                Err(error) => return progress.interrupted(error, false),
            };
            let report = self.execute_bulk(models).await;
            let outcomes = self.resolve_writes(&specs, &report, None).await;
            let unknown = outcomes
                .iter()
                .any(|outcome| matches!(outcome, BatchOutcome::Unknown { .. }));
            let succeeded = specs.iter().zip(&outcomes).filter_map(|(spec, outcome)| {
                matches!(outcome, BatchOutcome::Succeeded(_)).then_some(spec)
            });
            let changes = self.capture_wave(succeeded, deleted, None).await;
            progress.outcomes.extend(outcomes);
            match changes {
                Ok(changes) => progress.changes.extend(
                    changes
                        .into_iter()
                        .map(|change| ChangeSet::new(change, Vec::new())),
                ),
                Err(error) => return progress.interrupted(error, true),
            }
            if unknown || report.interrupted() {
                return progress.interrupted(report.root_error(), unknown);
            }
        }
        progress.complete()
    }
}

impl<S> AtomicChangeStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn atomic_with_changes(&self, mutations: Vec<Mutation<S>>) -> AtomicCommit<S> {
        if mutations.is_empty() {
            return Commit::unchanged(Ok(Vec::new()));
        }
        let prepared = match plan::prepare_batch::<S>(&self.collection.namespace(), mutations) {
            Ok(prepared) => prepared,
            Err((index, error)) => {
                return Commit::unchanged(Err(AtomicError::Aborted {
                    index: Some(index),
                    error,
                }));
            }
        };
        let mut session = match self.begin_atomic().await {
            Ok(session) => session,
            Err(error) => return Commit::unchanged(Err(aborted(error))),
        };
        let (receipts, changes) = match self.capture_transaction(prepared, &mut session).await {
            Ok(capture) => capture,
            Err(error) => {
                let _ = session.abort_transaction().await;
                return Commit::unchanged(Err(error));
            }
        };
        match session.commit_transaction().await {
            Ok(()) => Commit::Confirmed {
                result: Ok(receipts),
                changes: changes.into_iter().collect(),
            },
            Err(error) => match commit_error(error, receipts) {
                unknown @ AtomicError::CommitUnknown { .. } => Commit::uncertain(Err(unknown)),
                aborted => Commit::unchanged(Err(aborted)),
            },
        }
    }
}

impl<S> MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn capture_transaction(
        &self,
        prepared: Vec<PreparedWrite<S::Id>>,
        session: &mut ClientSession,
    ) -> Result<CapturedTransaction<S>, AtomicError<ServiceReceipt<S>, MongoError>> {
        let mut receipts = Vec::with_capacity(prepared.len());
        let mut changes = Vec::with_capacity(prepared.len());
        for wave in capture_waves(prepared) {
            let (specs, models): (Vec<_>, Vec<_>) = wave.into_iter().unzip();
            let offset = receipts.len();
            let deleted = self
                .read_images(delete_ids(&specs), Some(session))
                .await
                .map_err(abort_capture)?;
            let result = self
                .collection
                .client()
                .bulk_write(models)
                .ordered(true)
                .verbose_results()
                .session(&mut *session)
                .await
                .map_err(|error| operation_error(error, offset))?;
            let report = BulkReport::from_result(Ok(result));
            let outcomes = self.resolve_writes(&specs, &report, Some(session)).await;
            for (index, outcome) in outcomes.into_iter().enumerate() {
                match outcome {
                    BatchOutcome::Succeeded(receipt) => receipts.push(receipt),
                    BatchOutcome::Failed(error) => {
                        return Err(AtomicError::Aborted {
                            index: Some(offset + index),
                            error,
                        });
                    }
                    _ => {
                        return Err(AtomicError::Aborted {
                            index: Some(offset + index),
                            error: report.root_error(),
                        });
                    }
                }
            }
            changes.extend(
                self.capture_wave(specs.iter(), deleted, Some(session))
                    .await
                    .map_err(abort_capture)?,
            );
        }
        let mut changes = changes.into_iter();
        Ok((
            receipts,
            changes
                .next()
                .map(|first| ChangeSet::new(first, changes.collect())),
        ))
    }

    async fn capture_wave<'a>(
        &self,
        succeeded: impl Iterator<Item = &'a WriteSpec<S::Id>> + Clone + Send,
        mut deleted: Images<S>,
        session: Option<&mut ClientSession>,
    ) -> Result<Vec<Change<S>>, Error<MongoError>>
    where
        S::Id: 'a,
    {
        let ids = succeeded
            .clone()
            .filter(|spec| !matches!(spec.kind, WriteKind::Delete))
            .map(|spec| &spec.target.id);
        let mut stored = self.read_images(ids, session).await?;
        succeeded
            .map(|spec| {
                let id = &spec.target.id;
                let change = match spec.kind {
                    WriteKind::Insert => stored.remove(id).map(Change::Created),
                    WriteKind::Update => stored.remove(id).map(Change::Updated),
                    WriteKind::Delete => deleted.remove(id).map(Change::Deleted),
                };
                change.ok_or(Error::InvalidResponse("missing committed bulk record"))
            })
            .collect()
    }

    async fn read_images<'a>(
        &self,
        ids: impl Iterator<Item = &'a S::Id> + Send,
        session: Option<&mut ClientSession>,
    ) -> Result<Images<S>, Error<MongoError>>
    where
        S::Id: 'a,
    {
        let keys = ids.map(encode_id).collect::<Result<Vec<_>, _>>()?;
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let query = self
            .collection
            .find(ids_filter(keys))
            .selection_criteria(ReadPreference::Primary.into());
        let documents: Vec<Document> = if let Some(session) = session {
            query
                .session(&mut *session)
                .await
                .map_err(storage_error)?
                .stream(session)
                .try_collect()
                .await
                .map_err(storage_error)?
        } else {
            query
                .read_concern(ReadConcern::local())
                .await
                .map_err(storage_error)?
                .try_collect()
                .await
                .map_err(storage_error)?
        };
        documents
            .into_iter()
            .map(|document| {
                let record: ServiceRecord<S> = codec::decode(document)?;
                Ok((record.id.clone(), record))
            })
            .collect()
    }
}

fn delete_ids<Id>(specs: &[WriteSpec<Id>]) -> impl Iterator<Item = &Id> {
    specs
        .iter()
        .filter(|spec| matches!(spec.kind, WriteKind::Delete))
        .map(|spec| &spec.target.id)
}

const fn abort_capture<T>(error: Error<MongoError>) -> AtomicError<T, MongoError> {
    AtomicError::Aborted { index: None, error }
}

// Repeated targets need separate native writes so each image is captured before the next mutation.
fn capture_waves<Id: Eq + Hash + Clone>(
    writes: Vec<PreparedWrite<Id>>,
) -> Vec<Vec<PreparedWrite<Id>>> {
    let mut waves = Vec::new();
    let mut wave = Vec::new();
    let mut targets = HashSet::new();
    for (spec, model) in writes {
        if !targets.insert(spec.target.id.clone()) {
            waves.push(std::mem::take(&mut wave));
            targets.clear();
            targets.insert(spec.target.id.clone());
        }
        wave.push((spec, model));
    }
    if !wave.is_empty() {
        waves.push(wave);
    }
    waves
}

struct BatchProgress<S: MongoWriteSchema> {
    count: usize,
    outcomes: Vec<Outcome<S>>,
    changes: Vec<ChangeSet<S>>,
}

impl<S: MongoWriteSchema> BatchProgress<S> {
    fn new(count: usize) -> Self {
        Self {
            count,
            outcomes: Vec::with_capacity(count),
            changes: Vec::new(),
        }
    }

    fn complete(self) -> BatchCommit<S> {
        if self.outcomes.len() != self.count
            || self.outcomes.iter().any(|outcome| {
                !matches!(
                    outcome,
                    BatchOutcome::Succeeded(_) | BatchOutcome::Failed(_)
                )
            })
        {
            return self.interrupted(Error::InvalidResponse("incomplete bulk outcomes"), true);
        }
        let results = self
            .outcomes
            .into_iter()
            .filter_map(|outcome| match outcome {
                BatchOutcome::Succeeded(receipt) => Some(Ok(receipt)),
                BatchOutcome::Failed(error) => Some(Err(error)),
                _ => None,
            })
            .collect();
        Commit::Confirmed {
            result: Ok(results),
            changes: self.changes,
        }
    }

    fn interrupted(mut self, error: Error<MongoError>, uncertain: bool) -> BatchCommit<S> {
        self.outcomes
            .resize_with(self.count, || BatchOutcome::NotAttempted);
        let result = Err(BatchError::Interrupted {
            error,
            outcomes: self.outcomes,
        });
        if uncertain {
            Commit::Uncertain {
                result,
                changes: self.changes,
            }
        } else {
            Commit::Confirmed {
                result,
                changes: self.changes,
            }
        }
    }
}
