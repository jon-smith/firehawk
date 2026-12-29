use std::{collections::HashMap, error::Error as StdError, hash::Hash};

use firehawk::{BatchOutcome, Error, ServiceReceipt, WriteReceipt};
use futures_util::TryStreamExt;
use mongodb::{
    ClientSession,
    bson::{self, Document, doc},
    error::{ErrorKind, PartialBulkWriteResult, WriteError, WriteFailure},
    results::VerboseBulkWriteResult,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    MongoError, MongoSchema, MongoStorage,
    plan::{WriteKind, WriteSpec},
    revision::{self, ObservedRevision},
    storage::{encode_id, ids_filter, storage_error},
    write::write_error,
};

enum BulkFailure {
    ItemFailures(mongodb::error::Error),
    Interrupted(mongodb::error::Error),
    Unconfirmed(mongodb::error::Error),
}

pub struct BulkReport {
    pub result: VerboseBulkWriteResult,
    pub failures: HashMap<usize, WriteError>,
    failure: Option<BulkFailure>,
}

impl BulkReport {
    pub fn from_result(result: mongodb::error::Result<VerboseBulkWriteResult>) -> Self {
        match result {
            Ok(result) => Self {
                result,
                failures: HashMap::new(),
                failure: None,
            },
            Err(error) => {
                let mut result = VerboseBulkWriteResult::default();
                let mut failures = HashMap::new();
                let failure = if let ErrorKind::BulkWrite(details) = error.kind.as_ref() {
                    failures.clone_from(&details.write_errors);
                    if let Some(PartialBulkWriteResult::Verbose(partial)) = &details.partial_result
                    {
                        result.clone_from(partial);
                    }
                    if !details.write_concern_errors.is_empty() {
                        BulkFailure::Unconfirmed(error)
                    } else if error.source().is_some() {
                        BulkFailure::Interrupted(error)
                    } else {
                        BulkFailure::ItemFailures(error)
                    }
                } else {
                    BulkFailure::Unconfirmed(error)
                };
                Self {
                    result,
                    failures,
                    failure: Some(failure),
                }
            }
        }
    }

    pub const fn confirmed(&self) -> bool {
        !matches!(&self.failure, Some(BulkFailure::Unconfirmed(_)))
    }

    pub const fn interrupted(&self) -> bool {
        matches!(
            &self.failure,
            Some(BulkFailure::Interrupted(_) | BulkFailure::Unconfirmed(_))
        )
    }

    pub fn root_error(&self) -> Error<MongoError> {
        match &self.failure {
            Some(
                BulkFailure::ItemFailures(error)
                | BulkFailure::Interrupted(error)
                | BulkFailure::Unconfirmed(error),
            ) => storage_error(error.clone()),
            None => Error::Storage(MongoError::InvalidRecord(
                "bulk response omitted operation results",
            )),
        }
    }
}

impl<S> MongoStorage<S>
where
    S: MongoSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
{
    pub(crate) async fn resolve_writes(
        &self,
        specs: &[WriteSpec<S::Id>],
        report: &BulkReport,
        session: Option<&mut ClientSession>,
    ) -> Vec<BatchOutcome<ServiceReceipt<S>, MongoError>> {
        let lookup_ids: Vec<_> = specs
            .iter()
            .enumerate()
            .filter(|(index, spec)| {
                report.confirmed()
                    && matches!(spec.kind, WriteKind::Update)
                    && revision::needs_lookup(&spec.target)
                    && report
                        .result
                        .update_results
                        .get(index)
                        .is_some_and(|result| result.matched_count == 0)
            })
            .map(|(_, spec)| &spec.target.id)
            .collect();
        let revisions = if lookup_ids.is_empty() {
            Ok(HashMap::new())
        } else if report.interrupted() {
            Err(report.root_error())
        } else {
            self.lookup_revisions(lookup_ids, session).await
        };
        specs
            .iter()
            .enumerate()
            .map(|(index, spec)| {
                let result = known_outcome(spec, index, report, &revisions);
                match result {
                    Some(Ok(())) => BatchOutcome::Succeeded(WriteReceipt {
                        id: spec.target.id.clone(),
                    }),
                    Some(Err(error)) => BatchOutcome::Failed(error),
                    None => BatchOutcome::Unknown {
                        candidate: Some(WriteReceipt {
                            id: spec.target.id.clone(),
                        }),
                    },
                }
            })
            .collect()
    }

    async fn lookup_revisions(
        &self,
        ids: Vec<&S::Id>,
        session: Option<&mut ClientSession>,
    ) -> Result<HashMap<S::Id, ObservedRevision>, Error<MongoError>> {
        let ids = ids
            .into_iter()
            .map(encode_id)
            .collect::<Result<Vec<_>, _>>()?;
        let query = self
            .collection
            .find(ids_filter(ids))
            .projection(doc! { "_meta.revision": 1, "_meta.incarnation": 1 });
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
                .await
                .map_err(storage_error)?
                .try_collect()
                .await
                .map_err(storage_error)?
        };
        documents
            .into_iter()
            .map(|document| {
                let key = document
                    .get("_id")
                    .cloned()
                    .ok_or_else(|| Error::Storage(MongoError::InvalidRecord("record has no ID")))?;
                let id = bson::from_bson(key)
                    .map_err(|error| Error::Storage(MongoError::from(error)))?;
                Ok((id, revision::observe(&document)))
            })
            .collect()
    }
}

fn known_outcome<Id: Eq + Hash>(
    spec: &WriteSpec<Id>,
    index: usize,
    report: &BulkReport,
    revisions: &Result<HashMap<Id, ObservedRevision>, Error<MongoError>>,
) -> Option<Result<(), Error<MongoError>>> {
    if let Some(error) = report.failures.get(&index) {
        return Some(Err(write_error(
            ErrorKind::Write(WriteFailure::WriteError(error.clone())).into(),
        )));
    }
    if !report.confirmed() {
        return None;
    }
    let affected = match spec.kind {
        WriteKind::Insert => {
            return report
                .result
                .insert_results
                .contains_key(&index)
                .then_some(Ok(()));
        }
        WriteKind::Update => report.result.update_results.get(&index)?.matched_count,
        WriteKind::Delete => report.result.delete_results.get(&index)?.deleted_count,
    };
    if affected > 0 {
        return Some(Ok(()));
    }
    let error = if matches!(spec.kind, WriteKind::Update) && revision::needs_lookup(&spec.target) {
        match revisions {
            Ok(revisions) => revision::classify(
                &spec.target,
                revisions
                    .get(&spec.target.id)
                    .copied()
                    .unwrap_or(ObservedRevision::Missing),
            ),
            Err(error) => error.clone(),
        }
    } else {
        revision::missing_target(&spec.target)
    };
    Some(Err(error))
}
