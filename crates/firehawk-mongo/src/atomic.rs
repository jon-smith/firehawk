use std::hash::Hash;

use firehawk::{
    AtomicError, AtomicResult, AtomicStorage, BatchOutcome, Error, Mutation, ServiceReceipt,
};
use mongodb::{
    error::{
        ErrorKind, TRANSIENT_TRANSACTION_ERROR, UNKNOWN_TRANSACTION_COMMIT_RESULT, WriteFailure,
    },
    options::{Acknowledgment, ReadConcern, WriteConcern},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    MongoError, MongoStorage, MongoWriteSchema, plan, response::BulkReport, write::write_error,
};

impl<S> AtomicStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn atomic(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> AtomicResult<ServiceReceipt<S>, MongoError> {
        if mutations.is_empty() {
            return Ok(Vec::new());
        }
        let prepared = plan::prepare_batch::<S>(&self.collection.namespace(), mutations).map_err(
            |(index, error)| AtomicError::Aborted {
                index: Some(index),
                error,
            },
        )?;
        let (specs, models): (Vec<_>, Vec<_>) = prepared.into_iter().unzip();
        let client = self.collection.client();
        let mut session = self.begin_atomic().await.map_err(aborted)?;
        let result = client
            .bulk_write(models)
            .ordered(true)
            .verbose_results()
            .session(&mut session)
            .await;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                // No commit was requested; a failed abort cannot commit these writes.
                let _ = session.abort_transaction().await;
                return Err(operation_error(error, 0));
            }
        };
        let report = BulkReport::from_result(Ok(result));
        let outcomes = self
            .resolve_writes(&specs, &report, Some(&mut session))
            .await;
        let mut receipts = Vec::with_capacity(outcomes.len());
        for (index, outcome) in outcomes.into_iter().enumerate() {
            match outcome {
                BatchOutcome::Succeeded(receipt) => receipts.push(receipt),
                BatchOutcome::Failed(error) => {
                    let _ = session.abort_transaction().await;
                    return Err(AtomicError::Aborted {
                        index: Some(index),
                        error,
                    });
                }
                _ => {
                    let _ = session.abort_transaction().await;
                    return Err(AtomicError::Aborted {
                        index: Some(index),
                        error: report.root_error(),
                    });
                }
            }
        }
        match session.commit_transaction().await {
            Ok(()) => Ok(receipts),
            Err(error) => Err(commit_error(error, receipts)),
        }
    }
}

impl<S> MongoStorage<S> {
    pub(crate) async fn begin_atomic(&self) -> mongodb::error::Result<mongodb::ClientSession> {
        let client = self.collection.client();
        let mut session = client.start_session().await?;
        session
            .start_transaction()
            .read_concern(ReadConcern::snapshot())
            .write_concern(
                self.collection
                    .write_concern()
                    .cloned()
                    .unwrap_or_else(|| WriteConcern::builder().w(Acknowledgment::Majority).build()),
            )
            .await?;
        Ok(session)
    }
}

pub fn commit_error<T>(
    error: mongodb::error::Error,
    candidates: Vec<T>,
) -> AtomicError<T, MongoError> {
    let definitely_aborted = !error.contains_label(UNKNOWN_TRANSACTION_COMMIT_RESULT)
        && (error.contains_label(TRANSIENT_TRANSACTION_ERROR)
            || matches!(error.kind.as_ref(), ErrorKind::Command(command) if command.code == 251));
    if definitely_aborted {
        aborted(error)
    } else {
        AtomicError::CommitUnknown {
            error: Error::Storage(error.into()),
            candidates,
        }
    }
}

pub fn aborted<T>(error: mongodb::error::Error) -> AtomicError<T, MongoError> {
    let error = match error.kind.as_ref() {
        ErrorKind::Command(command) if command.code == 20 => {
            Error::Unsupported("atomic batches require a MongoDB replica set or sharded cluster")
        }
        _ => write_error(error),
    };
    AtomicError::Aborted { index: None, error }
}

pub fn operation_error<T>(
    error: mongodb::error::Error,
    offset: usize,
) -> AtomicError<T, MongoError> {
    if let ErrorKind::BulkWrite(details) = error.kind.as_ref()
        && let Some((&index, failure)) = details.write_errors.iter().min_by_key(|(index, _)| *index)
    {
        return AtomicError::Aborted {
            index: offset.checked_add(index),
            error: write_error(ErrorKind::Write(WriteFailure::WriteError(failure.clone())).into()),
        };
    }
    aborted(error)
}

#[cfg(test)]
mod tests {
    use super::{AtomicError, Error, ErrorKind, MongoError, aborted, commit_error};
    use firehawk::WriteReceipt;
    use mongodb::bson::{self, doc};

    #[test]
    fn unsupported_transactions_are_reported_without_a_fallback()
    -> Result<(), Box<dyn std::error::Error>> {
        let command = bson::from_document(doc! {
            "code": 20, "codeName": "IllegalOperation", "errmsg": "transactions require a replica set",
        })?;
        let error: AtomicError<(), MongoError> = aborted(ErrorKind::Command(command).into());
        assert!(matches!(
            error,
            AtomicError::Aborted {
                error: Error::Unsupported(_),
                ..
            }
        ));
        Ok(())
    }

    #[test]
    fn ambiguous_commit_errors_cannot_claim_rollback() -> Result<(), Box<dyn std::error::Error>> {
        let error = mongodb::error::Error::custom("malformed commit response");
        let result = commit_error(error, vec![WriteReceipt { id: 7 }]);
        assert!(
            matches!(result, AtomicError::CommitUnknown { candidates, .. } if candidates == vec![WriteReceipt { id: 7 }])
        );
        let command = bson::from_document(
            doc! { "code": 91, "codeName": "ShutdownInProgress", "errmsg": "shutdown" },
        )?;
        let result = commit_error(
            ErrorKind::Command(command).into(),
            vec![WriteReceipt { id: 7 }],
        );
        assert!(matches!(result, AtomicError::CommitUnknown { .. }));
        let command = bson::from_document(
            doc! { "code": 251, "codeName": "NoSuchTransaction", "errmsg": "transaction aborted" },
        )?;
        let result = commit_error(
            ErrorKind::Command(command).into(),
            vec![WriteReceipt { id: 7 }],
        );
        assert!(matches!(result, AtomicError::Aborted { .. }));
        Ok(())
    }
}
