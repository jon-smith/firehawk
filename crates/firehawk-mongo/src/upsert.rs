use std::hash::Hash;

use firehawk::{
    Error, Incarnation, Metadata, Record, Revision, RevisionHistory, ServiceRecord,
    UpsertCondition, UpsertService, UpsertStorage,
};
use mongodb::{
    Collection,
    bson::{DateTime, Document, doc},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    MongoError, MongoSchema, MongoStorage, codec,
    storage::{id_filter, storage_error},
    write::write_error,
};

/// Maps full-document upsert input to storage data.
/// Retained revisions share MongoDB’s document size limit with the current record.
pub trait MongoUpsertSchema: MongoSchema + UpsertService {
    fn upsert_data(input: Self::Upsert) -> Self::Data;
}

impl<S> UpsertStorage<S> for MongoStorage<S>
where
    S: MongoUpsertSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn upsert(
        &self,
        id: S::Id,
        condition: UpsertCondition,
        input: S::Upsert,
    ) -> Result<ServiceRecord<S>, Error<MongoError>> {
        upsert(
            &self.collection,
            id,
            condition,
            S::upsert_data(input),
            S::REVISION_HISTORY,
        )
        .await
    }
}

async fn upsert<Id, Data>(
    collection: &Collection<Document>,
    id: Id,
    condition: UpsertCondition,
    data: Data,
    history: RevisionHistory,
) -> Result<Record<Id, Data>, Error<MongoError>>
where
    Id: Serialize + Clone,
    Data: Serialize + Clone,
{
    let filter = id_filter(&id)?;
    let projection = match history {
        RevisionHistory::Disabled => doc! { "_meta": 1 },
        RevisionHistory::Retained => doc! { "_meta": 1, "data": 1 },
    };
    loop {
        let current = collection
            .find_one(filter.clone())
            .projection(projection.clone())
            .await
            .map_err(storage_error)?;
        let observed = current.as_ref().map(codec::decode_metadata).transpose()?;
        let now = DateTime::now().to_system_time();
        let metadata = match (&observed, condition) {
            (Some(_), UpsertCondition::OnlyIfAbsent) => return Err(Error::AlreadyExists),
            (record, UpsertCondition::AtRevision(expected))
                if record.as_ref().map(|metadata| metadata.revision) != Some(expected) =>
            {
                return Err(Error::Conflict { expected });
            }
            (None, _) => Metadata {
                incarnation: Incarnation::generate(),
                created_at: now,
                updated_at: now,
                revision: Revision::INITIAL,
            },
            (Some(metadata), _) => Metadata {
                updated_at: now.max(metadata.updated_at),
                revision: metadata
                    .revision
                    .checked_next()
                    .ok_or(Error::RevisionExhausted)?,
                ..*metadata
            },
        };
        let record = Record {
            id: id.clone(),
            data: data.clone(),
            metadata,
        };
        let mut replacement = codec::encode(&record)?;
        if let Some(previous) = current {
            let mut guarded = filter.clone();
            let previous_metadata = previous
                .get_document("_meta")
                .map_err(|_| Error::Storage(MongoError::InvalidRecord("missing metadata")))?;
            for key in ["incarnation", "revision"] {
                let value =
                    previous_metadata
                        .get(key)
                        .ok_or(Error::Storage(MongoError::InvalidRecord(
                            "incomplete metadata",
                        )))?;
                guarded.insert(format!("_meta.{key}"), value.clone());
            }
            replacement.remove("_id");
            let mut update = doc! { "$set": replacement };
            if history == RevisionHistory::Retained {
                update.insert("$push", doc! { "_history": previous });
            }
            let result = collection
                .update_one(guarded, update)
                .await
                .map_err(write_error)?;
            if result.matched_count == 1 {
                return Ok(record);
            }
            if let UpsertCondition::AtRevision(expected) = condition {
                return Err(Error::Conflict { expected });
            }
        } else {
            match collection
                .insert_one(replacement)
                .await
                .map_err(write_error)
            {
                Ok(_) => return Ok(record),
                Err(Error::AlreadyExists) if condition == UpsertCondition::Unconditional => {
                    if collection
                        .find_one(filter.clone())
                        .await
                        .map_err(storage_error)?
                        .is_none()
                    {
                        return Err(Error::AlreadyExists);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}
