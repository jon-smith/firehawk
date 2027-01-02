use std::{collections::HashMap, hash::Hash, marker::PhantomData};

use firehawk::{
    BatchError, BatchOutcome, BatchResult, Error, Page, Query, Service, ServicePage, ServiceRecord,
    Storage, ValidationError,
};
use futures_util::TryStreamExt;
use mongodb::{
    Collection, Database, IndexModel,
    bson::{self, Bson, Document, doc},
    options::Acknowledgment,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{MongoError, codec};

pub struct MongoQuery {
    pub filter: Document,
    /// Must provide deterministic ordering, using `_id` as a unique tie-breaker where needed.
    pub sort: Document,
}

/// Backend mapping for a service schema. Core service definitions remain database-independent.
pub trait MongoSchema: Service + Sized {
    const COLLECTION: &'static str;

    fn query(
        filter: Self::Filter,
        order: Self::Order,
        after: Option<Self::Cursor>,
    ) -> Result<MongoQuery, MongoError>;
    fn cursor(record: &ServiceRecord<Self>) -> Self::Cursor;

    #[must_use]
    fn indexes() -> Vec<IndexModel> {
        Vec::new()
    }
}

pub struct MongoStorage<S> {
    pub(crate) collection: Collection<Document>,
    schema: PhantomData<fn() -> S>,
}

impl<S: MongoSchema> MongoStorage<S> {
    /// Creates missing indexes. Conflicting definitions fail; existing indexes are never dropped.
    pub async fn new(database: &Database) -> Result<Self, MongoError> {
        let collection = database.collection(S::COLLECTION);
        if matches!(
            collection
                .write_concern()
                .and_then(|concern| concern.w.as_ref()),
            Some(Acknowledgment::Nodes(0))
        ) {
            return Err(MongoError::InvalidConfiguration(
                "storage requires acknowledged writes",
            ));
        }
        let mut indexes = S::indexes();
        indexes.push(
            IndexModel::builder()
                .keys(doc! { "_meta.updated_at": 1 })
                .build(),
        );
        collection.create_indexes(indexes).await?;
        Ok(Self {
            collection,
            schema: PhantomData,
        })
    }
}

impl<S> Storage<S> for MongoStorage<S>
where
    S: MongoSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: DeserializeOwned + Clone,
{
    type Error = MongoError;

    async fn get(&self, id: &S::Id) -> Result<Option<ServiceRecord<S>>, Error<MongoError>> {
        let filter = id_filter(id)?;
        self.collection
            .find_one(filter)
            .await
            .map_err(storage_error)?
            .map(codec::decode)
            .transpose()
    }

    async fn get_many(&self, ids: Vec<S::Id>) -> BatchResult<ServiceRecord<S>, MongoError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let keys = ids
            .iter()
            .map(encode_id)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| BatchError::Interrupted {
                error,
                outcomes: ids.iter().map(|_| BatchOutcome::NotAttempted).collect(),
            })?;
        let mut records = HashMap::new();
        let mut cursor = self
            .collection
            .find(ids_filter(keys))
            .await
            .map_err(|error| incomplete_reads::<S>(storage_error(error), &ids, &records))?;
        loop {
            let next = cursor
                .try_next()
                .await
                .map_err(|error| incomplete_reads::<S>(storage_error(error), &ids, &records))?;
            let Some(document) = next else { break };
            let record: ServiceRecord<S> = codec::decode(document)
                .map_err(|error| incomplete_reads::<S>(error, &ids, &records))?;
            records.insert(record.id.clone(), record);
        }
        Ok(ids
            .into_iter()
            .map(|id| records.get(&id).cloned().ok_or(Error::NotFound))
            .collect())
    }

    async fn find(
        &self,
        query: Query<S::Filter, S::Order, S::Cursor>,
    ) -> Result<ServicePage<S>, Error<MongoError>> {
        let limit = query.limit.get();
        let fetch_limit = limit
            .checked_add(1)
            .and_then(|value| i64::try_from(value).ok())
            .ok_or_else(|| Error::Validation(ValidationError("page limit is too large".into())))?;
        let query = S::query(query.filter, query.order, query.after).map_err(Error::Storage)?;
        if query.sort.is_empty() {
            return Err(Error::Validation(ValidationError(
                "pagination requires a sort order".into(),
            )));
        }
        let mut documents: Vec<Document> = self
            .collection
            .find(query.filter)
            .sort(query.sort)
            .limit(fetch_limit)
            .await
            .map_err(storage_error)?
            .try_collect()
            .await
            .map_err(storage_error)?;
        let has_more = documents.len() > limit;
        documents.truncate(limit);
        let items: Vec<ServiceRecord<S>> = documents
            .into_iter()
            .map(codec::decode)
            .collect::<Result<_, _>>()?;
        let next = if has_more {
            items.last().map(S::cursor)
        } else {
            None
        };
        Ok(Page { items, next })
    }
}

pub fn encode_id<Id: Serialize>(id: &Id) -> Result<bson::Bson, Error<MongoError>> {
    bson::to_bson(id).map_err(|error| Error::Storage(MongoError::from(error)))
}

pub fn id_filter<Id: Serialize>(id: &Id) -> Result<Document, Error<MongoError>> {
    Ok(doc! { "_id": { "$eq": encode_id(id)? } })
}

pub fn ids_filter(ids: Vec<Bson>) -> Document {
    if ids
        .iter()
        .any(|id| matches!(id, Bson::Document(_) | Bson::RegularExpression(_)))
    {
        let comparisons: Vec<_> = ids
            .into_iter()
            .map(|id| doc! { "_id": { "$eq": id } })
            .collect();
        doc! { "$or": comparisons }
    } else {
        doc! { "_id": { "$in": ids } }
    }
}

pub fn storage_error(error: mongodb::error::Error) -> Error<MongoError> {
    Error::Storage(error.into())
}

fn incomplete_reads<S>(
    error: Error<MongoError>,
    ids: &[S::Id],
    records: &HashMap<S::Id, ServiceRecord<S>>,
) -> BatchError<ServiceRecord<S>, MongoError>
where
    S: Service,
    S::Id: Clone + Eq + Hash,
    S::Data: Clone,
{
    BatchError::Interrupted {
        error,
        outcomes: ids
            .iter()
            .map(|id| {
                records.get(id).map_or_else(
                    || BatchOutcome::Unknown { candidate: None },
                    |record| BatchOutcome::Succeeded(record.clone()),
                )
            })
            .collect(),
    }
}
