use std::hash::Hash;

use firehawk::{
    CreateStorage, Error, Metadata, PatchStorage, Record, RemoveStorage, Revision, ServiceRecord,
    UpdateStorage, WriteTarget,
};
use mongodb::{
    bson::{self, Bson, DateTime, Document, doc},
    error::{ErrorKind, WriteFailure},
    options::ReturnDocument,
};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::{
    MongoError, MongoSchema, MongoStorage, codec,
    revision::{self, ObservedRevision, missing_target},
    storage::{id_filter, storage_error},
};

/// Mutable fields are top-level data fields; mapping cannot write IDs or framework metadata.
pub trait MongoWriteSchema: MongoSchema {
    const MUTABLE_FIELDS: &'static [&'static str];

    fn create_data(input: Self::Create) -> Self::Data;
    fn update_fields(input: Self::Update) -> Result<Document, MongoError>;
    fn patch_fields(input: Self::Patch) -> Result<Document, MongoError>;

    /// Defaults to `UUIDv7` strings decoded into the domain ID. Override for another ID format.
    fn generate_id() -> Result<Self::Id, MongoError>
    where
        Self::Id: DeserializeOwned,
    {
        bson::from_bson(Bson::String(Uuid::now_v7().to_string())).map_err(MongoError::from)
    }
}

impl<S> CreateStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn create(&self, input: S::Create) -> Result<ServiceRecord<S>, Error<MongoError>> {
        let (record, document) = prepare_create::<S>(input)?;
        self.collection
            .insert_one(document)
            .await
            .map_err(write_error)?;
        Ok(record)
    }
}

impl<S> UpdateStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn update(
        &self,
        target: WriteTarget<S::Id>,
        input: S::Update,
    ) -> Result<ServiceRecord<S>, Error<MongoError>> {
        let fields = replacement_fields::<S>(input)?;
        self.mutate(target, fields).await
    }
}

impl<S> PatchStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn patch(
        &self,
        target: WriteTarget<S::Id>,
        input: S::Patch,
    ) -> Result<ServiceRecord<S>, Error<MongoError>> {
        let fields = S::patch_fields(input).map_err(Error::Storage)?;
        self.mutate(target, fields).await
    }
}

impl<S> RemoveStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn remove(
        &self,
        target: WriteTarget<S::Id>,
    ) -> Result<ServiceRecord<S>, Error<MongoError>> {
        let filter = target_filter(&target)?;
        let document = self
            .collection
            .find_one_and_delete(filter)
            .await
            .map_err(write_error)?;
        document.map_or_else(|| Err(missing_target(&target)), codec::decode)
    }
}

impl<S> MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn mutate(
        &self,
        target: WriteTarget<S::Id>,
        fields: Document,
    ) -> Result<ServiceRecord<S>, Error<MongoError>> {
        let update = mutation(fields, S::MUTABLE_FIELDS)?;
        let filter = mutation_filter(&target)?;
        let document = self
            .collection
            .find_one_and_update(filter, update)
            .return_document(ReturnDocument::After)
            .await
            .map_err(write_error)?;
        if let Some(document) = document {
            return codec::decode(document);
        }
        if !revision::needs_lookup(&target) {
            return Err(missing_target(&target));
        }
        self.classify_failed_mutation(&target).await
    }

    async fn classify_failed_mutation(
        &self,
        target: &WriteTarget<S::Id>,
    ) -> Result<ServiceRecord<S>, Error<MongoError>> {
        let document = self
            .collection
            .find_one(id_filter(&target.id)?)
            .projection(doc! { "_meta.revision": 1, "_meta.incarnation": 1 })
            .await
            .map_err(storage_error)?;
        let observed = document
            .as_ref()
            .map_or(ObservedRevision::Missing, revision::observe);
        Err(revision::classify(target, observed))
    }
}

pub fn prepare_create<S>(
    input: S::Create,
) -> Result<(ServiceRecord<S>, Document), Error<MongoError>>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned,
    S::Data: Serialize,
{
    let now = DateTime::now().to_system_time();
    let record = Record {
        id: S::generate_id().map_err(Error::Storage)?,
        data: S::create_data(input),
        metadata: Metadata {
            incarnation: firehawk::Incarnation::generate(),
            created_at: now,
            updated_at: now,
            revision: Revision::INITIAL,
        },
    };
    let document = codec::encode(&record)?;
    Ok((record, document))
}

pub fn mutation(fields: Document, mutable_fields: &[&str]) -> Result<Document, Error<MongoError>> {
    let mut set = Document::new();
    for (field, value) in fields {
        if field.is_empty()
            || field.starts_with('$')
            || field.contains('.')
            || !mutable_fields.contains(&field.as_str())
        {
            return Err(invalid_schema(
                "mutation contains a field not declared mutable",
            ));
        }
        set.insert(format!("data.{field}"), value);
    }
    Ok(doc! {
        "$set": set,
        "$inc": { "_meta.revision": 1_i64 },
        "$max": { "_meta.updated_at": DateTime::now() },
    })
}

pub fn target_filter<Id: Serialize>(
    target: &WriteTarget<Id>,
) -> Result<Document, Error<MongoError>> {
    let mut filter = id_filter(&target.id)?;
    if let Some(incarnation) = target.expected_incarnation() {
        filter.insert(
            "_meta.incarnation",
            crate::storage::encode_id(&incarnation)?,
        );
    }
    if let Some(expected) = target.expected_revision() {
        if let Ok(expected_value) = i64::try_from(expected.get()) {
            filter.insert("_meta.revision", expected_value);
        } else {
            filter.insert("$expr", doc! { "$literal": false });
        }
    }
    Ok(filter)
}

pub fn mutation_filter<Id: Serialize>(
    target: &WriteTarget<Id>,
) -> Result<Document, Error<MongoError>> {
    let filter = target_filter(target)?;
    // The upper bound prevents MongoDB's signed revision counter from overflowing.
    Ok(
        doc! { "$and": [filter, { "_meta.revision": { "$type": "long", "$gte": 1_i64, "$lt": i64::MAX } }] },
    )
}

pub fn replacement_fields<S: MongoWriteSchema>(
    input: S::Update,
) -> Result<Document, Error<MongoError>> {
    let fields = S::update_fields(input).map_err(Error::Storage)?;
    if fields.len() != S::MUTABLE_FIELDS.len() {
        return Err(invalid_schema(
            "replacement must contain every mutable field",
        ));
    }
    Ok(fields)
}

const fn invalid_schema(message: &'static str) -> Error<MongoError> {
    Error::Storage(MongoError::InvalidSchema(message))
}

pub fn write_error(error: mongodb::error::Error) -> Error<MongoError> {
    let duplicate = match error.kind.as_ref() {
        ErrorKind::Write(WriteFailure::WriteError(error)) => error.code == 11000,
        ErrorKind::Command(error) => error.code == 11000,
        _ => false,
    };
    if duplicate {
        Error::AlreadyExists
    } else {
        storage_error(error)
    }
}

#[cfg(test)]
mod tests {
    use super::{Document, mutation};

    #[test]
    fn mutation_mapping_rejects_immutable_and_operator_paths() {
        for field in [
            "cafe_id",
            "_id",
            "_meta.revision",
            "name.first",
            "$name",
            "",
        ] {
            let mut fields = Document::new();
            fields.insert(field, "Mochi");
            assert!(mutation(fields, &["name", "note"]).is_err());
        }
    }
}
