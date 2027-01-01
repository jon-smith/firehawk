use firehawk::{Error, Incarnation, Metadata, Record, Revision};
use mongodb::bson::{self, DateTime, Document};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::MongoError;

#[derive(Serialize, Deserialize)]
struct StoredRecord<Id, Data> {
    #[serde(rename = "_id")]
    id: Id,
    data: Data,
    #[serde(rename = "_meta")]
    metadata: StoredMetadata,
}

#[derive(Serialize, Deserialize)]
struct StoredMetadata {
    incarnation: Incarnation,
    created_at: DateTime,
    updated_at: DateTime,
    revision: Revision,
}

impl From<StoredMetadata> for Metadata {
    fn from(stored: StoredMetadata) -> Self {
        Self {
            incarnation: stored.incarnation,
            created_at: stored.created_at.to_system_time(),
            updated_at: stored.updated_at.to_system_time(),
            revision: stored.revision,
        }
    }
}

pub fn decode_metadata(document: &Document) -> Result<Metadata, Error<MongoError>> {
    let metadata = document
        .get_document("_meta")
        .map_err(|_| Error::Storage(MongoError::InvalidRecord("missing metadata")))?;
    bson::from_document::<StoredMetadata>(metadata.clone())
        .map(Metadata::from)
        .map_err(|error| Error::Storage(MongoError::from(error)))
}

pub fn decode<Id: DeserializeOwned, Data: DeserializeOwned>(
    document: Document,
) -> Result<Record<Id, Data>, Error<MongoError>> {
    let stored: StoredRecord<Id, Data> =
        bson::from_document(document).map_err(|error| Error::Storage(MongoError::from(error)))?;
    Ok(Record {
        id: stored.id,
        data: stored.data,
        metadata: stored.metadata.into(),
    })
}

pub fn encode<Id: Serialize, Data: Serialize>(
    record: &Record<Id, Data>,
) -> Result<Document, Error<MongoError>> {
    bson::to_document(&StoredRecord {
        id: &record.id,
        data: &record.data,
        metadata: StoredMetadata {
            incarnation: record.metadata.incarnation,
            created_at: DateTime::from_system_time(record.metadata.created_at),
            updated_at: DateTime::from_system_time(record.metadata.updated_at),
            revision: record.metadata.revision,
        },
    })
    .map_err(|error| Error::Storage(MongoError::from(error)))
}
