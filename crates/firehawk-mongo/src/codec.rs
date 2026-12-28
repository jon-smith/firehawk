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

pub fn decode<Id: DeserializeOwned, Data: DeserializeOwned>(
    document: Document,
) -> Result<Record<Id, Data>, Error<MongoError>> {
    let stored: StoredRecord<Id, Data> =
        bson::from_document(document).map_err(|error| Error::Storage(MongoError::from(error)))?;
    Ok(Record {
        id: stored.id,
        data: stored.data,
        metadata: Metadata {
            incarnation: stored.metadata.incarnation,
            created_at: stored.metadata.created_at.to_system_time(),
            updated_at: stored.metadata.updated_at.to_system_time(),
            revision: stored.metadata.revision,
        },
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
