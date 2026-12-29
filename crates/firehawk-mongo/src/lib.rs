//! MongoDB storage for Firehawk services.

mod atomic;
mod bulk;
#[cfg(feature = "subscriptions")]
mod capture;
mod codec;
mod error;
mod generated;
mod plan;
mod response;
mod revision;
mod storage;
mod upsert;
mod write;

pub use error::MongoError;
pub use storage::{MongoQuery, MongoSchema, MongoStorage};
pub use upsert::MongoUpsertSchema;
pub use write::MongoWriteSchema;
