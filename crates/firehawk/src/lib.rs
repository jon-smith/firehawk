//! A schema-first, real-time application framework.

mod atomic;
mod batch;
mod engine;
mod error;
mod method;
mod model;
mod policy;
mod schema;
mod service;
#[cfg(feature = "subscriptions")]
pub mod subscription;

extern crate self as firehawk;

pub use atomic::{AtomicError, AtomicResult, Mutation};
pub use batch::{BatchError, BatchOutcome, BatchResult};
pub use engine::{ServiceEngine, ServiceRequest};
pub use error::{Error, ValidationError};
pub use firehawk_derive::Schema;
pub use method::{MethodMetadata, MethodOutcome, MethodPolicy, ModifyOutcome, UpdateMethod};
pub use model::{
    Incarnation, Metadata, NonEmptyString, Patch, Record, Revision, WriteReceipt, WriteTarget,
};
pub use policy::{
    Existing, PatchCheck, Policy, PolicyError, RemoveCheck, StateRequirement, UpdateCheck,
    WriteCheck,
};
pub use schema::{FieldMetadata, Schema, SchemaMetadata, SchemaService};
pub use service::{
    AtomicStorage, CreateManyStorage, CreateStorage, Page, PatchManyStorage, PatchStorage, Query,
    RemoveManyStorage, RemoveStorage, Service, ServicePage, ServiceQuery, ServiceReceipt,
    ServiceRecord, Storage, UpdateManyStorage, UpdateStorage,
};

#[doc(hidden)]
#[cfg(feature = "serde")]
pub mod __private {
    pub use serde;
    pub fn deserialize_required<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
        deserializer: D,
    ) -> Result<T, D::Error> {
        T::deserialize(deserializer)
    }

    pub fn deserialize_present<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
        deserializer: D,
    ) -> Result<Option<T>, D::Error> {
        T::deserialize(deserializer).map(Some)
    }
}
