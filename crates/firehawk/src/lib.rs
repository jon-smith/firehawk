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
    UpsertPolicy, WriteCheck,
};
pub use schema::{
    FieldMetadata, Schema, SchemaMetadata, SchemaService, SubscriptionChannel, SubscriptionSchema,
    SubscriptionScope,
};
pub use service::{
    AtomicStorage, CreateManyStorage, CreateStorage, Page, PatchManyStorage, PatchStorage, Query,
    RemoveManyStorage, RemoveStorage, RevisionHistory, Service, ServicePage, ServiceQuery,
    ServiceReceipt, ServiceRecord, Storage, UpdateManyStorage, UpdateStorage, UpsertCondition,
    UpsertService, UpsertStorage,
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

    pub fn deserialize_empty_projection<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<(), D::Error> {
        use serde::de::{Error, IgnoredAny, MapAccess, Visitor};
        use std::fmt;

        struct EmptyProjection;

        impl<'de> Visitor<'de> for EmptyProjection {
            type Value = ();

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an empty projection object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                if map.next_key::<IgnoredAny>()?.is_some() {
                    return Err(A::Error::custom("this schema has no projectable fields"));
                }
                Ok(())
            }
        }

        deserializer.deserialize_map(EmptyProjection)
    }

    pub fn deserialize_present<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
        deserializer: D,
    ) -> Result<Option<T>, D::Error> {
        T::deserialize(deserializer).map(Some)
    }
}
