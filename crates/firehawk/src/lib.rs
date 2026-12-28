//! A schema-first, real-time application framework.

mod atomic;
mod batch;
mod engine;
mod error;
mod model;
mod policy;
mod service;

pub use atomic::{AtomicError, AtomicResult, Mutation};
pub use batch::{BatchError, BatchOutcome, BatchResult};
pub use engine::{ServiceEngine, ServiceRequest};
pub use error::{Error, ValidationError};
pub use model::{
    Incarnation, Metadata, NonEmptyString, Patch, Record, Revision, WriteReceipt, WriteTarget,
};
pub use policy::{
    Existing, PatchCheck, Policy, PolicyError, RemoveCheck, StateRequirement, UpdateCheck,
    WriteCheck,
};
pub use service::{
    AtomicStorage, CreateManyStorage, CreateStorage, Page, PatchManyStorage, PatchStorage, Query,
    RemoveManyStorage, RemoveStorage, Service, ServicePage, ServiceQuery, ServiceReceipt,
    ServiceRecord, Storage, UpdateManyStorage, UpdateStorage,
};
