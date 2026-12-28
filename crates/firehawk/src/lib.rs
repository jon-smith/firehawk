//! A schema-first, real-time application framework.

mod atomic;
mod batch;
mod engine;
mod error;
mod model;
mod service;

pub use atomic::{AtomicError, AtomicResult, Mutation};
pub use batch::{BatchError, BatchOutcome, BatchResult};
pub use engine::ServiceEngine;
pub use error::{Error, ValidationError};
pub use model::{Metadata, NonEmptyString, Patch, Record, Revision, WriteReceipt, WriteTarget};
pub use service::{
    AtomicStorage, CreateManyStorage, CreateStorage, Page, PatchManyStorage, PatchStorage, Query,
    RemoveManyStorage, RemoveStorage, Service, ServicePage, ServiceReceipt, ServiceRecord, Storage,
    UpdateManyStorage, UpdateStorage,
};
