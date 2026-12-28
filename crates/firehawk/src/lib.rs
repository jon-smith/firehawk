//! A schema-first, real-time application framework.

mod batch;
mod engine;
mod error;
mod model;
mod service;

pub use batch::{BatchError, BatchOutcome, BatchResult};
pub use engine::ServiceEngine;
pub use error::{Error, ValidationError};
pub use model::{Metadata, NonEmptyString, Patch, Record, Revision};
pub use service::{
    CreateStorage, Page, PatchStorage, Query, RemoveStorage, Service, ServicePage, ServiceRecord,
    Storage, UpdateStorage,
};
