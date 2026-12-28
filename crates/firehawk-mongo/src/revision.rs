use std::num::NonZeroU64;

use firehawk::{Error, Revision, WriteTarget};
use mongodb::bson::Document;

use crate::MongoError;

#[derive(Clone, Copy)]
pub enum ObservedRevision {
    Missing,
    Valid(Revision),
    Invalid,
}

pub fn observe(document: &Document) -> ObservedRevision {
    let revision = document
        .get_document("_meta")
        .ok()
        .and_then(|metadata| metadata.get_i64("revision").ok())
        .and_then(|value| u64::try_from(value).ok())
        .and_then(NonZeroU64::new)
        .map(Revision::new);
    revision.map_or(ObservedRevision::Invalid, ObservedRevision::Valid)
}

pub fn needs_lookup<Id>(target: &WriteTarget<Id>) -> bool {
    target
        .expected_revision
        .is_none_or(|expected| expected.get() == i64::MAX.unsigned_abs())
}

pub fn classify<Id>(target: &WriteTarget<Id>, observed: ObservedRevision) -> Error<MongoError> {
    if let Some(expected) = target.expected_revision
        && !matches!(observed, ObservedRevision::Valid(actual) if actual == expected)
    {
        return Error::Conflict { expected };
    }
    match observed {
        ObservedRevision::Valid(revision) if revision.get() == i64::MAX.unsigned_abs() => {
            Error::RevisionExhausted
        }
        ObservedRevision::Invalid => {
            Error::Storage(MongoError::InvalidRecord("invalid revision metadata"))
        }
        _ => missing_target(target),
    }
}

pub fn missing_target<Id>(target: &WriteTarget<Id>) -> Error<MongoError> {
    target
        .expected_revision
        .map_or(Error::NotFound, |expected| Error::Conflict { expected })
}
