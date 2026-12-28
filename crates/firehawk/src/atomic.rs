use std::{error::Error as StdError, fmt};

use crate::{Error, Service, ValidationError, WriteTarget};

pub enum Mutation<S: Service> {
    Create(S::Create),
    Update {
        target: WriteTarget<S::Id>,
        input: S::Update,
    },
    Patch {
        target: WriteTarget<S::Id>,
        input: S::Patch,
    },
    Remove(WriteTarget<S::Id>),
}

pub type AtomicResult<T, E> = Result<Vec<T>, AtomicError<T, E>>;

pub enum AtomicError<T, E> {
    Validation {
        index: usize,
        error: ValidationError,
    },
    /// No mutations committed. An index identifies an individual failing operation when known.
    Aborted {
        index: Option<usize>,
        error: Error<E>,
    },
    CommitUnknown {
        error: Error<E>,
        /// Receipts for recovery; the transaction's commit is not confirmed.
        candidates: Vec<T>,
    },
}

impl<T, E: fmt::Debug> fmt::Debug for AtomicError<T, E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation { index, error } => formatter
                .debug_struct("Validation")
                .field("index", index)
                .field("error", error)
                .finish(),
            Self::Aborted { index, error } => formatter
                .debug_struct("Aborted")
                .field("index", index)
                .field("error", error)
                .finish(),
            Self::CommitUnknown { error, candidates } => formatter
                .debug_struct("CommitUnknown")
                .field("error", error)
                .field("candidate_count", &candidates.len())
                .finish(),
        }
    }
}

impl<T, E: fmt::Display> fmt::Display for AtomicError<T, E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation { index, error } => {
                write!(formatter, "invalid atomic input at index {index}: {error}")
            }
            Self::Aborted {
                index: Some(index),
                error,
            } => write!(formatter, "atomic batch aborted at index {index}: {error}"),
            Self::Aborted { index: None, error } => {
                write!(formatter, "atomic batch aborted: {error}")
            }
            Self::CommitUnknown { error, .. } => {
                write!(formatter, "atomic commit outcome is unknown: {error}")
            }
        }
    }
}

impl<T, E: StdError + 'static> StdError for AtomicError<T, E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Validation { error, .. } => Some(error),
            Self::Aborted { error, .. } | Self::CommitUnknown { error, .. } => Some(error),
        }
    }
}
