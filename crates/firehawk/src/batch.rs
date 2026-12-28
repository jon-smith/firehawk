use std::{error::Error as StdError, fmt};

use crate::{Error, ValidationError};

/// Complete responses contain one result per input, in input order.
pub type BatchResult<T, E> = Result<Vec<Result<T, Error<E>>>, BatchError<T, E>>;

#[derive(Debug)]
pub enum BatchOutcome<T, E> {
    Succeeded(T),
    Failed(Error<E>),
    /// The outcome is unknown; retrying a mutation may repeat it.
    Unknown {
        /// Recovery information, not a confirmed result. Writes retain their generated/requested ID.
        candidate: Option<T>,
    },
    NotAttempted,
}

pub enum BatchError<T, E> {
    /// The engine rejected input before attempting any writes.
    Validation {
        index: usize,
        error: ValidationError,
    },
    /// Preflight failed; no writes were attempted.
    Rejected {
        index: Option<usize>,
        error: Error<E>,
    },
    Interrupted {
        error: Error<E>,
        /// One outcome per input, in input order, including unknown and unattempted items.
        outcomes: Vec<BatchOutcome<T, E>>,
    },
}

impl<T, E: fmt::Debug> fmt::Debug for BatchError<T, E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation { index, error } => formatter
                .debug_struct("Validation")
                .field("index", index)
                .field("error", error)
                .finish(),
            Self::Rejected { index, error } => formatter
                .debug_struct("Rejected")
                .field("index", index)
                .field("error", error)
                .finish(),
            Self::Interrupted { error, outcomes } => formatter
                .debug_struct("Interrupted")
                .field("error", error)
                .field("outcome_count", &outcomes.len())
                .finish(),
        }
    }
}

impl<T, E: fmt::Display> fmt::Display for BatchError<T, E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation { index, error } => {
                write!(formatter, "invalid batch input at index {index}: {error}")
            }
            Self::Rejected {
                index: Some(index),
                error,
            } => {
                write!(formatter, "batch rejected at index {index}: {error}")
            }
            Self::Rejected { index: None, error } => write!(formatter, "batch rejected: {error}"),
            Self::Interrupted { error, .. } => write!(formatter, "batch interrupted: {error}"),
        }
    }
}

impl<T, E: StdError + 'static> StdError for BatchError<T, E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Validation { error, .. } => Some(error),
            Self::Rejected { error, .. } | Self::Interrupted { error, .. } => Some(error),
        }
    }
}
