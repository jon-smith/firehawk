use std::{error::Error as StdError, fmt};

use crate::Revision;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidationError(pub String);

impl fmt::Display for ValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl StdError for ValidationError {}

#[derive(Debug)]
pub enum Error<E> {
    Validation(ValidationError),
    InvalidBatch {
        index: usize,
        error: ValidationError,
    },
    NotFound,
    AlreadyExists,
    Conflict {
        expected: Revision,
        actual: Revision,
    },
    Unsupported(&'static str),
    Storage(E),
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(error) => write!(formatter, "invalid input: {error}"),
            Self::InvalidBatch { index, error } => {
                write!(formatter, "invalid batch input at index {index}: {error}")
            }
            Self::NotFound => formatter.write_str("record not found"),
            Self::AlreadyExists => formatter.write_str("record already exists"),
            Self::Conflict { expected, actual } => write!(
                formatter,
                "revision conflict: expected {}, found {}",
                expected.get(),
                actual.get()
            ),
            Self::Unsupported(capability) => {
                write!(formatter, "unsupported capability: {capability}")
            }
            Self::Storage(error) => write!(formatter, "storage error: {error}"),
        }
    }
}

impl<E: StdError + 'static> StdError for Error<E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Validation(error) | Self::InvalidBatch { error, .. } => Some(error),
            Self::Storage(error) => Some(error),
            _ => None,
        }
    }
}
