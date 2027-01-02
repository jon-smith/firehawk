use std::{error::Error as StdError, fmt, sync::Arc};

use crate::Revision;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidationError(pub String);

impl fmt::Display for ValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl StdError for ValidationError {}

#[derive(Clone, Debug)]
pub enum Error<E> {
    Validation(ValidationError),
    InvalidResponse(&'static str),
    Forbidden,
    Policy(Arc<dyn StdError + Send + Sync>),
    NotFound,
    AlreadyExists,
    /// The revision condition was not met, including when the record no longer exists.
    Conflict {
        expected: Revision,
    },
    RevisionExhausted,
    PublicationUnavailable,
    PublicationFailed,
    Unsupported(&'static str),
    Storage(E),
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(error) => write!(formatter, "invalid input: {error}"),
            Self::InvalidResponse(message) => {
                write!(formatter, "invalid storage response: {message}")
            }
            Self::Forbidden => formatter.write_str("access denied"),
            Self::Policy(error) => write!(formatter, "policy error: {error}"),
            Self::NotFound => formatter.write_str("record not found"),
            Self::AlreadyExists => formatter.write_str("record already exists"),
            Self::Conflict { expected } => write!(
                formatter,
                "expected revision {} was not matched",
                expected.get()
            ),
            Self::RevisionExhausted => formatter.write_str("record revision is exhausted"),
            Self::PublicationUnavailable => {
                formatter.write_str("subscription publication is unavailable")
            }
            Self::PublicationFailed => formatter.write_str("subscription publication task failed"),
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
            Self::Validation(error) => Some(error),
            Self::Storage(error) => Some(error),
            Self::Policy(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}
