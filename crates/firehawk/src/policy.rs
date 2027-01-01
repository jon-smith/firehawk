use std::{error::Error as StdError, fmt, future::Future, sync::Arc};

use crate::{Error, Mutation, Service, ServiceQuery, ServiceRecord, ValidationError, WriteTarget};

#[derive(Clone, Debug)]
pub enum PolicyError {
    Forbidden,
    Validation(ValidationError),
    Failed(Arc<dyn StdError + Send + Sync>),
}

impl fmt::Display for PolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Forbidden => formatter.write_str("access denied"),
            Self::Validation(error) => error.fmt(formatter),
            Self::Failed(error) => error.fmt(formatter),
        }
    }
}

impl StdError for PolicyError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Forbidden => None,
            Self::Validation(error) => Some(error),
            Self::Failed(error) => Some(error.as_ref()),
        }
    }
}

impl<E> From<PolicyError> for Error<E> {
    fn from(error: PolicyError) -> Self {
        match error {
            PolicyError::Forbidden => Self::Forbidden,
            PolicyError::Validation(error) => Self::Validation(error),
            PolicyError::Failed(error) => Self::Policy(error),
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum StateRequirement {
    InputOnly,
    Existing,
}

pub enum Existing<'a, S: Service> {
    NotRequested,
    Record(&'a ServiceRecord<S>),
}

pub struct WriteCheck<'a, S: Service, I> {
    pub target: &'a WriteTarget<S::Id>,
    pub input: &'a I,
    pub existing: Existing<'a, S>,
}

pub type UpdateCheck<'a, S> = WriteCheck<'a, S, <S as Service>::Update>;
pub type PatchCheck<'a, S> = WriteCheck<'a, S, <S as Service>::Patch>;
pub type RemoveCheck<'a, S> = WriteCheck<'a, S, ()>;

/// Operation-specific async checks. Single calls pass one item; bulk calls pass the entire operation.
///
/// Context is supplied by the application, including for background jobs. Unimplemented operations deny access.
/// Hooks run before writes and should avoid irreversible effects: persistence may still fail.
pub trait Policy<S: Service>: Send + Sync {
    type Context: Sync;

    const UPDATE_STATE: StateRequirement = StateRequirement::InputOnly;
    const PATCH_STATE: StateRequirement = StateRequirement::InputOnly;
    const REMOVE_STATE: StateRequirement = StateRequirement::InputOnly;

    /// Authorises ID reads, including existing-state reads requested by write hooks.
    fn before_get(
        &self,
        _context: &Self::Context,
        _ids: &[&S::Id],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }

    /// Scope queries here so pagination operates on the authorised dataset.
    fn before_find(
        &self,
        _context: &Self::Context,
        _query: ServiceQuery<S>,
    ) -> impl Future<Output = Result<ServiceQuery<S>, PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }

    /// Additional record-level read checks. Failure returns no records or pagination cursor.
    fn after_read(
        &self,
        _context: &Self::Context,
        _records: &[&ServiceRecord<S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Ok(()) }
    }

    fn before_create(
        &self,
        _context: &Self::Context,
        _inputs: &[&S::Create],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }

    fn before_update(
        &self,
        _context: &Self::Context,
        _inputs: &[UpdateCheck<'_, S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }

    fn before_patch(
        &self,
        _context: &Self::Context,
        _inputs: &[PatchCheck<'_, S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }

    fn before_remove(
        &self,
        _context: &Self::Context,
        _inputs: &[RemoveCheck<'_, S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }

    fn before_atomic(
        &self,
        _context: &Self::Context,
        _mutations: &[Mutation<S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }
}

/// Authorizes both insertion and replacement for an upsert request.
pub trait UpsertPolicy<S: crate::UpsertService>: Policy<S> {
    fn before_upsert(
        &self,
        context: &Self::Context,
        id: &S::Id,
        condition: crate::UpsertCondition,
        input: &S::Upsert,
    ) -> impl Future<Output = Result<(), PolicyError>> + Send;
}
