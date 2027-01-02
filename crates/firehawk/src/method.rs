use std::{any::type_name, future::Future};

use crate::{Policy, PolicyError, Service, ServiceRecord, ValidationError, WriteTarget};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ModifyOutcome<R, Rejection> {
    Updated(R),
    Rejected { record: R, reason: Rejection },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MethodMetadata {
    pub name: &'static str,
    pub input_type: &'static str,
    pub output_type: &'static str,
}

/// A server-side method that transforms an authorised record into a typed update.
/// Rejection does not write or advance the revision.
pub trait UpdateMethod<S: Service>: Send + Sync {
    const NAME: &'static str;
    type Input: Send + Sync;
    type Rejection: Send;

    #[must_use]
    fn metadata() -> MethodMetadata
    where
        Self: Sized,
    {
        MethodMetadata {
            name: Self::NAME,
            input_type: type_name::<Self::Input>(),
            output_type: type_name::<MethodOutcome<S, Self>>(),
        }
    }

    fn validate(_input: &Self::Input) -> Result<(), ValidationError> {
        Ok(())
    }

    fn target(input: &Self::Input) -> WriteTarget<S::Id>;

    fn transform(
        input: Self::Input,
        record: &ServiceRecord<S>,
    ) -> Result<S::Update, Self::Rejection>;
}

pub type MethodOutcome<S, M> = ModifyOutcome<ServiceRecord<S>, <M as UpdateMethod<S>>::Rejection>;

/// Opt in to each custom method independently of ordinary operation permissions.
pub trait MethodPolicy<S: Service, M: UpdateMethod<S>>: Policy<S> {
    fn before_method(
        &self,
        _context: &Self::Context,
        _input: &M::Input,
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }
}
