use crate::{
    AtomicError, BatchError, BatchResult, Error, Existing, Policy, Service, ServiceRecord,
    StateRequirement, Storage, WriteTarget,
};

use super::{ServiceRequest, read_candidates};

impl<S: Service, A: Storage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    pub(super) async fn load_existing(
        &self,
        targets: &[&WriteTarget<S::Id>],
        requirement: StateRequirement,
    ) -> Result<Vec<ServiceRecord<S>>, PreflightError<A::Error>> {
        if requirement == StateRequirement::InputOnly || targets.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<_> = targets.iter().map(|target| &target.id).collect();
        self.policy
            .before_get(self.context, &ids)
            .await
            .map_err(PreflightError::policy)?;
        let result = self.fetch_existing(targets).await;
        let records = read_candidates(&result);
        self.policy
            .after_read(self.context, &records)
            .await
            .map_err(PreflightError::policy)?;
        validate_existing(targets, result.map_err(read_preflight_error)?)
    }

    async fn fetch_existing(
        &self,
        targets: &[&WriteTarget<S::Id>],
    ) -> BatchResult<ServiceRecord<S>, A::Error> {
        if let [target] = targets {
            let record = self
                .storage
                .get(&target.id)
                .await
                .map_err(|error| BatchError::Rejected { index: None, error })?;
            Ok(vec![record.ok_or(Error::NotFound)])
        } else {
            let ids = targets.iter().map(|target| target.id.clone()).collect();
            self.storage.get_many(ids).await
        }
    }
}

fn validate_existing<Id: Eq, Data, E>(
    targets: &[&WriteTarget<Id>],
    results: Vec<Result<crate::Record<Id, Data>, Error<E>>>,
) -> Result<Vec<crate::Record<Id, Data>>, PreflightError<E>> {
    if results.len() != targets.len() {
        return Err(PreflightError::global(Error::InvalidResponse(
            "incomplete existing-state results",
        )));
    }
    targets
        .iter()
        .zip(results)
        .enumerate()
        .map(|(index, (target, result))| {
            validate_existing_record(target, result)
                .map_err(|error| PreflightError::at(index, error))
        })
        .collect()
}

fn validate_existing_record<Id: Eq, Data, E>(
    target: &WriteTarget<Id>,
    result: Result<crate::Record<Id, Data>, Error<E>>,
) -> Result<crate::Record<Id, Data>, Error<E>> {
    let record = result.map_err(|error| match error {
        Error::NotFound => missing_target(target),
        error => error,
    })?;
    if target.id != record.id {
        return Err(Error::InvalidResponse("existing-state ID mismatch"));
    }
    if let Some(expected) = target.expected_revision()
        && (expected != record.metadata.revision
            || target
                .expected_incarnation()
                .is_some_and(|incarnation| incarnation != record.metadata.incarnation))
    {
        return Err(Error::Conflict { expected });
    }
    Ok(record)
}

pub(super) fn existing<S: Service>(records: &[ServiceRecord<S>], index: usize) -> Existing<'_, S> {
    records
        .get(index)
        .map_or(Existing::NotRequested, Existing::Record)
}

pub(super) fn guard_target<Id: Clone, Data>(
    target: &mut WriteTarget<Id>,
    record: Option<&crate::Record<Id, Data>>,
) {
    if let Some(record) = record {
        *target = WriteTarget::at_record(record);
    }
}

fn missing_target<Id, E>(target: &WriteTarget<Id>) -> Error<E> {
    target
        .expected_revision()
        .map_or(Error::NotFound, |expected| Error::Conflict { expected })
}

pub(super) struct PreflightError<E> {
    pub(super) index: Option<usize>,
    pub(super) error: Error<E>,
}

impl<E> PreflightError<E> {
    pub(super) const fn global(error: Error<E>) -> Self {
        Self { index: None, error }
    }
    pub(super) const fn at(index: usize, error: Error<E>) -> Self {
        Self {
            index: Some(index),
            error,
        }
    }
    pub(super) fn policy(error: crate::PolicyError) -> Self {
        Self::global(error.into())
    }
    pub(super) fn batch<T>(self) -> BatchError<T, E> {
        BatchError::Rejected {
            index: self.index,
            error: self.error,
        }
    }
    pub(super) fn atomic<T>(self) -> AtomicError<T, E> {
        AtomicError::Aborted {
            index: self.index,
            error: self.error,
        }
    }
}

pub(super) fn rejected<T, E>(error: crate::PolicyError) -> BatchError<T, E> {
    PreflightError::policy(error).batch()
}

fn read_preflight_error<T, E>(error: BatchError<T, E>) -> PreflightError<E> {
    match error {
        BatchError::Validation { index, error } => {
            PreflightError::at(index, Error::Validation(error))
        }
        BatchError::Rejected { index, error } => PreflightError { index, error },
        BatchError::Interrupted { error, .. } => PreflightError::global(error),
    }
}
