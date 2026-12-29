use crate::{
    Error, MethodOutcome, MethodPolicy, ModifyOutcome, Policy, Service, ServiceRecord,
    StateRequirement, UpdateMethod, UpdateStorage, WriteTarget,
};

use super::ServiceRequest;

impl<S: Service, A: UpdateStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    /// Read once, authorise, transform and write against the observed revision and incarnation.
    /// Rejection returns the authorised snapshot without writing. Conflicts are never retried.
    pub async fn modify<R: Send>(
        &self,
        target: impl Into<WriteTarget<S::Id>> + Send,
        transform: impl FnOnce(&ServiceRecord<S>) -> Result<S::Update, R> + Send,
    ) -> Result<ModifyOutcome<ServiceRecord<S>, R>, Error<A::Error>> {
        let target = target.into();
        let record = self
            .load_existing(&[&target], StateRequirement::Existing)
            .await
            .map_err(|failure| failure.error)?
            .pop()
            .ok_or(Error::InvalidResponse("missing existing record"))?;

        let input = match transform(&record) {
            Ok(input) => input,
            Err(reason) => return Ok(ModifyOutcome::Rejected { record, reason }),
        };
        S::validate_update(&input).map_err(Error::Validation)?;
        self.commit_update(target, input, Some(&record))
            .await
            .map(ModifyOutcome::Updated)
    }

    pub async fn call<M: UpdateMethod<S>>(
        &self,
        input: M::Input,
    ) -> Result<MethodOutcome<S, M>, Error<A::Error>>
    where
        P: MethodPolicy<S, M>,
    {
        M::validate(&input).map_err(Error::Validation)?;
        self.policy.before_method(self.context, &input).await?;
        let target = M::target(&input);
        self.modify(target, |record| M::transform(input, record))
            .await
    }
}
