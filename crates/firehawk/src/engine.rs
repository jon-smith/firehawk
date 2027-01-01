mod modify;
mod preflight;
#[cfg(feature = "subscriptions")]
pub mod subscriptions;

use preflight::{PreflightError, existing, guard_target, rejected};

use std::{collections::HashSet, marker::PhantomData};

use crate::{
    AtomicError, AtomicResult, AtomicStorage, BatchError, BatchOutcome, BatchResult,
    CreateManyStorage, CreateStorage, Error, Existing, Mutation, PatchManyStorage, PatchStorage,
    Policy, Query, RemoveManyStorage, RemoveStorage, Service, ServicePage, ServiceReceipt,
    ServiceRecord, StateRequirement, Storage, UpdateManyStorage, UpdateStorage, WriteCheck,
    WriteTarget,
};

pub struct ServiceEngine<S, A, P> {
    storage: A,
    policy: P,
    service: PhantomData<fn() -> S>,
}

impl<S: Service, A: Storage<S>, P: Policy<S>> ServiceEngine<S, A, P> {
    #[must_use]
    pub const fn new(storage: A, policy: P) -> Self {
        Self {
            storage,
            policy,
            service: PhantomData,
        }
    }

    #[must_use]
    pub const fn with_context<'a>(
        &'a self,
        context: &'a P::Context,
    ) -> ServiceRequest<'a, S, A, P> {
        ServiceRequest {
            storage: &self.storage,
            policy: &self.policy,
            context,
            service: PhantomData,
        }
    }
}

/// Every operation requires a policy and application-supplied context, including internal calls.
/// Operations remain gated by the adapter's capabilities.
///
/// ```compile_fail
/// use firehawk::{Policy, Service, ServiceRequest, Storage};
/// fn create_without_write_storage<S: Service, A: Storage<S>, P: Policy<S>>(
///     request: &ServiceRequest<'_, S, A, P>, input: S::Create,
/// ) { let _operation = request.create(input); }
/// ```
/// ```compile_fail
/// use firehawk::{CreateStorage, Policy, Service, ServiceRequest};
/// fn batch_without_native_storage<S: Service, A: CreateStorage<S>, P: Policy<S>>(
///     request: &ServiceRequest<'_, S, A, P>, inputs: Vec<S::Create>,
/// ) { let _operation = request.create_many(inputs); }
/// ```
/// ```compile_fail
/// use firehawk::{Mutation, Policy, Service, ServiceRequest, Storage};
/// fn atomic_without_transaction_storage<S: Service, A: Storage<S>, P: Policy<S>>(
///     request: &ServiceRequest<'_, S, A, P>, mutations: Vec<Mutation<S>>,
/// ) where S::Id: Clone + Eq + std::hash::Hash {
///     let _operation = request.atomic(mutations);
/// }
/// ```
pub struct ServiceRequest<'a, S: Service, A, P: Policy<S>> {
    storage: &'a A,
    policy: &'a P,
    context: &'a P::Context,
    service: PhantomData<fn() -> S>,
}

impl<S: Service, A: Storage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P> {
    pub async fn get(&self, id: &S::Id) -> Result<ServiceRecord<S>, Error<A::Error>> {
        self.policy.before_get(self.context, &[id]).await?;
        let record = self.storage.get(id).await?.ok_or(Error::NotFound)?;
        self.policy.after_read(self.context, &[&record]).await?;
        Ok(record)
    }

    pub async fn get_many(&self, ids: Vec<S::Id>) -> BatchResult<ServiceRecord<S>, A::Error> {
        let references: Vec<_> = ids.iter().collect();
        self.policy
            .before_get(self.context, &references)
            .await
            .map_err(rejected)?;
        let result = self.storage.get_many(ids).await;
        let records = read_candidates(&result);
        self.policy
            .after_read(self.context, &records)
            .await
            .map_err(rejected)?;
        result
    }

    pub async fn find(
        &self,
        query: Query<S::Filter, S::Order, S::Cursor>,
    ) -> Result<ServicePage<S>, Error<A::Error>> {
        let query = self.policy.before_find(self.context, query).await?;
        let page = self.storage.find(query).await?;
        let records: Vec<_> = page.items.iter().collect();
        self.policy.after_read(self.context, &records).await?;
        Ok(page)
    }
}

impl<S: Service, A: CreateStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P> {
    pub async fn create(&self, input: S::Create) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_create(&input).map_err(Error::Validation)?;
        self.policy.before_create(self.context, &[&input]).await?;
        self.storage.create(input).await
    }
}

impl<S: Service, A: CreateManyStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P> {
    pub async fn create_many(
        &self,
        inputs: Vec<S::Create>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        for (index, input) in inputs.iter().enumerate() {
            S::validate_create(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        let references: Vec<_> = inputs.iter().collect();
        self.policy
            .before_create(self.context, &references)
            .await
            .map_err(rejected)?;
        self.storage.create_many(inputs).await
    }
}

impl<S: Service, A: UpdateStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    pub async fn update(
        &self,
        target: impl Into<WriteTarget<S::Id>> + Send,
        input: S::Update,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_update(&input).map_err(Error::Validation)?;
        let target = target.into();
        let records = self
            .load_existing(&[&target], P::UPDATE_STATE)
            .await
            .map_err(|failure| failure.error)?;
        self.commit_update(target, input, records.first()).await
    }

    async fn commit_update(
        &self,
        mut target: WriteTarget<S::Id>,
        input: S::Update,
        record: Option<&ServiceRecord<S>>,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        let existing = match P::UPDATE_STATE {
            StateRequirement::InputOnly => Existing::NotRequested,
            StateRequirement::Existing => {
                Existing::Record(record.ok_or(Error::InvalidResponse("missing existing record"))?)
            }
        };
        let checks = [WriteCheck {
            target: &target,
            input: &input,
            existing,
        }];
        self.policy.before_update(self.context, &checks).await?;
        guard_target(&mut target, record);
        self.storage.update(target, input).await
    }
}

impl<S: Service, A: UpdateManyStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    pub async fn update_many<T: Into<WriteTarget<S::Id>> + Send>(
        &self,
        inputs: Vec<(T, S::Update)>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        for (index, (_, input)) in inputs.iter().enumerate() {
            S::validate_update(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        let mut inputs: Vec<_> = inputs
            .into_iter()
            .map(|(target, input)| (target.into(), input))
            .collect();
        let targets: Vec<_> = inputs.iter().map(|(target, _)| target).collect();
        let records = self
            .load_existing(&targets, P::UPDATE_STATE)
            .await
            .map_err(PreflightError::batch)?;
        let checks: Vec<_> = inputs
            .iter()
            .enumerate()
            .map(|(index, (target, input))| WriteCheck {
                target,
                input,
                existing: existing(&records, index),
            })
            .collect();
        self.policy
            .before_update(self.context, &checks)
            .await
            .map_err(rejected)?;
        for (index, (target, _)) in inputs.iter_mut().enumerate() {
            guard_target(target, records.get(index));
        }
        self.storage.update_many(inputs).await
    }
}

impl<S: Service, A: PatchStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    pub async fn patch(
        &self,
        target: impl Into<WriteTarget<S::Id>> + Send,
        input: S::Patch,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_patch(&input).map_err(Error::Validation)?;
        let mut target = target.into();
        let records = self
            .load_existing(&[&target], P::PATCH_STATE)
            .await
            .map_err(|failure| failure.error)?;
        let checks = [WriteCheck {
            target: &target,
            input: &input,
            existing: existing(&records, 0),
        }];
        self.policy.before_patch(self.context, &checks).await?;
        guard_target(&mut target, records.first());
        self.storage.patch(target, input).await
    }
}

impl<S: Service, A: PatchManyStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    pub async fn patch_many<T: Into<WriteTarget<S::Id>> + Send>(
        &self,
        inputs: Vec<(T, S::Patch)>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        for (index, (_, input)) in inputs.iter().enumerate() {
            S::validate_patch(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        let mut inputs: Vec<_> = inputs
            .into_iter()
            .map(|(target, input)| (target.into(), input))
            .collect();
        let targets: Vec<_> = inputs.iter().map(|(target, _)| target).collect();
        let records = self
            .load_existing(&targets, P::PATCH_STATE)
            .await
            .map_err(PreflightError::batch)?;
        let checks: Vec<_> = inputs
            .iter()
            .enumerate()
            .map(|(index, (target, input))| WriteCheck {
                target,
                input,
                existing: existing(&records, index),
            })
            .collect();
        self.policy
            .before_patch(self.context, &checks)
            .await
            .map_err(rejected)?;
        for (index, (target, _)) in inputs.iter_mut().enumerate() {
            guard_target(target, records.get(index));
        }
        self.storage.patch_many(inputs).await
    }
}

impl<S: Service, A: RemoveStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    pub async fn remove(
        &self,
        target: impl Into<WriteTarget<S::Id>> + Send,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        let mut target = target.into();
        let records = self
            .load_existing(&[&target], P::REMOVE_STATE)
            .await
            .map_err(|failure| failure.error)?;
        let checks = [WriteCheck {
            target: &target,
            input: &(),
            existing: existing(&records, 0),
        }];
        self.policy.before_remove(self.context, &checks).await?;
        guard_target(&mut target, records.first());
        self.storage.remove(target).await
    }
}

impl<S: Service, A: RemoveManyStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq,
{
    pub async fn remove_many<T: Into<WriteTarget<S::Id>> + Send>(
        &self,
        targets: Vec<T>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        let mut targets: Vec<_> = targets.into_iter().map(Into::into).collect();
        let references: Vec<_> = targets.iter().collect();
        let records = self
            .load_existing(&references, P::REMOVE_STATE)
            .await
            .map_err(PreflightError::batch)?;
        let checks: Vec<_> = targets
            .iter()
            .enumerate()
            .map(|(index, target)| WriteCheck {
                target,
                input: &(),
                existing: existing(&records, index),
            })
            .collect();
        self.policy
            .before_remove(self.context, &checks)
            .await
            .map_err(rejected)?;
        for (index, target) in targets.iter_mut().enumerate() {
            guard_target(target, records.get(index));
        }
        self.storage.remove_many(targets).await
    }
}

fn read_candidates<Id, Data, E>(
    result: &BatchResult<crate::Record<Id, Data>, E>,
) -> Vec<&crate::Record<Id, Data>> {
    match result {
        Ok(results) => results
            .iter()
            .filter_map(|result| result.as_ref().ok())
            .collect(),
        Err(BatchError::Interrupted { outcomes, .. }) => outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                BatchOutcome::Succeeded(record)
                | BatchOutcome::Unknown {
                    candidate: Some(record),
                } => Some(record),
                _ => None,
            })
            .collect(),
        Err(_) => Vec::new(),
    }
}

impl<S: Service, A: AtomicStorage<S>, P: Policy<S>> ServiceRequest<'_, S, A, P>
where
    S::Id: Clone + Eq + std::hash::Hash,
{
    pub async fn atomic(
        &self,
        mut mutations: Vec<Mutation<S>>,
    ) -> AtomicResult<ServiceReceipt<S>, A::Error> {
        self.policy
            .before_atomic(self.context, &mutations)
            .await
            .map_err(|error| PreflightError::policy(error).atomic())?;
        for (index, mutation) in mutations.iter().enumerate() {
            let result = match mutation {
                Mutation::Create(input) => S::validate_create(input),
                Mutation::Update { input, .. } => S::validate_update(input),
                Mutation::Patch { input, .. } => S::validate_patch(input),
                Mutation::Remove(_) => Ok(()),
            };
            result.map_err(|error| AtomicError::Validation { index, error })?;
        }
        let state_targets: Vec<_> = mutations
            .iter()
            .enumerate()
            .filter_map(|(index, mutation)| {
                let (target, requirement) = match mutation {
                    Mutation::Create(_) => return None,
                    Mutation::Update { target, .. } => (target, P::UPDATE_STATE),
                    Mutation::Patch { target, .. } => (target, P::PATCH_STATE),
                    Mutation::Remove(target) => (target, P::REMOVE_STATE),
                };
                (requirement == StateRequirement::Existing).then_some((index, target))
            })
            .collect();
        if !state_targets.is_empty() {
            reject_repeated_targets(&mutations).map_err(PreflightError::atomic)?;
        }
        let targets: Vec<_> = state_targets.iter().map(|(_, target)| *target).collect();
        let records = self
            .load_existing(&targets, StateRequirement::Existing)
            .await
            .map_err(|mut failure| {
                failure.index = failure
                    .index
                    .and_then(|index| state_targets.get(index).map(|(original, _)| *original));
                failure.atomic()
            })?;
        let records: std::collections::HashMap<_, _> = state_targets
            .into_iter()
            .map(|(index, _)| index)
            .zip(records)
            .collect();
        self.check_atomic(&mutations, &records).await?;
        for (index, mutation) in mutations.iter_mut().enumerate() {
            match mutation {
                Mutation::Create(_) => {}
                Mutation::Update { target, .. }
                | Mutation::Patch { target, .. }
                | Mutation::Remove(target) => guard_target(target, records.get(&index)),
            }
        }
        self.storage.atomic(mutations).await
    }

    async fn check_atomic(
        &self,
        mutations: &[Mutation<S>],
        records: &std::collections::HashMap<usize, ServiceRecord<S>>,
    ) -> Result<(), AtomicError<ServiceReceipt<S>, A::Error>> {
        let mut creates = Vec::new();
        let mut updates = Vec::new();
        let mut patches = Vec::new();
        let mut removes = Vec::new();
        for (index, mutation) in mutations.iter().enumerate() {
            let existing = records
                .get(&index)
                .map_or(Existing::NotRequested, Existing::Record);
            match mutation {
                Mutation::Create(input) => creates.push(input),
                Mutation::Update { target, input } => updates.push(WriteCheck {
                    target,
                    input,
                    existing,
                }),
                Mutation::Patch { target, input } => patches.push(WriteCheck {
                    target,
                    input,
                    existing,
                }),
                Mutation::Remove(target) => removes.push(WriteCheck {
                    target,
                    input: &(),
                    existing,
                }),
            }
        }
        if !creates.is_empty() {
            self.policy
                .before_create(self.context, &creates)
                .await
                .map_err(|error| PreflightError::policy(error).atomic())?;
        }
        if !updates.is_empty() {
            self.policy
                .before_update(self.context, &updates)
                .await
                .map_err(|error| PreflightError::policy(error).atomic())?;
        }
        if !patches.is_empty() {
            self.policy
                .before_patch(self.context, &patches)
                .await
                .map_err(|error| PreflightError::policy(error).atomic())?;
        }
        if !removes.is_empty() {
            self.policy
                .before_remove(self.context, &removes)
                .await
                .map_err(|error| PreflightError::policy(error).atomic())?;
        }
        Ok(())
    }
}

fn reject_repeated_targets<S: Service, E>(
    mutations: &[Mutation<S>],
) -> Result<(), PreflightError<E>>
where
    S::Id: Eq + std::hash::Hash,
{
    let mut seen = HashSet::new();
    for (index, mutation) in mutations.iter().enumerate() {
        let target = match mutation {
            Mutation::Create(_) => continue,
            Mutation::Update { target, .. }
            | Mutation::Patch { target, .. }
            | Mutation::Remove(target) => target,
        };
        if !seen.insert(&target.id) {
            return Err(PreflightError::at(
                index,
                Error::Unsupported(
                    "state-dependent atomic hooks require distinct mutation targets",
                ),
            ));
        }
    }
    Ok(())
}

impl<S, A, P> ServiceRequest<'_, S, A, P>
where
    S: crate::UpsertService,
    A: crate::UpsertStorage<S>,
    P: crate::UpsertPolicy<S>,
{
    pub async fn upsert(
        &self,
        id: S::Id,
        condition: crate::UpsertCondition,
        input: S::Upsert,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_upsert(&id, &input).map_err(Error::Validation)?;
        self.policy
            .before_upsert(self.context, &id, condition, &input)
            .await?;
        self.storage.upsert(id, condition, input).await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        future::{Future, ready},
        task::{Context, Poll, Waker},
    };

    use crate::{
        BatchResult, Error, Policy, PolicyError, Service, ServiceEngine, ServicePage, ServiceQuery,
        ServiceRecord, Storage,
    };

    struct OpaqueId;
    struct Lookup;

    impl Service for Lookup {
        type Id = OpaqueId;
        type Data = ();
        type Create = ();
        type Update = ();
        type Patch = ();
        type Filter = ();
        type Order = ();
        type Cursor = ();
    }

    struct ReadStorage;

    impl Storage<Lookup> for ReadStorage {
        type Error = Infallible;

        fn get(
            &self,
            _: &OpaqueId,
        ) -> impl Future<Output = Result<Option<ServiceRecord<Lookup>>, Error<Infallible>>> + Send
        {
            ready(Ok(None))
        }

        fn get_many(
            &self,
            ids: Vec<OpaqueId>,
        ) -> impl Future<Output = BatchResult<ServiceRecord<Lookup>, Infallible>> + Send {
            ready(Ok(ids.into_iter().map(|_| Err(Error::NotFound)).collect()))
        }

        fn find(
            &self,
            _: ServiceQuery<Lookup>,
        ) -> impl Future<Output = Result<ServicePage<Lookup>, Error<Infallible>>> + Send {
            ready(Err(Error::Unsupported("fixture does not query")))
        }
    }

    struct ReadPolicy;

    impl Policy<Lookup> for ReadPolicy {
        type Context = ();

        fn before_get(
            &self,
            (): &(),
            _: &[&OpaqueId],
        ) -> impl Future<Output = Result<(), PolicyError>> + Send {
            ready(Ok(()))
        }
    }

    #[test]
    fn reads_do_not_require_clone_equality_or_hash_on_ids() {
        let engine = ServiceEngine::<Lookup, _, _>::new(ReadStorage, ReadPolicy);
        let request = engine.with_context(&());
        let mut read = std::pin::pin!(request.get(&OpaqueId));
        assert!(matches!(
            read.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(Error::NotFound))
        ));
    }
}
