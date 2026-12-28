use std::marker::PhantomData;

use crate::{
    AtomicError, AtomicResult, AtomicStorage, BatchError, BatchResult, CreateManyStorage,
    CreateStorage, Error, Mutation, Page, PatchManyStorage, PatchStorage, Query, RemoveManyStorage,
    RemoveStorage, Service, ServiceReceipt, ServiceRecord, Storage, UpdateManyStorage,
    UpdateStorage, WriteTarget,
};

/// Operations are available only when the adapter implements their storage capability.
///
/// ```compile_fail
/// use firehawk::{Service, ServiceEngine, Storage};
///
/// fn create_without_write_storage<S: Service, A: Storage<S>>(
///     engine: &ServiceEngine<S, A>,
///     input: S::Create,
/// ) {
///     let _operation = engine.create(input);
/// }
/// ```
/// Native batch methods require a separate capability.
///
/// ```compile_fail
/// use firehawk::{CreateStorage, Service, ServiceEngine};
///
/// fn batch_without_native_storage<S: Service, A: CreateStorage<S>>(
///     engine: &ServiceEngine<S, A>,
///     inputs: Vec<S::Create>,
/// ) {
///     let _operation = engine.create_many(inputs);
/// }
/// ```
///
/// ```compile_fail
/// use firehawk::{Mutation, Service, ServiceEngine, Storage};
///
/// fn atomic_without_transaction_storage<S: Service, A: Storage<S>>(
///     engine: &ServiceEngine<S, A>,
///     mutations: Vec<Mutation<S>>,
/// ) {
///     let _operation = engine.atomic(mutations);
/// }
/// ```
pub struct ServiceEngine<S, A> {
    storage: A,
    service: PhantomData<fn() -> S>,
}

impl<S: Service, A: Storage<S>> ServiceEngine<S, A> {
    #[must_use]
    pub const fn new(storage: A) -> Self {
        Self {
            storage,
            service: PhantomData,
        }
    }

    pub async fn get(&self, id: &S::Id) -> Result<ServiceRecord<S>, Error<A::Error>> {
        self.storage.get(id).await?.ok_or(Error::NotFound)
    }

    pub async fn get_many(&self, ids: Vec<S::Id>) -> BatchResult<ServiceRecord<S>, A::Error> {
        self.storage.get_many(ids).await
    }

    pub async fn find(
        &self,
        query: Query<S::Filter, S::Order, S::Cursor>,
    ) -> Result<Page<ServiceRecord<S>, S::Cursor>, Error<A::Error>> {
        self.storage.find(query).await
    }
}

impl<S: Service, A: CreateStorage<S>> ServiceEngine<S, A> {
    pub async fn create(&self, input: S::Create) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_create(&input).map_err(Error::Validation)?;
        self.storage.create(input).await
    }
}

impl<S: Service, A: CreateManyStorage<S>> ServiceEngine<S, A> {
    /// Validate the entire batch before storage is called. Writes are not batch-atomic.
    pub async fn create_many(
        &self,
        inputs: Vec<S::Create>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        for (index, input) in inputs.iter().enumerate() {
            S::validate_create(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        self.storage.create_many(inputs).await
    }
}

impl<S: Service, A: UpdateStorage<S>> ServiceEngine<S, A> {
    pub async fn update(
        &self,
        target: impl Into<WriteTarget<S::Id>> + Send,
        input: S::Update,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_update(&input).map_err(Error::Validation)?;
        self.storage.update(target.into(), input).await
    }
}

impl<S: Service, A: UpdateManyStorage<S>> ServiceEngine<S, A> {
    pub async fn update_many<T: Into<WriteTarget<S::Id>> + Send>(
        &self,
        inputs: Vec<(T, S::Update)>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        for (index, (_, input)) in inputs.iter().enumerate() {
            S::validate_update(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        let inputs = inputs
            .into_iter()
            .map(|(target, input)| (target.into(), input))
            .collect();
        self.storage.update_many(inputs).await
    }
}

impl<S: Service, A: PatchStorage<S>> ServiceEngine<S, A> {
    pub async fn patch(
        &self,
        target: impl Into<WriteTarget<S::Id>> + Send,
        input: S::Patch,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_patch(&input).map_err(Error::Validation)?;
        self.storage.patch(target.into(), input).await
    }
}

impl<S: Service, A: PatchManyStorage<S>> ServiceEngine<S, A> {
    pub async fn patch_many<T: Into<WriteTarget<S::Id>> + Send>(
        &self,
        inputs: Vec<(T, S::Patch)>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        for (index, (_, input)) in inputs.iter().enumerate() {
            S::validate_patch(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        let inputs = inputs
            .into_iter()
            .map(|(target, input)| (target.into(), input))
            .collect();
        self.storage.patch_many(inputs).await
    }
}

impl<S: Service, A: RemoveStorage<S>> ServiceEngine<S, A> {
    pub async fn remove(
        &self,
        target: impl Into<WriteTarget<S::Id>> + Send,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        self.storage.remove(target.into()).await
    }
}

impl<S: Service, A: RemoveManyStorage<S>> ServiceEngine<S, A> {
    pub async fn remove_many<T: Into<WriteTarget<S::Id>> + Send>(
        &self,
        targets: Vec<T>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        self.storage
            .remove_many(targets.into_iter().map(Into::into).collect())
            .await
    }
}

impl<S: Service, A: AtomicStorage<S>> ServiceEngine<S, A> {
    pub async fn atomic(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> AtomicResult<ServiceReceipt<S>, A::Error> {
        for (index, mutation) in mutations.iter().enumerate() {
            let result = match mutation {
                Mutation::Create(input) => S::validate_create(input),
                Mutation::Update { input, .. } => S::validate_update(input),
                Mutation::Patch { input, .. } => S::validate_patch(input),
                Mutation::Remove(_) => Ok(()),
            };
            result.map_err(|error| AtomicError::Validation { index, error })?;
        }
        self.storage.atomic(mutations).await
    }
}
