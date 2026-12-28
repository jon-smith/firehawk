use std::marker::PhantomData;

use crate::{
    BatchError, BatchResult, CreateStorage, Error, Page, PatchStorage, Query, RemoveStorage,
    Service, ServiceRecord, Storage, UpdateStorage,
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

    /// Validate the entire batch before storage is called. Writes are not batch-atomic.
    pub async fn create_many(
        &self,
        inputs: Vec<S::Create>,
    ) -> BatchResult<ServiceRecord<S>, A::Error> {
        for (index, input) in inputs.iter().enumerate() {
            S::validate_create(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        self.storage.create_many(inputs).await
    }
}

impl<S: Service, A: UpdateStorage<S>> ServiceEngine<S, A> {
    pub async fn update(
        &self,
        id: S::Id,
        input: S::Update,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_update(&input).map_err(Error::Validation)?;
        self.storage.update(id, input).await
    }

    pub async fn update_many(
        &self,
        inputs: Vec<(S::Id, S::Update)>,
    ) -> BatchResult<ServiceRecord<S>, A::Error> {
        for (index, (_, input)) in inputs.iter().enumerate() {
            S::validate_update(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        self.storage.update_many(inputs).await
    }
}

impl<S: Service, A: PatchStorage<S>> ServiceEngine<S, A> {
    pub async fn patch(
        &self,
        id: S::Id,
        input: S::Patch,
    ) -> Result<ServiceRecord<S>, Error<A::Error>> {
        S::validate_patch(&input).map_err(Error::Validation)?;
        self.storage.patch(id, input).await
    }

    pub async fn patch_many(
        &self,
        inputs: Vec<(S::Id, S::Patch)>,
    ) -> BatchResult<ServiceRecord<S>, A::Error> {
        for (index, (_, input)) in inputs.iter().enumerate() {
            S::validate_patch(input).map_err(|error| BatchError::Validation { index, error })?;
        }
        self.storage.patch_many(inputs).await
    }
}

impl<S: Service, A: RemoveStorage<S>> ServiceEngine<S, A> {
    pub async fn remove(&self, id: S::Id) -> Result<ServiceRecord<S>, Error<A::Error>> {
        self.storage.remove(id).await
    }

    pub async fn remove_many(&self, ids: Vec<S::Id>) -> BatchResult<ServiceRecord<S>, A::Error> {
        self.storage.remove_many(ids).await
    }
}
