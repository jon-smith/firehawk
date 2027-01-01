use std::sync::Arc;

use crate::{
    AtomicError, AtomicResult, AtomicStorage, BatchError, BatchResult, CreateManyStorage,
    CreateStorage, Error, Mutation, PatchManyStorage, PatchStorage, RemoveManyStorage,
    RemoveStorage, Service, ServicePage, ServiceQuery, ServiceReceipt, ServiceRecord, Storage,
    UpdateManyStorage, UpdateStorage, WriteTarget,
};

use super::{Change, Commit, PublicationCoordinator};

/// Publishes native writes through the service coordinator.
/// Batch capabilities require adapters that can supply committed change sets.
pub struct PublishingStorage<S: Service, A> {
    storage: Arc<A>,
    publication: Arc<PublicationCoordinator<S>>,
}

impl<S: Service, A> PublishingStorage<S, A> {
    #[must_use]
    pub fn new(storage: A, publication: Arc<PublicationCoordinator<S>>) -> Self {
        Self {
            storage: Arc::new(storage),
            publication,
        }
    }
}

impl<S: Service, A: Storage<S>> Storage<S> for PublishingStorage<S, A> {
    type Error = A::Error;

    async fn get(&self, id: &S::Id) -> Result<Option<ServiceRecord<S>>, Error<Self::Error>> {
        self.storage.get(id).await
    }

    async fn get_many(&self, ids: Vec<S::Id>) -> BatchResult<ServiceRecord<S>, Self::Error> {
        self.storage.get_many(ids).await
    }

    async fn find(&self, query: ServiceQuery<S>) -> Result<ServicePage<S>, Error<Self::Error>> {
        self.storage.find(query).await
    }
}

fn capture<S: Service, E>(
    result: Result<ServiceRecord<S>, Error<E>>,
    change: impl FnOnce(ServiceRecord<S>) -> Change<S>,
) -> Commit<S, Result<ServiceRecord<S>, Error<E>>>
where
    S::Id: Clone,
    S::Data: Clone,
{
    match result {
        Ok(record) => {
            let change = change(record.clone());
            Commit::changed(Ok(record), change)
        }
        Err(
            error @ (Error::Validation(_)
            | Error::Forbidden
            | Error::Policy(_)
            | Error::NotFound
            | Error::AlreadyExists
            | Error::Conflict { .. }
            | Error::RevisionExhausted
            | Error::PublicationUnavailable
            | Error::Unsupported(_)),
        ) => Commit::unchanged(Err(error)),
        Err(error) => Commit::uncertain(Err(error)),
    }
}

impl<S: Service + 'static, A: CreateStorage<S> + 'static> CreateStorage<S>
    for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn create(&self, input: S::Create) -> Result<ServiceRecord<S>, Error<Self::Error>> {
        let storage = Arc::clone(&self.storage);
        self.publication
            .commit(async move { capture(storage.create(input).await, Change::Created) })
            .await?
    }
}

impl<S: Service + 'static, A: UpdateStorage<S> + 'static> UpdateStorage<S>
    for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn update(
        &self,
        target: WriteTarget<S::Id>,
        input: S::Update,
    ) -> Result<ServiceRecord<S>, Error<Self::Error>> {
        let storage = Arc::clone(&self.storage);
        self.publication
            .commit(async move { capture(storage.update(target, input).await, Change::Updated) })
            .await?
    }
}

impl<S: Service + 'static, A: PatchStorage<S> + 'static> PatchStorage<S> for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn patch(
        &self,
        target: WriteTarget<S::Id>,
        input: S::Patch,
    ) -> Result<ServiceRecord<S>, Error<Self::Error>> {
        let storage = Arc::clone(&self.storage);
        self.publication
            .commit(async move { capture(storage.patch(target, input).await, Change::Updated) })
            .await?
    }
}

impl<S: Service + 'static, A: RemoveStorage<S> + 'static> RemoveStorage<S>
    for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn remove(
        &self,
        target: WriteTarget<S::Id>,
    ) -> Result<ServiceRecord<S>, Error<Self::Error>> {
        let storage = Arc::clone(&self.storage);
        self.publication
            .commit(async move { capture(storage.remove(target).await, Change::Deleted) })
            .await?
    }
}

/// Performs independent writes using the adapter's native bulk path.
pub trait BatchChangeStorage<S: Service>: Storage<S> {
    fn write_many_with_changes(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> impl std::future::Future<Output = Commit<S, BatchResult<ServiceReceipt<S>, Self::Error>>> + Send;
}

/// Captures mutations within the transaction and releases their changes only after commit.
pub trait AtomicChangeStorage<S: Service>: Storage<S> {
    fn atomic_with_changes(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> impl std::future::Future<Output = Commit<S, AtomicResult<ServiceReceipt<S>, Self::Error>>> + Send;
}

impl<S: Service + 'static, A: BatchChangeStorage<S> + 'static> PublishingStorage<S, A> {
    async fn write_many(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        let storage = Arc::clone(&self.storage);
        let count = mutations.len();
        self.publication
            .commit(async move { storage.write_many_with_changes(mutations).await })
            .await
            .map_err(|error| match error {
                super::PublicationError::Unavailable => BatchError::Rejected {
                    index: None,
                    error: error.into(),
                },
                super::PublicationError::TaskFailed => BatchError::Interrupted {
                    error: error.into(),
                    outcomes: (0..count)
                        .map(|_| crate::BatchOutcome::Unknown { candidate: None })
                        .collect(),
                },
            })?
    }
}

impl<S: Service + 'static, A: AtomicChangeStorage<S> + 'static> AtomicStorage<S>
    for PublishingStorage<S, A>
{
    async fn atomic(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> AtomicResult<ServiceReceipt<S>, A::Error> {
        let storage = Arc::clone(&self.storage);
        self.publication
            .commit(async move { storage.atomic_with_changes(mutations).await })
            .await
            .map_err(|error| match error {
                super::PublicationError::Unavailable => AtomicError::Aborted {
                    index: None,
                    error: error.into(),
                },
                super::PublicationError::TaskFailed => AtomicError::CommitUnknown {
                    error: error.into(),
                    candidates: Vec::new(),
                },
            })?
    }
}

impl<S: Service + 'static, A: BatchChangeStorage<S> + CreateStorage<S> + 'static>
    CreateManyStorage<S> for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn create_many(
        &self,
        inputs: Vec<S::Create>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        self.write_many(inputs.into_iter().map(Mutation::Create).collect())
            .await
    }
}

impl<S: Service + 'static, A: BatchChangeStorage<S> + UpdateStorage<S> + 'static>
    UpdateManyStorage<S> for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn update_many(
        &self,
        inputs: Vec<(WriteTarget<S::Id>, S::Update)>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        self.write_many(
            inputs
                .into_iter()
                .map(|(target, input)| Mutation::Update { target, input })
                .collect(),
        )
        .await
    }
}

impl<S: Service + 'static, A: BatchChangeStorage<S> + PatchStorage<S> + 'static> PatchManyStorage<S>
    for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn patch_many(
        &self,
        inputs: Vec<(WriteTarget<S::Id>, S::Patch)>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        self.write_many(
            inputs
                .into_iter()
                .map(|(target, input)| Mutation::Patch { target, input })
                .collect(),
        )
        .await
    }
}

impl<S: Service + 'static, A: BatchChangeStorage<S> + RemoveStorage<S> + 'static>
    RemoveManyStorage<S> for PublishingStorage<S, A>
where
    S::Id: Clone,
    S::Data: Clone,
{
    async fn remove_many(
        &self,
        inputs: Vec<WriteTarget<S::Id>>,
    ) -> BatchResult<ServiceReceipt<S>, A::Error> {
        self.write_many(inputs.into_iter().map(Mutation::Remove).collect())
            .await
    }
}
