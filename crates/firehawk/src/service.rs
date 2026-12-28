use std::{future::Future, num::NonZeroUsize};

use crate::{Error, Record, ValidationError};

pub type ServiceRecord<S> = Record<<S as Service>::Id, <S as Service>::Data>;
pub type ServicePage<S> = Page<ServiceRecord<S>, <S as Service>::Cursor>;
/// One result per input, in input order. An outer error may follow partial commits.
pub type BatchResult<T, E> = Result<Vec<Result<T, Error<E>>>, Error<E>>;

/// Hand-written schema contract, later implementable by derive macros. Use domain ID types;
/// create/update/patch inputs exclude framework metadata and immutable fields as appropriate.
pub trait Service: Send + Sync {
    type Id: Send + Sync;
    type Data: Send + Sync;
    type Create: Send;
    type Update: Send;
    type Patch: Send;
    type Filter: Send;
    type Order: Send;
    type Cursor: Send;

    fn validate_create(_input: &Self::Create) -> Result<(), ValidationError> {
        Ok(())
    }

    fn validate_update(_input: &Self::Update) -> Result<(), ValidationError> {
        Ok(())
    }

    fn validate_patch(_input: &Self::Patch) -> Result<(), ValidationError> {
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query<Filter, Order, Cursor = ()> {
    pub filter: Filter,
    pub order: Order,
    pub limit: NonZeroUsize,
    /// A pagination cursor from the same filter and ordering; not a subscription replay cursor.
    pub after: Option<Cursor>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page<T, Cursor> {
    pub items: Vec<T>,
    /// `None` when the query is exhausted. Adapters enforce the requested page limit.
    pub next: Option<Cursor>,
}

/// Persistence boundary, not a public service API: callers must pass through the service engine.
/// Implementations return committed records with framework metadata, without exposing backend queries.
pub trait Storage<S: Service>: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    fn get(
        &self,
        id: &S::Id,
    ) -> impl Future<Output = Result<Option<ServiceRecord<S>>, Error<Self::Error>>> + Send;

    /// Preserve input order, including missing IDs and duplicates.
    fn get_many(
        &self,
        ids: Vec<S::Id>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<S>, Self::Error>> + Send;

    fn find(
        &self,
        query: Query<S::Filter, S::Order, S::Cursor>,
    ) -> impl Future<Output = Result<ServicePage<S>, Error<Self::Error>>> + Send;
}

/// Optional write capabilities keep read-only adapters usable. Batch methods must use
/// the adapter's batch path; they are not default loops over single operations.
pub trait CreateStorage<S: Service>: Storage<S> {
    fn create(
        &self,
        input: S::Create,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;

    fn create_many(
        &self,
        inputs: Vec<S::Create>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<S>, Self::Error>> + Send;
}

pub trait UpdateStorage<S: Service>: Storage<S> {
    fn update(
        &self,
        id: S::Id,
        input: S::Update,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;

    fn update_many(
        &self,
        inputs: Vec<(S::Id, S::Update)>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<S>, Self::Error>> + Send;
}

pub trait PatchStorage<S: Service>: Storage<S> {
    fn patch(
        &self,
        id: S::Id,
        input: S::Patch,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;

    fn patch_many(
        &self,
        inputs: Vec<(S::Id, S::Patch)>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<S>, Self::Error>> + Send;
}

pub trait RemoveStorage<S: Service>: Storage<S> {
    /// Return the last persisted record, including its immutable channel fields.
    fn remove(
        &self,
        id: S::Id,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;

    fn remove_many(
        &self,
        ids: Vec<S::Id>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<S>, Self::Error>> + Send;
}
