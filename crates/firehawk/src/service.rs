use std::{future::Future, num::NonZeroUsize};

use crate::{
    AtomicResult, BatchResult, Error, Mutation, Record, Revision, SchemaMetadata, ValidationError,
    WriteReceipt, WriteTarget,
};

pub type ServiceRecord<S> = Record<<S as Service>::Id, <S as Service>::Data>;
pub type ServiceQuery<S> =
    Query<<S as Service>::Filter, <S as Service>::Order, <S as Service>::Cursor>;
pub type ServicePage<S> = Page<ServiceRecord<S>, <S as Service>::Cursor>;
pub type ServiceReceipt<S> = WriteReceipt<<S as Service>::Id>;

/// Service contract, hand-written or backed by a derived schema. Use domain ID types;
/// create/update/patch inputs exclude framework metadata and immutable fields as appropriate.
pub trait Service: Send + Sync {
    type Id: Send + Sync;
    type Data: Send + Sync;
    type Create: Send + Sync;
    type Update: Send + Sync;
    type Patch: Send + Sync;
    type Filter: Send;
    type Order: Send;
    type Cursor: Send;

    #[must_use]
    fn schema_metadata() -> Option<SchemaMetadata> {
        None
    }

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

/// Optional write capabilities keep read-only adapters usable.
pub trait CreateStorage<S: Service>: Storage<S> {
    fn create(
        &self,
        input: S::Create,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;
}

/// Uses the adapter's native batch path, without a fallback loop over single creates.
pub trait CreateManyStorage<S: Service>: CreateStorage<S> {
    fn create_many(
        &self,
        inputs: Vec<S::Create>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<S>, Self::Error>> + Send;
}

pub trait UpdateStorage<S: Service>: Storage<S> {
    fn update(
        &self,
        target: WriteTarget<S::Id>,
        input: S::Update,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;
}

pub trait UpdateManyStorage<S: Service>: UpdateStorage<S> {
    fn update_many(
        &self,
        inputs: Vec<(WriteTarget<S::Id>, S::Update)>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<S>, Self::Error>> + Send;
}

pub trait PatchStorage<S: Service>: Storage<S> {
    fn patch(
        &self,
        target: WriteTarget<S::Id>,
        input: S::Patch,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;
}

pub trait PatchManyStorage<S: Service>: PatchStorage<S> {
    fn patch_many(
        &self,
        inputs: Vec<(WriteTarget<S::Id>, S::Patch)>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<S>, Self::Error>> + Send;
}

pub trait RemoveStorage<S: Service>: Storage<S> {
    /// Return the last persisted record, including its immutable channel fields.
    fn remove(
        &self,
        target: WriteTarget<S::Id>,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;
}

pub trait RemoveManyStorage<S: Service>: RemoveStorage<S> {
    fn remove_many(
        &self,
        targets: Vec<WriteTarget<S::Id>>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<S>, Self::Error>> + Send;
}

/// All operations commit together. Implementations must reject unsupported atomic execution.
pub trait AtomicStorage<S: Service>: Storage<S> {
    fn atomic(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> impl Future<Output = AtomicResult<ServiceReceipt<S>, Self::Error>> + Send;
}

/// Controls retention of superseded records written by the upsert API.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RevisionHistory {
    #[default]
    Disabled,
    Retained,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum UpsertCondition {
    #[default]
    Unconditional,
    AtRevision(Revision),
    OnlyIfAbsent,
}

/// Opt-in full-document upserts with caller-supplied IDs.
pub trait UpsertService: Service {
    type Upsert: Send + Sync;

    const REVISION_HISTORY: RevisionHistory = RevisionHistory::Disabled;

    fn validate_upsert(_id: &Self::Id, _input: &Self::Upsert) -> Result<(), ValidationError> {
        Ok(())
    }
}

pub trait UpsertStorage<S: UpsertService>: Storage<S> {
    fn upsert(
        &self,
        id: S::Id,
        condition: UpsertCondition,
        input: S::Upsert,
    ) -> impl Future<Output = Result<ServiceRecord<S>, Error<Self::Error>>> + Send;
}
