use std::{
    collections::{BTreeMap, btree_map::Entry},
    future::{Future, ready as immediate},
    io,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::SystemTime,
};

use firehawk::{
    BatchResult, CreateStorage, Error, Metadata, NonEmptyString, Page, Patch, PatchStorage, Query,
    Record, RemoveStorage, Revision, Service, ServiceEngine, ServicePage, ServiceRecord, Storage,
    UpdateStorage, ValidationError,
};

struct Cats;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct CatId(u64);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Cat {
    cafe_id: u64,
    name: NonEmptyString,
}

struct CreateCat {
    id: CatId,
    data: Cat,
    policy: TestWritePolicy,
}

#[derive(Clone, Copy)]
enum TestWritePolicy {
    Allow,
    Reject,
}

impl TestWritePolicy {
    fn validate(self) -> Result<(), ValidationError> {
        match self {
            Self::Allow => Ok(()),
            Self::Reject => Err(ValidationError("rejected by test policy".into())),
        }
    }
}

impl Service for Cats {
    type Id = CatId;
    type Data = Cat;
    type Create = CreateCat;
    type Update = NonEmptyString;
    type Patch = Patch<NonEmptyString>;
    type Filter = Option<u64>;
    type Order = ();
    type Cursor = CatId;
}

trait CatService:
    Service<
        Id = CatId,
        Data = Cat,
        Create = CreateCat,
        Update = NonEmptyString,
        Patch = Patch<NonEmptyString>,
        Filter = Option<u64>,
        Order = (),
        Cursor = CatId,
    >
{
}

impl CatService for Cats {}

struct RejectingCats;

impl Service for RejectingCats {
    type Id = CatId;
    type Data = Cat;
    type Create = CreateCat;
    type Update = NonEmptyString;
    type Patch = Patch<NonEmptyString>;
    type Filter = Option<u64>;
    type Order = ();
    type Cursor = CatId;

    fn validate_create(input: &CreateCat) -> Result<(), ValidationError> {
        input.policy.validate()
    }

    fn validate_update(_input: &NonEmptyString) -> Result<(), ValidationError> {
        TestWritePolicy::Reject.validate()
    }

    fn validate_patch(_input: &Patch<NonEmptyString>) -> Result<(), ValidationError> {
        TestWritePolicy::Reject.validate()
    }
}

impl CatService for RejectingCats {}

type Records = BTreeMap<CatId, ServiceRecord<Cats>>;
type Result<T, E = Error<io::Error>> = std::result::Result<T, E>;

#[derive(Clone, Default)]
struct Memory {
    records: Arc<Mutex<Records>>,
    reads: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
    batches: Arc<AtomicUsize>,
}

impl Memory {
    fn records(&self) -> Result<MutexGuard<'_, Records>> {
        self.records
            .lock()
            .map_err(|_| Error::Storage(io::Error::other("poisoned fixture")))
    }
}

impl<S: CatService> Storage<S> for Memory {
    type Error = io::Error;

    fn get(&self, id: &CatId) -> impl Future<Output = Result<Option<ServiceRecord<Cats>>>> + Send {
        self.reads.fetch_add(1, Ordering::Relaxed);
        immediate(self.records().map(|records| records.get(id).cloned()))
    }

    fn get_many(
        &self,
        ids: Vec<CatId>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<Cats>, io::Error>> + Send {
        immediate(self.records().map(|records| {
            ids.into_iter()
                .map(|id| records.get(&id).cloned().ok_or(Error::NotFound))
                .collect()
        }))
    }

    fn find(
        &self,
        query: Query<Option<u64>, (), CatId>,
    ) -> impl Future<Output = Result<ServicePage<Cats>>> + Send {
        immediate(self.records().map(|records| find_page(&records, &query)))
    }
}

fn find_page(records: &Records, query: &Query<Option<u64>, (), CatId>) -> ServicePage<Cats> {
    let mut matches = records.values().filter(|record| {
        query
            .filter
            .is_none_or(|cafe_id| record.data.cafe_id == cafe_id)
            && query.after.is_none_or(|id| record.id > id)
    });
    let items: Vec<_> = matches.by_ref().take(query.limit.get()).cloned().collect();
    let next = matches
        .next()
        .and_then(|_| items.last().map(|record| record.id));
    Page { items, next }
}

fn insert_record(records: &mut Records, input: CreateCat) -> Result<ServiceRecord<Cats>> {
    match records.entry(input.id) {
        Entry::Occupied(_) => Err(Error::AlreadyExists),
        Entry::Vacant(entry) => Ok(entry
            .insert(Record {
                id: input.id,
                data: input.data,
                metadata: Metadata {
                    created_at: SystemTime::UNIX_EPOCH,
                    updated_at: SystemTime::UNIX_EPOCH,
                    revision: Revision::INITIAL,
                },
            })
            .clone()),
    }
}

fn patch_record(
    records: &mut Records,
    id: CatId,
    patch: Patch<NonEmptyString>,
) -> Result<ServiceRecord<Cats>> {
    let record = records.get_mut(&id).ok_or(Error::NotFound)?;
    let revision = record
        .metadata
        .revision
        .checked_next()
        .ok_or_else(|| Error::Storage(io::Error::other("revision exhausted")))?;
    if let Patch::Set(name) = patch {
        record.data.name = name;
    }
    record.metadata.revision = revision;
    Ok(record.clone())
}

impl<S: CatService> CreateStorage<S> for Memory {
    fn create(&self, input: CreateCat) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| insert_record(&mut records, input)),
        )
    }

    fn create_many(
        &self,
        inputs: Vec<CreateCat>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.records().map(|mut records| {
            inputs
                .into_iter()
                .map(|input| insert_record(&mut records, input))
                .collect()
        }))
    }
}

impl<S: CatService> UpdateStorage<S> for Memory {
    fn update(
        &self,
        id: CatId,
        input: NonEmptyString,
    ) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| patch_record(&mut records, id, Patch::Set(input))),
        )
    }

    fn update_many(
        &self,
        inputs: Vec<(CatId, NonEmptyString)>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.records().map(|mut records| {
            inputs
                .into_iter()
                .map(|(id, input)| patch_record(&mut records, id, Patch::Set(input)))
                .collect()
        }))
    }
}

impl<S: CatService> PatchStorage<S> for Memory {
    fn patch(
        &self,
        id: CatId,
        input: Patch<NonEmptyString>,
    ) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| patch_record(&mut records, id, input)),
        )
    }

    fn patch_many(
        &self,
        inputs: Vec<(CatId, Patch<NonEmptyString>)>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.records().map(|mut records| {
            inputs
                .into_iter()
                .map(|(id, input)| patch_record(&mut records, id, input))
                .collect()
        }))
    }
}

impl<S: CatService> RemoveStorage<S> for Memory {
    fn remove(&self, id: CatId) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| records.remove(&id).ok_or(Error::NotFound)),
        )
    }

    fn remove_many(
        &self,
        ids: Vec<CatId>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.records().map(|mut records| {
            ids.into_iter()
                .map(|id| records.remove(&id).ok_or(Error::NotFound))
                .collect()
        }))
    }
}

#[expect(
    clippy::expect_used,
    reason = "test-only helper for immediately ready storage"
)]
fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let result = match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(result) => Some(result),
        Poll::Pending => None,
    };
    result.expect("the in-memory fixture never suspends")
}

#[expect(clippy::expect_used, reason = "fixture names are non-empty")]
fn name(value: &str) -> NonEmptyString {
    NonEmptyString::new(value).expect("non-empty fixture name")
}

fn cat(id: u64, cat_name: &str) -> CreateCat {
    CreateCat {
        id: CatId(id),
        data: Cat {
            cafe_id: 7,
            name: name(cat_name),
        },
        policy: TestWritePolicy::Allow,
    }
}

#[test]
fn mutations_preserve_immutable_fields_without_engine_reads() {
    let storage = Memory::default();
    let engine = ServiceEngine::<Cats, _>::new(storage.clone());
    let created = ready(engine.create(cat(1, "Mochi"))).expect("create");
    let updated = ready(engine.update(created.id, name("Sir Mochi"))).expect("update");
    let patched =
        ready(engine.patch(updated.id, Patch::Set(name("Captain Mochi")))).expect("patch");
    assert_eq!(
        patched.data,
        Cat {
            cafe_id: 7,
            name: name("Captain Mochi")
        }
    );
    assert_eq!(storage.reads.load(Ordering::Relaxed), 0);
    assert_eq!(ready(engine.get(&patched.id)).expect("get"), patched);
    assert_eq!(ready(engine.remove(patched.id)).expect("remove"), patched);
    assert!(matches!(
        ready(engine.get(&patched.id)),
        Err(Error::NotFound)
    ));
}

#[test]
fn service_validation_failures_never_reach_storage() {
    let storage = Memory::default();
    let engine = ServiceEngine::<RejectingCats, _>::new(storage.clone());
    let rejected_create = || CreateCat {
        policy: TestWritePolicy::Reject,
        ..cat(2, "Mochi")
    };
    assert!(matches!(
        ready(engine.create(rejected_create())),
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        ready(engine.update(CatId(1), name("Mochi"))),
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        ready(engine.patch(CatId(1), Patch::Set(name("Mochi")))),
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        ready(engine.create_many(vec![cat(1, "Miso"), rejected_create()])),
        Err(Error::InvalidBatch { index: 1, .. })
    ));
    assert!(matches!(
        ready(engine.update_many(vec![(CatId(1), name("Mochi"))])),
        Err(Error::InvalidBatch { index: 0, .. })
    ));
    assert!(matches!(
        ready(engine.patch_many(vec![(CatId(1), Patch::Set(name("Mochi")))])),
        Err(Error::InvalidBatch { index: 0, .. })
    ));
    assert_eq!(storage.writes.load(Ordering::Relaxed), 0);
    assert_eq!(storage.batches.load(Ordering::Relaxed), 0);
}

#[test]
fn native_batches_preserve_partial_outcomes_and_input_order() {
    let storage = Memory::default();
    let engine = ServiceEngine::<Cats, _>::new(storage.clone());
    let created = ready(engine.create_many(vec![
        cat(1, "Mochi"),
        cat(1, "Impostor Mochi"),
        cat(2, "Miso"),
    ]))
    .expect("batch");
    assert!(matches!(
        created.as_slice(),
        [Ok(_), Err(Error::AlreadyExists), Ok(_)]
    ));
    let updated = ready(engine.update_many(vec![
        (CatId(2), name("Professor Miso")),
        (CatId(99), name("Ghost Cat")),
    ]))
    .expect("batch");
    assert!(
        matches!(updated.as_slice(), [Ok(record), Err(Error::NotFound)] if record.data.name.as_str() == "Professor Miso")
    );
    let patched = ready(engine.patch_many(vec![(CatId(1), Patch::Set(name("Captain Mochi")))]))
        .expect("batch");
    assert!(
        matches!(patched.as_slice(), [Ok(record)] if record.data.name.as_str() == "Captain Mochi")
    );
    let found = ready(engine.get_many(vec![CatId(2), CatId(99), CatId(2)])).expect("batch");
    assert!(
        matches!(found.as_slice(), [Ok(first), Err(Error::NotFound), Ok(last)] if first == last)
    );
    let removed = ready(engine.remove_many(vec![CatId(2), CatId(2)])).expect("batch");
    assert!(matches!(removed.as_slice(), [Ok(_), Err(Error::NotFound)]));
    assert_eq!(storage.writes.load(Ordering::Relaxed), 0);
    assert_eq!(storage.batches.load(Ordering::Relaxed), 4);
}

#[test]
fn typed_queries_continue_without_repeating_the_previous_page() {
    let engine = ServiceEngine::<Cats, _>::new(Memory::default());
    ready(engine.create_many(vec![cat(1, "Mochi"), cat(2, "Miso")])).expect("batch");
    let first = ready(engine.find(Query {
        filter: Some(7),
        order: (),
        limit: NonZeroUsize::MIN,
        after: None,
    }))
    .expect("first page");
    let second = ready(engine.find(Query {
        filter: Some(7),
        order: (),
        limit: NonZeroUsize::MIN,
        after: first.next,
    }))
    .expect("second page");
    assert!(matches!(first.items.as_slice(), [record] if record.id == CatId(1)));
    assert!(matches!(second.items.as_slice(), [record] if record.id == CatId(2)));
    assert_eq!(second.next, None);
}
