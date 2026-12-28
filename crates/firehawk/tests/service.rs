mod support;

use support::{AllowAll, ready};

use std::{
    collections::{BTreeMap, btree_map::Entry},
    future::{Future, ready as immediate},
    io,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    time::SystemTime,
};

use firehawk::{
    BatchError, BatchOutcome, BatchResult, CreateManyStorage, CreateStorage, Error, Incarnation,
    Metadata, NonEmptyString, Page, Patch, PatchManyStorage, PatchStorage, Query, Record,
    RemoveManyStorage, RemoveStorage, Revision, Service, ServiceEngine, ServicePage,
    ServiceReceipt, ServiceRecord, Storage, UpdateManyStorage, UpdateStorage, WriteTarget,
};

struct Cats;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct CatId(u64);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Cat {
    cafe_id: u64,
    name: NonEmptyString,
}

struct CreateCat {
    id: CatId,
    data: Cat,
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

type Records = BTreeMap<CatId, ServiceRecord<Cats>>;
type Result<T, E = Error<io::Error>> = std::result::Result<T, E>;

#[derive(Clone, Default)]
struct Memory {
    records: Arc<Mutex<Records>>,
    reads: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
    batches: Arc<AtomicUsize>,
    lose_acknowledgement_at: Option<usize>,
}

impl Memory {
    fn records(&self) -> Result<MutexGuard<'_, Records>> {
        self.records
            .lock()
            .map_err(|_| Error::Storage(io::Error::other("poisoned fixture")))
    }

    fn batch<I, T>(
        &self,
        inputs: Vec<I>,
        mut operation: impl FnMut(&mut Records, I) -> Result<T>,
    ) -> BatchResult<T, io::Error> {
        let mut records = self.records().map_err(|error| BatchError::Interrupted {
            error,
            outcomes: inputs.iter().map(|_| BatchOutcome::NotAttempted).collect(),
        })?;
        let mut results = Vec::with_capacity(inputs.len());
        let mut inputs = inputs.into_iter().enumerate();
        while let Some((index, input)) = inputs.next() {
            let result = operation(&mut records, input);
            if self.lose_acknowledgement_at == Some(index) {
                drop(records);
                let mut outcomes: Vec<_> = results
                    .into_iter()
                    .map(|result| match result {
                        Ok(value) => BatchOutcome::Succeeded(value),
                        Err(error) => BatchOutcome::Failed(error),
                    })
                    .collect();
                outcomes.push(BatchOutcome::Unknown {
                    candidate: result.ok(),
                });
                outcomes.extend(inputs.map(|_| BatchOutcome::NotAttempted));
                return Err(BatchError::Interrupted {
                    error: Error::Storage(io::Error::other("lost batch acknowledgement")),
                    outcomes,
                });
            }
            results.push(result);
        }
        drop(records);
        Ok(results)
    }
}

impl Storage<Cats> for Memory {
    type Error = io::Error;

    fn get(&self, id: &CatId) -> impl Future<Output = Result<Option<ServiceRecord<Cats>>>> + Send {
        self.reads.fetch_add(1, Ordering::Relaxed);
        immediate(self.records().map(|records| records.get(id).cloned()))
    }

    fn get_many(
        &self,
        ids: Vec<CatId>,
    ) -> impl Future<Output = BatchResult<ServiceRecord<Cats>, io::Error>> + Send {
        self.reads.fetch_add(1, Ordering::Relaxed);
        immediate(self.batch(ids, |records, id| {
            records.get(&id).cloned().ok_or(Error::NotFound)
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
                    incarnation: Incarnation::generate(),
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
    target: &WriteTarget<CatId>,
    patch: Patch<NonEmptyString>,
) -> Result<ServiceRecord<Cats>> {
    let record = records
        .get_mut(&target.id)
        .ok_or_else(|| missing_target(target))?;
    check_revision(target, record.metadata)?;
    let revision = record
        .metadata
        .revision
        .checked_next()
        .ok_or(Error::RevisionExhausted)?;
    if let Patch::Set(name) = patch {
        record.data.name = name;
    }
    record.metadata.revision = revision;
    Ok(record.clone())
}

fn check_revision(target: &WriteTarget<CatId>, actual: Metadata) -> Result<()> {
    match target.expected_revision() {
        Some(expected)
            if expected != actual.revision
                || target
                    .expected_incarnation()
                    .is_some_and(|incarnation| incarnation != actual.incarnation) =>
        {
            Err(Error::Conflict { expected })
        }
        _ => Ok(()),
    }
}

fn missing_target(target: &WriteTarget<CatId>) -> Error<io::Error> {
    target
        .expected_revision()
        .map_or(Error::NotFound, |expected| Error::Conflict { expected })
}

fn remove_record(
    records: &mut Records,
    target: &WriteTarget<CatId>,
) -> Result<ServiceRecord<Cats>> {
    let record = records
        .get(&target.id)
        .ok_or_else(|| missing_target(target))?;
    check_revision(target, record.metadata)?;
    records.remove(&target.id).ok_or(Error::NotFound)
}

impl CreateStorage<Cats> for Memory {
    fn create(&self, input: CreateCat) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| insert_record(&mut records, input)),
        )
    }
}

impl CreateManyStorage<Cats> for Memory {
    fn create_many(
        &self,
        inputs: Vec<CreateCat>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.batch(inputs, |records, input| {
            insert_record(records, input).map(Into::into)
        }))
    }
}

impl UpdateStorage<Cats> for Memory {
    fn update(
        &self,
        target: WriteTarget<CatId>,
        input: NonEmptyString,
    ) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| patch_record(&mut records, &target, Patch::Set(input))),
        )
    }
}

impl UpdateManyStorage<Cats> for Memory {
    fn update_many(
        &self,
        inputs: Vec<(WriteTarget<CatId>, NonEmptyString)>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.batch(inputs, |records, (id, input)| {
            patch_record(records, &id, Patch::Set(input)).map(Into::into)
        }))
    }
}

impl PatchStorage<Cats> for Memory {
    fn patch(
        &self,
        target: WriteTarget<CatId>,
        input: Patch<NonEmptyString>,
    ) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| patch_record(&mut records, &target, input)),
        )
    }
}

impl PatchManyStorage<Cats> for Memory {
    fn patch_many(
        &self,
        inputs: Vec<(WriteTarget<CatId>, Patch<NonEmptyString>)>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.batch(inputs, |records, (id, input)| {
            patch_record(records, &id, input).map(Into::into)
        }))
    }
}

impl RemoveStorage<Cats> for Memory {
    fn remove(
        &self,
        target: WriteTarget<CatId>,
    ) -> impl Future<Output = Result<ServiceRecord<Cats>>> + Send {
        self.writes.fetch_add(1, Ordering::Relaxed);
        immediate(
            self.records()
                .and_then(|mut records| remove_record(&mut records, &target)),
        )
    }
}

impl RemoveManyStorage<Cats> for Memory {
    fn remove_many(
        &self,
        targets: Vec<WriteTarget<CatId>>,
    ) -> impl Future<Output = BatchResult<ServiceReceipt<Cats>, io::Error>> + Send {
        self.batches.fetch_add(1, Ordering::Relaxed);
        immediate(self.batch(targets, |records, target| {
            remove_record(records, &target).map(Into::into)
        }))
    }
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
    }
}

#[test]
fn mutations_preserve_immutable_fields_without_engine_reads() {
    let storage = Memory::default();
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    let engine = engine.with_context(&());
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
fn native_batches_preserve_partial_outcomes_and_input_order() {
    let storage = Memory::default();
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    let engine = engine.with_context(&());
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
        matches!(updated.as_slice(), [Ok(record), Err(Error::NotFound)] if record.id == CatId(2))
    );
    let patched = ready(engine.patch_many(vec![(CatId(1), Patch::Set(name("Captain Mochi")))]))
        .expect("batch");
    assert!(matches!(patched.as_slice(), [Ok(record)] if record.id == CatId(1)));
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
fn conditional_targets_are_preserved_for_native_batch_calls() {
    let engine = ServiceEngine::<Cats, _, _>::new(Memory::default(), AllowAll);
    let engine = engine.with_context(&());
    let created = ready(engine.create(cat(1, "Mochi"))).expect("create");
    let future_revision = created
        .metadata
        .revision
        .checked_next()
        .expect("next revision");
    let patched = ready(engine.patch_many(vec![(
        WriteTarget::at_revision(created.id, future_revision),
        Patch::Set(name("Stale Mochi")),
    )]))
    .expect("batch");
    assert!(
        matches!(patched.as_slice(), [Err(Error::Conflict { expected })] if *expected == future_revision)
    );
    let updated = ready(engine.update_many(vec![(
        WriteTarget::at_revision(created.id, created.metadata.revision),
        name("Captain Mochi"),
    )]))
    .expect("batch");
    assert!(matches!(updated.as_slice(), [Ok(record)] if record.id == created.id));
    let removed = ready(engine.remove_many(vec![
        WriteTarget::at_revision(created.id, created.metadata.revision),
        WriteTarget::at_revision(created.id, future_revision),
    ]))
    .expect("batch");
    assert!(
        matches!(removed.as_slice(), [Err(Error::Conflict { .. }), Ok(record)] if record.id == CatId(1))
    );
}

#[test]
fn interrupted_batches_retain_progress_and_distinguish_unknown_from_unattempted() {
    let storage = Memory {
        lose_acknowledgement_at: Some(2),
        ..Memory::default()
    };
    let engine = ServiceEngine::<Cats, _, _>::new(storage, AllowAll);
    let engine = engine.with_context(&());
    let failure = ready(engine.create_many(vec![
        cat(1, "Mochi"),
        cat(1, "Impostor Mochi"),
        cat(2, "Miso"),
        cat(3, "Nori"),
    ]))
    .expect_err("lost acknowledgement");
    assert!(std::error::Error::source(&failure).is_some());
    let outcomes = match failure {
        BatchError::Interrupted {
            error: Error::Storage(_),
            outcomes,
        } => Some(outcomes),
        _ => None,
    }
    .expect("interrupted storage batch");
    assert!(matches!(outcomes.as_slice(), [
        BatchOutcome::Succeeded(record),
        BatchOutcome::Failed(Error::AlreadyExists),
        BatchOutcome::Unknown { candidate: Some(receipt) },
        BatchOutcome::NotAttempted,
    ] if record.id == CatId(1) && receipt.id == CatId(2)));
    assert!(ready(engine.get(&CatId(2))).is_ok());
    assert!(matches!(ready(engine.get(&CatId(3))), Err(Error::NotFound)));
}

#[test]
fn typed_queries_continue_without_repeating_the_previous_page() {
    let engine = ServiceEngine::<Cats, _, _>::new(Memory::default(), AllowAll);
    let engine = engine.with_context(&());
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

#[path = "service/policy.rs"]
mod policies;
