use super::*;
use firehawk::{
    AtomicError, AtomicResult, AtomicStorage, Existing, Mutation, PatchCheck, Policy, PolicyError,
    RemoveCheck, StateRequirement, UpdateCheck,
};

#[derive(Clone, Copy)]
enum Identity {
    Guest,
    Staff { cafe_id: u64 },
    BackgroundJob { cafe_id: u64 },
}

impl Identity {
    const fn cafe(self) -> std::result::Result<u64, PolicyError> {
        match self {
            Self::Guest => Err(PolicyError::Forbidden),
            Self::Staff { cafe_id } | Self::BackgroundJob { cafe_id } => Ok(cafe_id),
        }
    }
}

enum ConcurrentWrite {
    Patch(Memory),
    Recreate(Memory),
}

#[derive(Default)]
struct CafePolicy {
    concurrent_writer: Option<ConcurrentWrite>,
    patch_batch_size: AtomicUsize,
}

type PolicyResult<T = ()> = std::result::Result<T, PolicyError>;
type CatQuery = firehawk::ServiceQuery<Cats>;

impl Policy<Cats> for CafePolicy {
    type Context = Identity;
    const UPDATE_STATE: StateRequirement = StateRequirement::Existing;
    const PATCH_STATE: StateRequirement = StateRequirement::Existing;
    const REMOVE_STATE: StateRequirement = StateRequirement::Existing;

    fn before_get(
        &self,
        identity: &Identity,
        _: &[&CatId],
    ) -> impl Future<Output = PolicyResult> + Send {
        immediate(identity.cafe().map(|_| ()))
    }

    fn before_find(
        &self,
        identity: &Identity,
        mut query: CatQuery,
    ) -> impl Future<Output = PolicyResult<CatQuery>> + Send {
        immediate(identity.cafe().map(|cafe| {
            query.filter = Some(cafe);
            query
        }))
    }

    fn after_read(
        &self,
        identity: &Identity,
        records: &[&ServiceRecord<Cats>],
    ) -> impl Future<Output = PolicyResult> + Send {
        immediate(check_cafes(
            identity,
            records.iter().map(|record| record.data.cafe_id),
        ))
    }

    fn before_create(
        &self,
        identity: &Identity,
        inputs: &[&CreateCat],
    ) -> impl Future<Output = PolicyResult> + Send {
        immediate(check_cafes(
            identity,
            inputs.iter().map(|input| input.data.cafe_id),
        ))
    }

    fn before_update(
        &self,
        identity: &Identity,
        inputs: &[UpdateCheck<'_, Cats>],
    ) -> impl Future<Output = PolicyResult> + Send {
        immediate(check_existing(identity, inputs))
    }

    async fn before_patch(
        &self,
        identity: &Identity,
        inputs: &[PatchCheck<'_, Cats>],
    ) -> std::result::Result<(), PolicyError> {
        self.patch_batch_size.store(inputs.len(), Ordering::Relaxed);
        check_existing(identity, inputs)?;
        if let Some(change) = &self.concurrent_writer {
            let storage = match change {
                ConcurrentWrite::Patch(storage) | ConcurrentWrite::Recreate(storage) => storage,
            };
            let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
            let request = engine.with_context(&());
            for input in inputs {
                match change {
                    ConcurrentWrite::Patch(_) => {
                        request
                            .patch(input.target.id, Patch::Set(name("Concurrent cat")))
                            .await
                            .map_err(|error| PolicyError::Failed(Arc::new(error)))?;
                    }
                    ConcurrentWrite::Recreate(_) => {
                        let removed = request
                            .remove(input.target.id)
                            .await
                            .map_err(|error| PolicyError::Failed(Arc::new(error)))?;
                        request
                            .create(CreateCat {
                                id: removed.id,
                                data: removed.data,
                            })
                            .await
                            .map_err(|error| PolicyError::Failed(Arc::new(error)))?;
                    }
                }
            }
        }
        Ok(())
    }

    fn before_remove(
        &self,
        identity: &Identity,
        inputs: &[RemoveCheck<'_, Cats>],
    ) -> impl Future<Output = PolicyResult> + Send {
        immediate(check_existing(identity, inputs))
    }

    fn before_atomic(
        &self,
        identity: &Identity,
        _: &[Mutation<Cats>],
    ) -> impl Future<Output = PolicyResult> + Send {
        immediate(identity.cafe().map(|_| ()))
    }
}

fn check_cafes(identity: &Identity, cafes: impl IntoIterator<Item = u64>) -> PolicyResult {
    let cafe = identity.cafe()?;
    if cafes.into_iter().all(|record_cafe| record_cafe == cafe) {
        Ok(())
    } else {
        Err(PolicyError::Forbidden)
    }
}

fn check_existing<I>(
    identity: &Identity,
    checks: &[firehawk::WriteCheck<'_, Cats, I>],
) -> std::result::Result<(), PolicyError> {
    let cafe = identity.cafe()?;
    if checks.iter().all(
        |check| matches!(check.existing, Existing::Record(record) if record.data.cafe_id == cafe),
    ) {
        Ok(())
    } else {
        Err(PolicyError::Forbidden)
    }
}

impl Memory {
    fn atomic_batch(
        &self,
        mutations: Vec<Mutation<Cats>>,
    ) -> AtomicResult<ServiceReceipt<Cats>, io::Error> {
        let mut records = self
            .records()
            .map_err(|error| AtomicError::Aborted { index: None, error })?;
        let mut candidate = records.clone();
        let mut receipts = Vec::new();
        for (index, mutation) in mutations.into_iter().enumerate() {
            let result = match mutation {
                Mutation::Create(input) => insert_record(&mut candidate, input),
                Mutation::Update { target, input } => {
                    patch_record(&mut candidate, &target, Patch::Set(input))
                }
                Mutation::Patch { target, input } => patch_record(&mut candidate, &target, input),
                Mutation::Remove(target) => remove_record(&mut candidate, &target),
            };
            receipts.push(
                result
                    .map(Into::into)
                    .map_err(|error| AtomicError::Aborted {
                        index: Some(index),
                        error,
                    })?,
            );
        }
        *records = candidate;
        drop(records);
        self.batches.fetch_add(1, Ordering::Relaxed);
        Ok(receipts)
    }
}

impl AtomicStorage<Cats> for Memory {
    fn atomic(
        &self,
        mutations: Vec<Mutation<Cats>>,
    ) -> impl Future<Output = AtomicResult<ServiceReceipt<Cats>, io::Error>> + Send {
        immediate(self.atomic_batch(mutations))
    }
}

struct DenyAll;
impl Policy<Cats> for DenyAll {
    type Context = Identity;
}

#[test]
fn unspecified_operations_deny_every_identity_without_storage_access() {
    let storage = Memory::default();
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), DenyAll);
    for identity in [
        Identity::Guest,
        Identity::Staff { cafe_id: 7 },
        Identity::BackgroundJob { cafe_id: 7 },
    ] {
        let request = engine.with_context(&identity);
        assert!(matches!(
            ready(request.get(&CatId(1))),
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            ready(request.get_many(vec![CatId(1)])),
            Err(BatchError::Rejected {
                error: Error::Forbidden,
                ..
            })
        ));
        assert!(matches!(
            ready(request.find(Query {
                filter: None,
                order: (),
                limit: NonZeroUsize::MIN,
                after: None
            })),
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            ready(request.create(cat(1, "Mochi"))),
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            ready(request.create_many(vec![cat(1, "Mochi")])),
            Err(BatchError::Rejected {
                error: Error::Forbidden,
                ..
            })
        ));
        assert!(matches!(
            ready(request.update(CatId(1), name("Miso"))),
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            ready(request.patch(CatId(1), Patch::Unchanged)),
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            ready(request.remove(CatId(1))),
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            ready(request.update_many(vec![(CatId(1), name("Miso"))])),
            Err(BatchError::Rejected {
                error: Error::Forbidden,
                ..
            })
        ));
        assert!(matches!(
            ready(request.patch_many(vec![(CatId(1), Patch::Unchanged)])),
            Err(BatchError::Rejected {
                error: Error::Forbidden,
                ..
            })
        ));
        assert!(matches!(
            ready(request.remove_many(vec![CatId(1)])),
            Err(BatchError::Rejected {
                error: Error::Forbidden,
                ..
            })
        ));
        assert!(matches!(
            ready(request.atomic(vec![Mutation::Create(cat(1, "Mochi"))])),
            Err(AtomicError::Aborted {
                error: Error::Forbidden,
                ..
            })
        ));
    }
    assert_eq!(storage.reads.load(Ordering::Relaxed), 0);
    assert_eq!(storage.writes.load(Ordering::Relaxed), 0);
    assert_eq!(storage.batches.load(Ordering::Relaxed), 0);
}

#[test]
fn policies_scope_queries_and_reject_cross_cafe_reads_and_writes() {
    let storage = Memory::default();
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), CafePolicy::default());
    let identity = Identity::Staff { cafe_id: 7 };
    let request = engine.with_context(&identity);
    ready(request.create(cat(1, "Mochi"))).expect("create");
    let other = CreateCat {
        data: Cat {
            cafe_id: 8,
            name: name("Nori"),
        },
        id: CatId(2),
    };
    let seed = ServiceEngine::<Cats, _, _>::new(storage, AllowAll);
    ready(seed.with_context(&()).create(other)).expect("seed other cafe");
    let page = ready(request.find(Query {
        filter: Some(8),
        order: (),
        limit: NonZeroUsize::MIN,
        after: None,
    }))
    .expect("scoped page");
    assert!(matches!(page.items.as_slice(), [record] if record.id == CatId(1)));
    assert!(matches!(
        ready(request.get(&CatId(2))),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        ready(request.get_many(vec![CatId(1), CatId(2)])),
        Err(BatchError::Rejected {
            error: Error::Forbidden,
            ..
        })
    ));
    assert!(matches!(
        ready(request.patch_many(vec![
            (CatId(1), Patch::Set(name("Allowed"))),
            (CatId(2), Patch::Set(name("Denied")))
        ])),
        Err(BatchError::Rejected {
            error: Error::Forbidden,
            ..
        })
    ));
    assert_eq!(
        ready(request.get(&CatId(1))).expect("unchanged").data.name,
        name("Mochi")
    );
    let background = Identity::BackgroundJob { cafe_id: 7 };
    assert!(matches!(
        ready(engine.with_context(&background).remove(CatId(2))),
        Err(Error::Forbidden)
    ));
    ready(request.atomic(vec![Mutation::Patch {
        target: CatId(1).into(),
        input: Patch::Set(name("Captain Mochi")),
    }]))
    .expect("authorised atomic patch");
    assert_eq!(
        ready(request.get(&CatId(1))).expect("patched").data.name,
        name("Captain Mochi")
    );
}

#[test]
fn state_checks_guard_single_bulk_and_atomic_writes_without_retry() {
    let storage = Memory::default();
    let seed = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    ready(
        seed.with_context(&())
            .create_many(vec![cat(1, "Mochi"), cat(2, "Miso")]),
    )
    .expect("seed");
    let engine = ServiceEngine::<Cats, _, _>::new(
        storage.clone(),
        CafePolicy {
            concurrent_writer: Some(ConcurrentWrite::Patch(storage.clone())),
            ..CafePolicy::default()
        },
    );
    let identity = Identity::Staff { cafe_id: 7 };
    let request = engine.with_context(&identity);
    assert!(matches!(
        ready(request.patch(CatId(1), Patch::Set(name("Stale cat")))),
        Err(Error::Conflict { .. })
    ));
    let reads = storage.reads.load(Ordering::Relaxed);
    let results = ready(request.patch_many(vec![
        (CatId(1), Patch::Unchanged),
        (CatId(2), Patch::Unchanged),
    ]))
    .expect("native batch");
    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(Error::Conflict { .. })))
    );
    assert_eq!(
        storage.reads.load(Ordering::Relaxed),
        reads.checked_add(1).expect("read count")
    );
    assert!(matches!(
        ready(request.atomic(vec![
            Mutation::Create(cat(3, "Nori")),
            Mutation::Patch {
                target: CatId(1).into(),
                input: Patch::Unchanged
            }
        ])),
        Err(AtomicError::Aborted {
            error: Error::Conflict { .. },
            ..
        })
    ));
    assert!(matches!(
        ready(seed.with_context(&()).get(&CatId(3))),
        Err(Error::NotFound)
    ));
    assert_eq!(
        ready(request.get(&CatId(1)))
            .expect("concurrent value")
            .data
            .name,
        name("Concurrent cat")
    );
}

#[test]
fn state_checks_reject_recreated_records_even_when_the_revision_matches() {
    let storage = Memory::default();
    let seed = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    let created = ready(seed.with_context(&()).create(cat(1, "Mochi"))).expect("seed");
    let engine = ServiceEngine::<Cats, _, _>::new(
        storage.clone(),
        CafePolicy {
            concurrent_writer: Some(ConcurrentWrite::Recreate(storage)),
            ..CafePolicy::default()
        },
    );
    let identity = Identity::Staff { cafe_id: 7 };
    assert!(matches!(
        ready(
            engine
                .with_context(&identity)
                .patch(created.id, Patch::Set(name("Stale cat")))
        ),
        Err(Error::Conflict { .. })
    ));
    let replacement = ready(seed.with_context(&()).get(&created.id)).expect("replacement");
    assert_eq!(replacement.metadata.revision, created.metadata.revision);
    assert_ne!(
        replacement.metadata.incarnation,
        created.metadata.incarnation
    );
    assert_eq!(replacement.data.name, created.data.name);
}

#[test]
fn interrupted_reads_cannot_expose_unapproved_recovery_candidates() {
    let storage = Memory {
        lose_acknowledgement_at: Some(1),
        ..Memory::default()
    };
    let seed = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    ready(seed.with_context(&()).create(cat(1, "Mochi"))).expect("seed");
    ready(seed.with_context(&()).create(CreateCat {
        id: CatId(2),
        data: Cat {
            cafe_id: 8,
            name: name("Nori"),
        },
    }))
    .expect("seed other cafe");
    let engine = ServiceEngine::<Cats, _, _>::new(storage, CafePolicy::default());
    let identity = Identity::Staff { cafe_id: 7 };
    assert!(matches!(
        ready(
            engine
                .with_context(&identity)
                .get_many(vec![CatId(1), CatId(2)])
        ),
        Err(BatchError::Rejected {
            error: Error::Forbidden,
            ..
        })
    ));
}

#[test]
fn preflight_preserves_conditions_and_rejects_ambiguous_atomic_state() {
    let storage = Memory::default();
    let seed = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    let created = ready(seed.with_context(&()).create(cat(1, "Mochi"))).expect("seed");
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), CafePolicy::default());
    let identity = Identity::Staff { cafe_id: 7 };
    let request = engine.with_context(&identity);
    let future_revision = created.metadata.revision.checked_next().expect("next");
    assert!(
        matches!(ready(request.patch_many(vec![(WriteTarget::at_revision(CatId(1), future_revision), Patch::Unchanged), (CatId(1).into(), Patch::Unchanged)])), Err(BatchError::Rejected { index: Some(0), error: Error::Conflict { expected } }) if expected == future_revision)
    );
    assert!(matches!(
        ready(request.atomic(vec![
            Mutation::Create(cat(2, "Miso")),
            Mutation::Patch {
                target: CatId(1).into(),
                input: Patch::Unchanged
            },
            Mutation::Remove(CatId(1).into())
        ])),
        Err(AtomicError::Aborted {
            index: Some(2),
            error: Error::Unsupported(_)
        })
    ));
    assert_eq!(storage.writes.load(Ordering::Relaxed), 1);
    assert_eq!(storage.batches.load(Ordering::Relaxed), 0);
}

#[test]
fn state_reads_authorise_records_before_exposing_conditions_or_partial_errors() {
    let storage = Memory::default();
    let seed = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    ready(seed.with_context(&()).create(cat(1, "Mochi"))).expect("seed");
    ready(seed.with_context(&()).create(CreateCat {
        id: CatId(2),
        data: Cat {
            cafe_id: 8,
            name: name("Nori"),
        },
    }))
    .expect("seed other cafe");
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), CafePolicy::default());
    let identity = Identity::Staff { cafe_id: 7 };
    let request = engine.with_context(&identity);
    let guessed_revision = Revision::INITIAL.checked_next().expect("next revision");
    assert!(matches!(
        ready(request.patch(
            WriteTarget::at_revision(CatId(2), guessed_revision),
            Patch::Unchanged
        )),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        ready(request.patch_many(vec![
            (CatId(2), Patch::Unchanged),
            (CatId(99), Patch::Unchanged)
        ])),
        Err(BatchError::Rejected {
            error: Error::Forbidden,
            ..
        })
    ));
    assert!(matches!(
        ready(request.atomic(vec![Mutation::Patch {
            target: WriteTarget::at_revision(CatId(2), guessed_revision),
            input: Patch::Unchanged
        }])),
        Err(AtomicError::Aborted {
            error: Error::Forbidden,
            ..
        })
    ));
    let interrupted = Memory {
        lose_acknowledgement_at: Some(1),
        ..storage.clone()
    };
    let interrupted = ServiceEngine::<Cats, _, _>::new(interrupted, CafePolicy::default());
    assert!(matches!(
        ready(interrupted.with_context(&identity).patch_many(vec![
            (CatId(1), Patch::Unchanged),
            (CatId(2), Patch::Unchanged)
        ])),
        Err(BatchError::Rejected {
            error: Error::Forbidden,
            ..
        })
    ));
    assert_eq!(storage.writes.load(Ordering::Relaxed), 2);
    assert_eq!(storage.batches.load(Ordering::Relaxed), 0);
}

struct Rename;

struct RenameInput {
    target: WriteTarget<CatId>,
    name: NonEmptyString,
}

impl firehawk::UpdateMethod<Cats> for Rename {
    const NAME: &'static str = "rename";
    type Input = RenameInput;
    type Rejection = ();

    fn target(input: &RenameInput) -> WriteTarget<CatId> {
        input.target.clone()
    }

    fn transform(
        input: RenameInput,
        record: &ServiceRecord<Cats>,
    ) -> std::result::Result<NonEmptyString, ()> {
        if input.name == record.data.name {
            Err(())
        } else {
            Ok(input.name)
        }
    }
}

impl firehawk::MethodPolicy<Cats, Rename> for AllowAll {}

impl firehawk::MethodPolicy<Cats, Rename> for CafePolicy {
    fn before_method(
        &self,
        identity: &Identity,
        _input: &RenameInput,
    ) -> impl Future<Output = PolicyResult> + Send {
        immediate(identity.cafe().map(|_| ()))
    }
}

#[test]
fn custom_methods_require_permission_and_use_one_authorised_read_and_guarded_write() {
    use firehawk::{ModifyOutcome, UpdateMethod};

    let storage = Memory::default();
    let seed = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    let record = ready(seed.with_context(&()).create(cat(1, "Mochi"))).expect("create");
    let target = WriteTarget::at_record(&record);
    assert!(matches!(
        ready(seed.with_context(&()).call::<Rename>(RenameInput {
            target: target.clone(),
            name: name("Miso")
        })),
        Err(Error::Forbidden)
    ));
    assert_eq!(storage.reads.load(Ordering::Relaxed), 0);
    assert_eq!(Rename::metadata().name, "rename");

    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), CafePolicy::default());
    let identity = Identity::Staff { cafe_id: 7 };
    let request = engine.with_context(&identity);
    let no_change = ready(request.call::<Rename>(RenameInput {
        target: target.clone(),
        name: name("Mochi"),
    }))
    .expect("rejection");
    assert!(
        matches!(no_change, ModifyOutcome::Rejected { record: ref unchanged, reason: () } if *unchanged == record)
    );
    assert_eq!(storage.reads.load(Ordering::Relaxed), 1);
    assert_eq!(storage.writes.load(Ordering::Relaxed), 1);

    let changed = ready(request.call::<Rename>(RenameInput {
        target: target.clone(),
        name: name("Miso"),
    }))
    .expect("rename");
    assert!(
        matches!(changed, ModifyOutcome::Updated(ref current) if current.data.name == name("Miso") && current.metadata.revision.get() == 2)
    );
    assert_eq!(storage.reads.load(Ordering::Relaxed), 2);
    assert_eq!(storage.writes.load(Ordering::Relaxed), 2);
    assert!(matches!(
        ready(request.call::<Rename>(RenameInput {
            target: target.clone(),
            name: name("Miso")
        })),
        Err(Error::Conflict {
            expected: Revision::INITIAL
        })
    ));
    let intruder = Identity::Staff { cafe_id: 8 };
    assert!(matches!(
        ready(engine.with_context(&intruder).call::<Rename>(RenameInput {
            target,
            name: name("Nori")
        })),
        Err(Error::Forbidden)
    ));
    assert_eq!(storage.writes.load(Ordering::Relaxed), 2);
}

#[test]
fn modify_guards_the_transformed_snapshot_even_when_id_is_reused() {
    let storage = Memory::default();
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), CafePolicy::default());
    let identity = Identity::Staff { cafe_id: 7 };
    let request = engine.with_context(&identity);
    let original = ready(request.create(cat(1, "Mochi"))).expect("create");
    let result = ready(request.modify(WriteTarget::at_record(&original), |record| {
        let mut records = storage.records().expect("lock");
        remove_record(&mut records, &WriteTarget::at_record(record)).expect("remove");
        insert_record(&mut records, cat(1, "Replacement")).expect("recreate");
        Ok::<_, ()>(name("Modified"))
    }));
    assert!(matches!(
        result,
        Err(Error::Conflict {
            expected: Revision::INITIAL
        })
    ));
    assert_eq!(storage.reads.load(Ordering::Relaxed), 1);
    let replacement = ready(request.get(&original.id)).expect("replacement");
    assert_eq!(replacement.data.name, name("Replacement"));
    assert_eq!(replacement.metadata.revision, original.metadata.revision);
    assert_ne!(
        replacement.metadata.incarnation,
        original.metadata.incarnation
    );
}

struct ReadOnly;

impl Policy<Cats> for ReadOnly {
    type Context = ();
    fn before_get(&self, (): &(), _: &[&CatId]) -> impl Future<Output = PolicyResult> + Send {
        immediate(Ok(()))
    }
}

impl firehawk::MethodPolicy<Cats, Rename> for ReadOnly {
    fn before_method(&self, (): &(), _: &RenameInput) -> impl Future<Output = PolicyResult> + Send {
        immediate(Ok(()))
    }
}

#[test]
fn custom_method_permission_does_not_bypass_update_policy() {
    let storage = Memory::default();
    let seed = ServiceEngine::<Cats, _, _>::new(storage.clone(), AllowAll);
    let record = ready(seed.with_context(&()).create(cat(1, "Mochi"))).expect("create");
    let engine = ServiceEngine::<Cats, _, _>::new(storage.clone(), ReadOnly);
    let request = engine.with_context(&());
    assert!(matches!(
        ready(request.call::<Rename>(RenameInput {
            target: WriteTarget::at_record(&record),
            name: name("Miso")
        })),
        Err(Error::Forbidden)
    ));
    assert_eq!(storage.reads.load(Ordering::Relaxed), 1);
    assert_eq!(storage.writes.load(Ordering::Relaxed), 1);
}
