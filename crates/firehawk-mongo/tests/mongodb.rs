#[path = "../../firehawk/tests/support/policy.rs"]
mod policy;
use policy::AllowAll;

use std::{error::Error as StdError, num::NonZeroUsize, time::SystemTime};

use firehawk::{
    AtomicError, BatchError, BatchOutcome, Error, Mutation, NonEmptyString, Patch, Query, Revision,
    Service, ServiceEngine, ServiceRecord, WriteTarget,
};
use firehawk_mongo::{MongoError, MongoQuery, MongoSchema, MongoStorage, MongoWriteSchema};
use futures_util::TryStreamExt;
use mongodb::{
    Client, Database, IndexModel,
    bson::{self, Bson, DateTime, Document, doc, oid::ObjectId},
    options::{ClientOptions, IndexOptions},
};
use serde::{Deserialize, Serialize};

type Result<T> = std::result::Result<T, Box<dyn StdError>>;

struct Cats;

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
struct CatId(NonEmptyString);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Cat {
    cafe_id: NonEmptyString,
    name: NonEmptyString,
    note: Option<NonEmptyString>,
}

#[derive(Serialize)]
struct UpdateCat {
    name: NonEmptyString,
    note: Option<NonEmptyString>,
}

#[derive(Default)]
struct PatchCat {
    name: Patch<NonEmptyString>,
    note: Patch<Option<NonEmptyString>>,
}

struct CafeFilter(NonEmptyString);

enum CatOrder {
    Id,
}

impl Service for Cats {
    type Id = CatId;
    type Data = Cat;
    type Create = Cat;
    type Update = UpdateCat;
    type Patch = PatchCat;
    type Filter = CafeFilter;
    type Order = CatOrder;
    type Cursor = CatId;
}

impl MongoWriteSchema for Cats {
    const MUTABLE_FIELDS: &'static [&'static str] = &["name", "note"];

    fn create_data(input: Cat) -> Cat {
        input
    }

    fn update_fields(input: UpdateCat) -> std::result::Result<Document, MongoError> {
        bson::to_document(&input).map_err(MongoError::from)
    }

    fn patch_fields(input: PatchCat) -> std::result::Result<Document, MongoError> {
        let mut fields = Document::new();
        if let Patch::Set(name) = input.name {
            fields.insert("name", name.as_str());
        }
        if let Patch::Set(note) = input.note {
            fields.insert(
                "note",
                note.map_or(Bson::Null, |note| Bson::String(note.into_string())),
            );
        }
        Ok(fields)
    }
}

fn cat(name: &str) -> Result<Cat> {
    Ok(Cat {
        cafe_id: NonEmptyString::new("purr-and-pour")?,
        name: NonEmptyString::new(name)?,
        note: None,
    })
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn mutations_generate_ids_and_preserve_framework_and_immutable_fields() -> Result<()> {
    let database = database().await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let created = engine.create(cat("Mochi")?).await?;
    assert_eq!(
        uuid::Uuid::parse_str(created.id.0.as_str())?.get_version_num(),
        7
    );
    assert_eq!(created.metadata.revision, Revision::INITIAL);
    assert_eq!(engine.get(&created.id).await?, created);
    let changed = engine
        .patch(
            created.id.clone(),
            PatchCat {
                name: Patch::Set(NonEmptyString::new("Captain Mochi")?),
                note: Patch::Set(Some(NonEmptyString::new("Sleeping by the window")?)),
            },
        )
        .await?;
    let cleared = engine
        .patch(
            WriteTarget::at_revision(created.id.clone(), changed.metadata.revision),
            PatchCat {
                note: Patch::Set(None),
                ..PatchCat::default()
            },
        )
        .await?;
    assert_eq!(cleared.data.name, changed.data.name);
    assert_eq!(cleared.data.note, None);
    let replaced = engine
        .update(
            WriteTarget::at_revision(created.id.clone(), cleared.metadata.revision),
            UpdateCat {
                name: NonEmptyString::new("Professor Mochi")?,
                note: None,
            },
        )
        .await?;
    assert_eq!(replaced.id, created.id);
    assert_eq!(replaced.data.cafe_id, created.data.cafe_id);
    assert_eq!(replaced.metadata.created_at, created.metadata.created_at);
    assert!(replaced.metadata.updated_at >= created.metadata.updated_at);
    assert_eq!(replaced.metadata.revision.get(), 4);
    assert_eq!(replaced.data.note, None);
    let noop = engine
        .patch(replaced.id.clone(), PatchCat::default())
        .await?;
    assert_eq!(noop.data, replaced.data);
    assert_eq!(noop.metadata.revision.get(), 5);
    let deleted = engine
        .remove(WriteTarget::at_revision(
            noop.id.clone(),
            noop.metadata.revision,
        ))
        .await?;
    assert_eq!(deleted, noop);
    assert!(matches!(
        engine.get(&created.id).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        engine.remove(created.id).await,
        Err(Error::NotFound)
    ));
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn concurrent_revision_conditions_allow_only_one_writer_and_reject_stale_deletes()
-> Result<()> {
    let database = database().await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let created = engine.create(cat("Mochi")?).await?;
    let target = WriteTarget::at_revision(created.id.clone(), created.metadata.revision);
    let (first, second) = tokio::join!(
        engine.patch(
            target.clone(),
            PatchCat {
                name: Patch::Set(NonEmptyString::new("Sir Mochi")?),
                ..PatchCat::default()
            }
        ),
        engine.patch(
            target.clone(),
            PatchCat {
                name: Patch::Set(NonEmptyString::new("Captain Mochi")?),
                ..PatchCat::default()
            }
        ),
    );
    assert!(matches!(
        (&first, &second),
        (Ok(_), Err(Error::Conflict { .. })) | (Err(Error::Conflict { .. }), Ok(_))
    ));
    assert!(matches!(
        engine
            .update(
                target.clone(),
                UpdateCat {
                    name: NonEmptyString::new("Stale Mochi")?,
                    note: None
                }
            )
            .await,
        Err(Error::Conflict { .. })
    ));
    assert!(matches!(
        engine.remove(target).await,
        Err(Error::Conflict { .. })
    ));
    assert_eq!(engine.get(&created.id).await?.metadata.revision.get(), 2);
    assert!(matches!(
        engine
            .remove(WriteTarget::at_revision(id("missing")?, Revision::INITIAL))
            .await,
        Err(Error::Conflict { .. })
    ));
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn native_batch_creates_keep_successes_and_duplicate_constraint_failures_in_order()
-> Result<()> {
    let database = database().await?;
    database
        .collection::<Document>(Cats::COLLECTION)
        .create_index(
            IndexModel::builder()
                .keys(doc! { "data.name": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    engine.create(cat("Mochi")?).await?;
    let results = engine
        .create_many(vec![cat("Miso")?, cat("Mochi")?, cat("Nori")?])
        .await?;
    assert!(
        matches!(results.as_slice(), [Ok(first), Err(Error::AlreadyExists), Ok(last)]
        if first.id != last.id)
    );
    let ids = results
        .iter()
        .filter_map(|result| result.as_ref().ok().map(|receipt| receipt.id.clone()))
        .collect();
    let stored = engine.get_many(ids).await?;
    assert!(
        matches!(stored.as_slice(), [Ok(first), Ok(last)] if first.data.name.as_str() == "Miso" && last.data.name.as_str() == "Nori")
    );
    assert!(matches!(
        engine.create(cat("Mochi")?).await,
        Err(Error::AlreadyExists)
    ));
    assert!(engine.create_many(Vec::new()).await?.is_empty());
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn revision_exhaustion_cannot_modify_or_wrap_a_record() -> Result<()> {
    let database = database().await?;
    let mut document = stored_cat("exhausted", "purr-and-pour", "Mochi");
    document
        .get_document_mut("_meta")?
        .insert("revision", i64::MAX);
    database
        .collection::<Document>(Cats::COLLECTION)
        .insert_one(document)
        .await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let original = engine.get(&id("exhausted")?).await?;
    assert!(matches!(
        engine.patch(original.id.clone(), PatchCat::default()).await,
        Err(Error::RevisionExhausted)
    ));
    assert!(matches!(
        engine
            .patch(
                WriteTarget::at_revision(original.id.clone(), original.metadata.revision),
                PatchCat::default()
            )
            .await,
        Err(Error::RevisionExhausted)
    ));
    assert_eq!(engine.get(&original.id).await?, original);
    let bulk = engine
        .patch_many(vec![(original.id.clone(), PatchCat::default())])
        .await?;
    assert!(matches!(bulk.as_slice(), [Err(Error::RevisionExhausted)]));
    let atomic = engine
        .atomic(vec![Mutation::Patch {
            target: original.id.clone().into(),
            input: PatchCat::default(),
        }])
        .await;
    assert!(matches!(
        atomic,
        Err(AtomicError::Aborted {
            index: Some(0),
            error: Error::RevisionExhausted
        })
    ));
    assert_eq!(engine.get(&original.id).await?, original);
    database.drop().await?;
    Ok(())
}

impl MongoSchema for Cats {
    const COLLECTION: &'static str = "cats";

    fn query(
        filter: CafeFilter,
        order: CatOrder,
        after: Option<CatId>,
    ) -> std::result::Result<MongoQuery, MongoError> {
        let mut filter = doc! { "data.cafe_id": filter.0.as_str() };
        if let Some(after) = after {
            filter.insert("_id", doc! { "$gt": after.0.as_str() });
        }
        let sort = match order {
            CatOrder::Id => doc! { "_id": 1 },
        };
        Ok(MongoQuery { filter, sort })
    }

    fn cursor(record: &ServiceRecord<Self>) -> CatId {
        record.id.clone()
    }

    fn indexes() -> Vec<IndexModel> {
        vec![
            IndexModel::builder()
                .keys(doc! {
                    "data.cafe_id": 1, "_meta.updated_at": 1, "_id": 1,
                })
                .build(),
        ]
    }
}

async fn database() -> Result<Database> {
    named_database("firehawk-integration").await
}

async fn named_database(app_name: &str) -> Result<Database> {
    let uri = std::env::var("FIREHAWK_MONGODB_URI")?;
    let mut options = ClientOptions::parse(uri).await?;
    options.app_name = Some(app_name.into());
    let client = Client::with_options(options)?;
    Ok(client.database(&format!("firehawk_test_{}", ObjectId::new().to_hex())))
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn native_bulk_mutations_return_receipts_and_preserve_per_item_failures() -> Result<()> {
    let database = database().await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let mochi = engine.create(cat("Mochi")?).await?;
    let miso = engine.create(cat("Miso")?).await?;
    let updated = engine
        .update_many(vec![
            (
                mochi.id.clone(),
                UpdateCat {
                    name: NonEmptyString::new("Captain Mochi")?,
                    note: None,
                },
            ),
            (
                id("missing")?,
                UpdateCat {
                    name: NonEmptyString::new("Ghost Cat")?,
                    note: None,
                },
            ),
        ])
        .await?;
    assert!(
        matches!(updated.as_slice(), [Ok(receipt), Err(Error::NotFound)] if receipt.id == mochi.id)
    );
    let patched = engine
        .patch_many(vec![
            (
                WriteTarget::at_revision(mochi.id.clone(), mochi.metadata.revision),
                PatchCat::default(),
            ),
            (
                miso.id.clone().into(),
                PatchCat {
                    name: Patch::Set(NonEmptyString::new("Nori")?),
                    ..PatchCat::default()
                },
            ),
        ])
        .await?;
    assert!(
        matches!(patched.as_slice(), [Err(Error::Conflict { .. }), Ok(receipt)] if receipt.id == miso.id)
    );
    let stored = engine.get(&miso.id).await?;
    assert_eq!(stored.data.name.as_str(), "Nori");
    assert_eq!(stored.data.cafe_id, miso.data.cafe_id);
    assert_eq!(stored.metadata.revision.get(), 2);
    let removed = engine
        .remove_many(vec![
            WriteTarget::at_revision(mochi.id.clone(), mochi.metadata.revision),
            miso.id.clone().into(),
            id("missing")?.into(),
        ])
        .await?;
    assert!(
        matches!(removed.as_slice(), [Err(Error::Conflict { .. }), Ok(receipt), Err(Error::NotFound)] if receipt.id == miso.id)
    );
    assert!(engine.get(&mochi.id).await.is_ok());
    assert!(matches!(engine.get(&miso.id).await, Err(Error::NotFound)));
    assert!(
        engine
            .update_many(Vec::<(CatId, UpdateCat)>::new())
            .await?
            .is_empty()
    );
    assert!(
        engine
            .patch_many(Vec::<(CatId, PatchCat)>::new())
            .await?
            .is_empty()
    );
    assert!(engine.remove_many(Vec::<CatId>::new()).await?.is_empty());
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn atomic_batches_commit_mixed_operations_in_order() -> Result<()> {
    let database = database().await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let mochi = engine.create(cat("Mochi")?).await?;
    let miso = engine.create(cat("Miso")?).await?;
    let next_revision = Revision::INITIAL
        .checked_next()
        .ok_or("revision exhausted")?;
    let receipts = engine
        .atomic(vec![
            Mutation::Update {
                target: WriteTarget::at_revision(mochi.id.clone(), mochi.metadata.revision),
                input: UpdateCat {
                    name: NonEmptyString::new("Sir Mochi")?,
                    note: None,
                },
            },
            Mutation::Patch {
                target: WriteTarget::at_revision(mochi.id.clone(), next_revision),
                input: PatchCat {
                    name: Patch::Set(NonEmptyString::new("Captain Mochi")?),
                    ..PatchCat::default()
                },
            },
            Mutation::Remove(WriteTarget::at_revision(
                miso.id.clone(),
                miso.metadata.revision,
            )),
            Mutation::Create(cat("Nori")?),
        ])
        .await?;
    assert_eq!(receipts.len(), 4);
    let known_ids: Vec<_> = receipts
        .iter()
        .take(3)
        .map(|receipt| receipt.id.clone())
        .collect();
    assert_eq!(
        known_ids,
        vec![mochi.id.clone(), mochi.id.clone(), miso.id.clone()]
    );
    let stored = engine.get(&mochi.id).await?;
    assert_eq!(stored.data.name.as_str(), "Captain Mochi");
    assert_eq!(stored.metadata.revision.get(), 3);
    assert!(matches!(engine.get(&miso.id).await, Err(Error::NotFound)));
    let created = receipts.last().ok_or("missing create receipt")?;
    assert_eq!(engine.get(&created.id).await?.data.name.as_str(), "Nori");
    assert_eq!(engine.atomic(Vec::new()).await?, Vec::new());
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn atomic_constraint_failures_roll_back_creates_updates_and_deletes() -> Result<()> {
    let database = database().await?;
    database
        .collection::<Document>(Cats::COLLECTION)
        .create_index(
            IndexModel::builder()
                .keys(doc! { "data.name": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let mochi = engine.create(cat("Mochi")?).await?;
    let miso = engine.create(cat("Miso")?).await?;
    let result = engine
        .atomic(vec![
            Mutation::Create(cat("Nori")?),
            Mutation::Update {
                target: mochi.id.clone().into(),
                input: UpdateCat {
                    name: NonEmptyString::new("Captain Mochi")?,
                    note: None,
                },
            },
            Mutation::Remove(miso.id.clone().into()),
            Mutation::Create(cat("Captain Mochi")?),
        ])
        .await;
    assert!(matches!(
        result,
        Err(AtomicError::Aborted {
            error: Error::AlreadyExists,
            ..
        })
    ));
    assert_eq!(engine.get(&mochi.id).await?, mochi);
    assert_eq!(engine.get(&miso.id).await?, miso);
    let remaining = engine
        .find(Query {
            filter: CafeFilter(NonEmptyString::new("purr-and-pour")?),
            order: CatOrder::Id,
            limit: NonZeroUsize::new(10).ok_or("page limit")?,
            after: None,
        })
        .await?;
    assert_eq!(remaining.items.len(), 2);
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn unmatched_atomic_conditions_roll_back_prior_mutations() -> Result<()> {
    let database = database().await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let mochi = engine.create(cat("Mochi")?).await?;
    let miso = engine.create(cat("Miso")?).await?;
    let stale = Revision::INITIAL
        .checked_next()
        .ok_or("revision exhausted")?;
    let result = engine
        .atomic(vec![
            Mutation::Patch {
                target: mochi.id.clone().into(),
                input: PatchCat {
                    name: Patch::Set(NonEmptyString::new("Captain Mochi")?),
                    ..PatchCat::default()
                },
            },
            Mutation::Remove(WriteTarget::at_revision(miso.id.clone(), stale)),
        ])
        .await;
    assert!(matches!(
        result,
        Err(AtomicError::Aborted {
            index: Some(1),
            error: Error::Conflict { .. }
        })
    ));
    assert_eq!(engine.get(&mochi.id).await?, mochi);
    assert_eq!(engine.get(&miso.id).await?, miso);
    database.drop().await?;
    Ok(())
}

static FAILPOINT_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn failpoint(database: &Database, mode: Bson, data: Document) -> Result<()> {
    database
        .client()
        .database("admin")
        .run_command(doc! {
            "configureFailPoint": "failCommand", "mode": mode, "data": data,
        })
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a MongoDB replica set with enableTestCommands=1"]
async fn successful_bulk_mutations_do_not_read_records_first() -> Result<()> {
    let _guard = FAILPOINT_LOCK.lock().await;
    let database = named_database("firehawk-no-prereads").await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let mochi = engine.create(cat("Mochi")?).await?;
    let miso = engine.create(cat("Miso")?).await?;
    failpoint(
        &database,
        "alwaysOn".into(),
        doc! {
            "failCommands": ["find"], "errorCode": 2, "appName": "firehawk-no-prereads",
        },
    )
    .await?;
    let result = async {
        let updated = engine
            .update_many(vec![(
                mochi.id.clone(),
                UpdateCat {
                    name: NonEmptyString::new("Captain Mochi")?,
                    note: None,
                },
            )])
            .await?;
        let patched = engine
            .patch_many(vec![(miso.id.clone(), PatchCat::default())])
            .await?;
        let removed = engine
            .remove_many(vec![mochi.id.clone(), miso.id.clone()])
            .await?;
        Ok::<_, Box<dyn StdError>>([updated, patched, removed])
    }
    .await;
    failpoint(&database, "off".into(), Document::new()).await?;
    let batches = result?;
    for receipts in batches {
        assert!(receipts.iter().all(std::result::Result::is_ok));
    }
    assert!(matches!(engine.get(&mochi.id).await, Err(Error::NotFound)));
    assert!(matches!(engine.get(&miso.id).await, Err(Error::NotFound)));
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a MongoDB replica set with enableTestCommands=1"]
async fn uncertain_commit_acknowledgements_retain_receipts_without_replaying_the_batch()
-> Result<()> {
    let _guard = FAILPOINT_LOCK.lock().await;
    let database = named_database("firehawk-commit-unknown").await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    failpoint(&database, doc! { "times": 2 }.into(), doc! {
        "failCommands": ["commitTransaction"], "appName": "firehawk-commit-unknown",
        "writeConcernError": { "code": 64, "errmsg": "injected commit acknowledgement failure" },
        "errorLabels": ["UnknownTransactionCommitResult"],
    }).await?;
    let result = engine.atomic(vec![Mutation::Create(cat("Mochi")?)]).await;
    failpoint(&database, "off".into(), Document::new()).await?;
    let candidates = match result {
        Err(AtomicError::CommitUnknown { candidates, .. }) => Some(candidates),
        _ => None,
    }
    .ok_or("expected an uncertain commit acknowledgement")?;
    assert_eq!(candidates.len(), 1);
    let receipt = candidates.first().ok_or("missing recovery receipt")?;
    assert_eq!(engine.get(&receipt.id).await?.data.name.as_str(), "Mochi");
    let remaining = engine
        .find(Query {
            filter: CafeFilter(NonEmptyString::new("purr-and-pour")?),
            order: CatOrder::Id,
            limit: NonZeroUsize::new(10).ok_or("page limit")?,
            after: None,
        })
        .await?;
    assert_eq!(remaining.items.len(), 1);
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a MongoDB replica set with enableTestCommands=1"]
async fn uncertain_bulk_acknowledgements_preserve_generated_ids_for_recovery() -> Result<()> {
    let _guard = FAILPOINT_LOCK.lock().await;
    let database = named_database("firehawk-bulk-unknown").await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    failpoint(
        &database,
        doc! { "times": 2 }.into(),
        doc! {
            "failCommands": ["bulkWrite"], "appName": "firehawk-bulk-unknown",
            "writeConcernError": { "code": 64, "errmsg": "injected bulk acknowledgement failure" },
        },
    )
    .await?;
    let result = engine.create_many(vec![cat("Mochi")?, cat("Miso")?]).await;
    failpoint(&database, "off".into(), Document::new()).await?;
    let outcomes = match result {
        Err(BatchError::Interrupted { outcomes, .. }) => Some(outcomes),
        _ => None,
    }
    .ok_or("expected uncertain bulk acknowledgements")?;
    let candidates: Vec<_> = outcomes
        .into_iter()
        .filter_map(|outcome| match outcome {
            BatchOutcome::Unknown {
                candidate: Some(receipt),
            } => Some(receipt.id),
            _ => None,
        })
        .collect();
    assert_eq!(candidates.len(), 2);
    let stored = engine.get_many(candidates).await?;
    assert!(stored.iter().all(std::result::Result::is_ok));
    database.drop().await?;
    Ok(())
}

#[expect(
    clippy::expect_used,
    reason = "UUID serialization is infallible for fixture values"
)]
fn stored_cat(id: &str, cafe_id: &str, name: &str) -> Document {
    let timestamp = DateTime::from_millis(1_700_000_000_000);
    doc! {
        "_id": id,
        "data": { "cafe_id": cafe_id, "name": name },
        "_meta": { "incarnation": bson::to_bson(&firehawk::Incarnation::generate()).expect("incarnation serialization"), "created_at": timestamp, "updated_at": timestamp, "revision": 1_i64 },
    }
}

async fn seed(database: &Database) -> Result<()> {
    database
        .collection::<Document>(Cats::COLLECTION)
        .insert_many([
            stored_cat("cat-01", "purr-and-pour", "Mochi"),
            stored_cat("cat-02", "catpuccino", "Nori"),
            stored_cat("cat-03", "purr-and-pour", "Miso"),
        ])
        .await?;
    Ok(())
}

fn id(value: &str) -> Result<CatId> {
    Ok(CatId(NonEmptyString::new(value)?))
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn reads_preserve_metadata_and_batch_input_order() -> Result<()> {
    let database = database().await?;
    seed(&database).await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let cat = engine.get(&id("cat-01")?).await?;
    assert_eq!(cat.data.name.as_str(), "Mochi");
    assert_eq!(cat.metadata.revision.get(), 1);
    assert_eq!(
        cat.metadata
            .created_at
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
        1_700_000_000_000
    );
    assert_eq!(cat.metadata.updated_at, cat.metadata.created_at);
    let records = engine
        .get_many(vec![
            id("cat-03")?,
            id("missing")?,
            id("cat-01")?,
            id("cat-03")?,
        ])
        .await?;
    assert!(
        matches!(records.as_slice(), [Ok(first), Err(Error::NotFound), Ok(mochi), Ok(last)]
        if first == last && first.data.name.as_str() == "Miso" && mochi == &cat)
    );
    assert!(engine.get_many(Vec::new()).await?.is_empty());
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn paginated_queries_filter_cafes_and_resume_after_the_last_record() -> Result<()> {
    let database = database().await?;
    seed(&database).await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let first = engine
        .find(Query {
            filter: CafeFilter(NonEmptyString::new("purr-and-pour")?),
            order: CatOrder::Id,
            limit: NonZeroUsize::MIN,
            after: None,
        })
        .await?;
    assert!(matches!(first.items.as_slice(), [cat] if cat.data.name.as_str() == "Mochi"));
    assert_eq!(first.next, Some(id("cat-01")?));
    let second = engine
        .find(Query {
            filter: CafeFilter(NonEmptyString::new("purr-and-pour")?),
            order: CatOrder::Id,
            limit: NonZeroUsize::MIN,
            after: first.next,
        })
        .await?;
    assert!(matches!(second.items.as_slice(), [cat] if cat.data.name.as_str() == "Miso"));
    assert_eq!(second.next, None);
    let oversized = engine
        .find(Query {
            filter: CafeFilter(NonEmptyString::new("purr-and-pour")?),
            order: CatOrder::Id,
            limit: NonZeroUsize::MAX,
            after: None,
        })
        .await;
    assert!(matches!(oversized, Err(Error::Validation(_))));
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn index_initialization_is_additive_and_idempotent() -> Result<()> {
    let database = database().await?;
    let collection = database.collection::<Document>(Cats::COLLECTION);
    collection
        .create_index(IndexModel::builder().keys(doc! { "data.name": 1 }).build())
        .await?;
    MongoStorage::<Cats>::new(&database).await?;
    MongoStorage::<Cats>::new(&database).await?;
    let indexes: Vec<_> = collection.list_indexes().await?.try_collect().await?;
    assert!(
        indexes
            .iter()
            .any(|index| index.keys == doc! { "data.name": 1 })
    );
    assert!(
        indexes
            .iter()
            .any(|index| index.keys == doc! { "_meta.updated_at": 1 })
    );
    assert!(
        indexes
            .iter()
            .any(|index| index.keys == doc! { "data.cafe_id": 1, "_meta.updated_at": 1, "_id": 1 })
    );
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn malformed_stored_values_cannot_bypass_restricted_types() -> Result<()> {
    let database = database().await?;
    let collection = database.collection::<Document>(Cats::COLLECTION);
    let mut invalid_revision = stored_cat("zero-revision", "purr-and-pour", "Mochi");
    invalid_revision
        .get_document_mut("_meta")?
        .insert("revision", 0_i64);
    collection
        .insert_many([
            stored_cat("empty-name", "purr-and-pour", ""),
            invalid_revision,
        ])
        .await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    assert!(matches!(
        engine.get(&id("empty-name")?).await,
        Err(Error::Storage(MongoError::Decode(_)))
    ));
    assert!(matches!(
        engine.get(&id("zero-revision")?).await,
        Err(Error::Storage(MongoError::Decode(_)))
    ));
    database.drop().await?;
    Ok(())
}

mod regression;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, firehawk::Schema)]
#[firehawk(name = "generated_cats", id = NonEmptyString, serde, subscriptions, channel = [cafe, room])]
struct GeneratedCat {
    #[firehawk(immutable, channel)]
    cafe: NonEmptyString,
    #[firehawk(immutable)]
    room: NonEmptyString,
    #[firehawk(project)]
    name: NonEmptyString,
    #[firehawk(project)]
    note: Option<NonEmptyString>,
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn derived_schema_maps_crud_and_compound_channel_queries() -> Result<()> {
    type GeneratedCats = firehawk::SchemaService<GeneratedCat>;
    let database = database().await?;
    let engine =
        ServiceEngine::<GeneratedCats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let request = engine.with_context(&());
    let cafe = NonEmptyString::new("cafe")?;
    let room = NonEmptyString::new("room")?;
    let created = request
        .create(GeneratedCatCreate {
            cafe: cafe.clone(),
            room: room.clone(),
            name: NonEmptyString::new("Mochi")?,
            note: Some(NonEmptyString::new("nap")?),
        })
        .await?;
    request
        .create(GeneratedCatCreate {
            cafe: cafe.clone(),
            room: NonEmptyString::new("other")?,
            name: NonEmptyString::new("Nori")?,
            note: None,
        })
        .await?;
    let updated = request
        .update(
            WriteTarget::at_record(&created),
            GeneratedCatUpdate {
                name: NonEmptyString::new("Miso")?,
                note: Some(NonEmptyString::new("snack")?),
            },
        )
        .await?;
    let cleared = request
        .patch(
            WriteTarget::at_record(&updated),
            GeneratedCatPatch {
                note: Patch::Set(None),
                ..GeneratedCatPatch::default()
            },
        )
        .await?;
    assert_eq!(cleared.data.name.as_str(), "Miso");
    assert_eq!(cleared.data.note, None);
    assert_eq!(cleared.data.cafe, cafe);
    assert_eq!(cleared.data.room, room);
    let page = request
        .find(Query {
            filter: GeneratedCatFilter {
                cafe: Some(cafe),
                room: Some(room),
            },
            order: (),
            limit: NonZeroUsize::MIN,
            after: None,
        })
        .await?;
    assert_eq!(page.items, vec![cleared.clone()]);
    assert_eq!(page.next, None);
    assert_eq!(request.get(&created.id).await?, cleared);
    database.drop().await?;
    Ok(())
}

#[cfg(feature = "subscriptions")]
mod subscription;

#[cfg(feature = "subscriptions")]
mod routing;

#[derive(Clone, Serialize, Deserialize)]
struct UpsertRecord {
    value: String,
}

struct HistoryRecords;

impl Service for HistoryRecords {
    type Id = String;
    type Data = UpsertRecord;
    type Create = ();
    type Update = ();
    type Patch = ();
    type Filter = std::convert::Infallible;
    type Order = ();
    type Cursor = String;
}

impl MongoSchema for HistoryRecords {
    const COLLECTION: &'static str = "upsert_history";

    fn query(
        filter: Self::Filter,
        (): (),
        _: Option<String>,
    ) -> std::result::Result<MongoQuery, MongoError> {
        match filter {}
    }

    fn cursor(record: &ServiceRecord<Self>) -> String {
        record.id.clone()
    }
}

impl firehawk::UpsertService for HistoryRecords {
    type Upsert = UpsertRecord;

    const REVISION_HISTORY: firehawk::RevisionHistory = firehawk::RevisionHistory::Retained;
}

impl firehawk_mongo::MongoUpsertSchema for HistoryRecords {
    fn upsert_data(input: UpsertRecord) -> UpsertRecord {
        input
    }
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn upsert_conditions_and_history_are_atomic() -> Result<()> {
    use firehawk::{UpsertCondition, UpsertStorage};

    let database = database().await?;
    let storage = MongoStorage::<HistoryRecords>::new(&database).await?;
    let id = "position".to_owned();
    let input = |value: &str| UpsertRecord {
        value: value.to_owned(),
    };
    let expected = UpsertCondition::AtRevision(Revision::INITIAL);
    assert!(matches!(
        storage.upsert(id.clone(), expected, input("missing")).await,
        Err(Error::Conflict { .. })
    ));
    let created = storage
        .upsert(id.clone(), UpsertCondition::OnlyIfAbsent, input("initial"))
        .await?;
    assert_eq!(created.metadata.revision, Revision::INITIAL);
    assert!(matches!(
        storage
            .upsert(
                id.clone(),
                UpsertCondition::OnlyIfAbsent,
                input("duplicate")
            )
            .await,
        Err(Error::AlreadyExists)
    ));
    let (first, second) = tokio::join!(
        storage.upsert(id.clone(), expected, input("first")),
        storage.upsert(id.clone(), expected, input("second")),
    );
    let ((Ok(latest), Err(Error::Conflict { .. })) | (Err(Error::Conflict { .. }), Ok(latest))) =
        (first, second)
    else {
        return Err("expected one conditional winner".into());
    };
    let final_record = storage
        .upsert(id.clone(), UpsertCondition::Unconditional, input("final"))
        .await?;
    assert_eq!(final_record.metadata.revision.get(), 3);
    assert_eq!(
        final_record.metadata.incarnation,
        created.metadata.incarnation
    );
    let stored = database
        .collection::<Document>("upsert_history")
        .find_one(doc! {"_id":id})
        .await?
        .ok_or("missing record")?;
    assert_eq!(stored.get_document("data")?.get_str("value")?, "final");
    let history = stored.get_array("_history")?;
    let values = history
        .iter()
        .map(|entry| {
            Ok(entry
                .as_document()
                .ok_or("invalid history")?
                .get_document("data")?
                .get_str("value")?)
        })
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(values, ["initial", latest.data.value.as_str()]);
    database.drop().await?;
    Ok(())
}
