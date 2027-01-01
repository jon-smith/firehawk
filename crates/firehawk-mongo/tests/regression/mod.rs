use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use mongodb::{
    event::{EventHandler, command::CommandEvent},
    options::{Acknowledgment, DatabaseOptions, WriteConcern},
};

use super::*;

struct TaggedCats;

type TaggedId = BTreeMap<String, String>;

impl Service for TaggedCats {
    type Id = TaggedId;
    type Data = Cat;
    type Create = Cat;
    type Update = UpdateCat;
    type Patch = PatchCat;
    type Filter = ();
    type Order = ();
    type Cursor = TaggedId;
}

impl MongoSchema for TaggedCats {
    const COLLECTION: &'static str = "tagged_cats";

    fn query((): (), (): (), _: Option<TaggedId>) -> std::result::Result<MongoQuery, MongoError> {
        Ok(MongoQuery {
            filter: doc! {},
            sort: doc! { "_id": 1 },
        })
    }

    fn cursor(record: &ServiceRecord<Self>) -> TaggedId {
        record.id.clone()
    }
}

impl MongoWriteSchema for TaggedCats {
    const MUTABLE_FIELDS: &'static [&'static str] = Cats::MUTABLE_FIELDS;

    fn generate_id() -> std::result::Result<TaggedId, MongoError> {
        Ok(BTreeMap::from([("tag".into(), ObjectId::new().to_hex())]))
    }

    fn create_data(input: Cat) -> Cat {
        input
    }

    fn update_fields(input: UpdateCat) -> std::result::Result<Document, MongoError> {
        Cats::update_fields(input)
    }

    fn patch_fields(input: PatchCat) -> std::result::Result<Document, MongoError> {
        Cats::patch_fields(input)
    }
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn structured_ids_are_literal_values_in_all_mutation_paths() -> Result<()> {
    let database = database().await?;
    let engine =
        ServiceEngine::<TaggedCats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    let created = engine.create(cat("Mochi")?).await?;
    let operator = BTreeMap::from([("$ne".into(), String::new())]);
    assert!(matches!(engine.get(&operator).await, Err(Error::NotFound)));
    let reads = engine
        .get_many(vec![operator.clone(), created.id.clone()])
        .await?;
    assert!(matches!(reads.first(), Some(Err(Error::NotFound))));
    assert!(matches!(reads.get(1), Some(Ok(record)) if record.id == created.id));
    assert!(matches!(
        engine.patch(operator.clone(), PatchCat::default()).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        engine.remove(operator.clone()).await,
        Err(Error::NotFound)
    ));
    let writes = engine
        .patch_many(vec![(operator.clone(), PatchCat::default())])
        .await?;
    assert!(matches!(writes.first(), Some(Err(Error::NotFound))));
    let deletes = engine.remove_many(vec![operator.clone()]).await?;
    assert!(matches!(deletes.first(), Some(Err(Error::NotFound))));
    let atomic = engine.atomic(vec![Mutation::Remove(operator.into())]).await;
    assert!(matches!(
        atomic,
        Err(AtomicError::Aborted {
            error: Error::NotFound,
            ..
        })
    ));
    let unchanged = engine.get(&created.id).await?;
    assert_eq!(unchanged, created);
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn database_write_concern_applies_to_bulk_and_atomic_writes() -> Result<()> {
    let commands = Arc::new(Mutex::new(Vec::new()));
    let captured = commands.clone();
    let mut options = ClientOptions::parse(std::env::var("FIREHAWK_MONGODB_URI")?).await?;
    options.command_event_handler = Some(EventHandler::callback(move |event| {
        if let CommandEvent::Started(event) = event
            && matches!(
                event.command_name.as_str(),
                "bulkWrite" | "commitTransaction"
            )
            && let Ok(mut commands) = captured.lock()
        {
            commands.push((event.command_name, event.command));
        }
    }));
    let client = Client::with_options(options)?;
    let concern = WriteConcern::builder()
        .w(Acknowledgment::Majority)
        .journal(true)
        .build();
    let database = client.database_with_options(
        &format!("firehawk_test_{}", ObjectId::new().to_hex()),
        DatabaseOptions::builder().write_concern(concern).build(),
    );
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let engine = engine.with_context(&());
    engine.create_many(vec![cat("Mochi")?]).await?;
    engine.atomic(vec![Mutation::Create(cat("Miso")?)]).await?;
    {
        let commands = commands
            .lock()
            .map_err(|_| "command capture poisoned")?
            .clone();
        for name in ["bulkWrite", "commitTransaction"] {
            let (_, command) = commands
                .iter()
                .find(|(command_name, command)| {
                    command_name == name && command.contains_key("writeConcern")
                })
                .ok_or("write concern missing")?;
            let concern = command.get_document("writeConcern")?;
            assert_eq!(concern.get_str("w")?, "majority");
            assert!(concern.get_bool("j")?);
        }
    }
    let unacknowledged = client.database_with_options(
        database.name(),
        DatabaseOptions::builder()
            .write_concern(WriteConcern::builder().w(Acknowledgment::Nodes(0)).build())
            .build(),
    );
    assert!(matches!(
        MongoStorage::<Cats>::new(&unacknowledged).await,
        Err(MongoError::InvalidConfiguration(_))
    ));
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn observed_record_guards_reject_id_reuse_on_every_write_path() -> Result<()> {
    let database = database().await?;
    let collection = database.collection::<Document>(Cats::COLLECTION);
    collection
        .insert_one(stored_cat("mochi", "purr-and-pour", "Mochi"))
        .await?;
    let engine = ServiceEngine::<Cats, _, _>::new(MongoStorage::new(&database).await?, AllowAll);
    let request = engine.with_context(&());
    let original = request.get(&id("mochi")?).await?;
    let stale = WriteTarget::at_record(&original);
    request.remove(original.id.clone()).await?;
    collection
        .insert_one(stored_cat("mochi", "purr-and-pour", "Replacement Mochi"))
        .await?;
    assert!(matches!(
        request.patch(stale.clone(), PatchCat::default()).await,
        Err(Error::Conflict { .. })
    ));
    assert!(matches!(
        request
            .update(
                stale.clone(),
                UpdateCat {
                    name: NonEmptyString::new("Stale Mochi")?,
                    note: None
                }
            )
            .await,
        Err(Error::Conflict { .. })
    ));
    assert!(matches!(
        request.remove(stale.clone()).await,
        Err(Error::Conflict { .. })
    ));
    let patches = request
        .patch_many(vec![(stale.clone(), PatchCat::default())])
        .await?;
    assert!(matches!(patches.first(), Some(Err(Error::Conflict { .. }))));
    let updates = request
        .update_many(vec![(
            stale.clone(),
            UpdateCat {
                name: NonEmptyString::new("Stale Mochi")?,
                note: None,
            },
        )])
        .await?;
    assert!(matches!(updates.first(), Some(Err(Error::Conflict { .. }))));
    let deletes = request.remove_many(vec![stale.clone()]).await?;
    assert!(matches!(deletes.first(), Some(Err(Error::Conflict { .. }))));
    let atomic = request
        .atomic(vec![
            Mutation::Create(cat("Must roll back")?),
            Mutation::Remove(stale),
        ])
        .await;
    assert!(matches!(
        atomic,
        Err(AtomicError::Aborted {
            index: Some(1),
            error: Error::Conflict { .. }
        })
    ));
    assert_eq!(collection.count_documents(doc! {}).await?, 1);
    let replacement = request.get(&original.id).await?;
    assert_eq!(replacement.metadata.revision, original.metadata.revision);
    assert_ne!(
        replacement.metadata.incarnation,
        original.metadata.incarnation
    );
    assert_eq!(replacement.data.name.as_str(), "Replacement Mochi");
    collection
        .update_one(doc! {}, doc! { "$set": { "_meta.revision": i64::MAX } })
        .await?;
    let exhausted = request.get(&original.id).await?;
    assert!(matches!(
        request
            .patch(WriteTarget::at_record(&exhausted), PatchCat::default())
            .await,
        Err(Error::RevisionExhausted)
    ));
    database.drop().await?;
    Ok(())
}
