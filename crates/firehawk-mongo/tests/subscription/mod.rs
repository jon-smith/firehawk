use std::{num::NonZeroU16, sync::Arc, time::Duration};

use firehawk::subscription::{
    Change, Feed, Publication, PublicationCoordinator, PublishingStorage, Snapshot,
};

use super::*;

type Engine = ServiceEngine<Cats, PublishingStorage<Cats, MongoStorage<Cats>>, AllowAll>;

async fn setup(database: &Database) -> Result<(Arc<PublicationCoordinator<Cats>>, Engine)> {
    database
        .collection::<Document>(Cats::COLLECTION)
        .create_index(
            IndexModel::builder()
                .keys(doc! { "data.name": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    let publication = Arc::new(PublicationCoordinator::new(
        NonZeroU16::new(8).ok_or("capacity")?,
    ));
    let storage =
        PublishingStorage::new(MongoStorage::new(database).await?, Arc::clone(&publication));
    Ok((publication, ServiceEngine::new(storage, AllowAll)))
}

async fn snapshot(publication: &PublicationCoordinator<Cats>) -> Result<Snapshot<Cats, ()>> {
    Ok(publication
        .snapshot(async { Ok::<_, Error<MongoError>>(()) })
        .await?)
}

async fn next(feed: &mut Feed<Cats>) -> Result<Arc<Publication<Cats>>> {
    tokio::time::timeout(Duration::from_secs(5), feed.next())
        .await?
        .ok_or("feed ended")?
        .map_err(|gap| format!("subscription gap: {gap:?}").into())
}

fn rename(name: &str) -> Result<PatchCat> {
    Ok(PatchCat {
        name: Patch::Set(NonEmptyString::new(name)?),
        ..PatchCat::default()
    })
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn native_bulk_publishes_only_confirmed_successes() -> Result<()> {
    let database = database().await?;
    let (publication, engine) = setup(&database).await?;
    let engine = engine.with_context(&());
    engine.create(cat("Mochi")?).await?;
    let mut feed = snapshot(&publication).await?.feed;
    let receipts = engine
        .create_many(vec![cat("Miso")?, cat("Mochi")?, cat("Nori")?])
        .await?;
    assert!(matches!(receipts.get(1), Some(Err(Error::AlreadyExists))));
    for (index, name) in [(0, "Miso"), (2, "Nori")] {
        let Some(Ok(receipt)) = receipts.get(index) else {
            return Err("expected a successful receipt".into());
        };
        let publication = next(&mut feed).await?;
        let mut changes = publication.changes.iter();
        let Some(Change::Created(record)) = changes.next() else {
            return Err("expected a create event".into());
        };
        assert!(changes.next().is_none());
        assert_eq!(record.data.name.as_str(), name);
        assert_eq!(*record, engine.get(&receipt.id).await?);
    }

    let Some(Ok(receipt)) = receipts.first() else {
        return Err("expected Miso's receipt".into());
    };
    let id = &receipt.id;
    engine
        .patch_many(vec![
            (id.clone(), rename("First")?),
            (id.clone(), rename("Second")?),
        ])
        .await?;
    for (revision, name) in [(2, "First"), (3, "Second")] {
        let publication = next(&mut feed).await?;
        assert!(
            matches!(publication.changes.iter().next(), Some(Change::Updated(record))
            if &record.id == id && record.metadata.revision.get() == revision && record.data.name.as_str() == name)
        );
    }
    let stored = engine.get(id).await?;
    engine.remove_many(vec![id.clone()]).await?;
    let publication = next(&mut feed).await?;
    assert!(
        matches!(publication.changes.iter().next(), Some(Change::Deleted(record)) if *record == stored)
    );
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn atomic_commit_publishes_intermediate_images_in_one_ordered_change_set() -> Result<()> {
    let database = database().await?;
    let (publication, engine) = setup(&database).await?;
    let engine = engine.with_context(&());
    let initial = engine.create(cat("Mochi")?).await?;
    let mut feed = snapshot(&publication).await?.feed;
    let receipts = engine
        .atomic(vec![
            Mutation::Create(cat("Nori")?),
            Mutation::Patch {
                target: initial.id.clone().into(),
                input: rename("First")?,
            },
            Mutation::Patch {
                target: initial.id.clone().into(),
                input: rename("Second")?,
            },
            Mutation::Remove(initial.id.clone().into()),
        ])
        .await?;
    let update = next(&mut feed).await?;
    let mut changes = update.changes.iter();
    let Some(Change::Created(created)) = changes.next() else {
        return Err("expected create".into());
    };
    assert_eq!(*created, engine.get(&created.id).await?);
    assert_eq!(receipts.first().map(|item| &item.id), Some(&created.id));
    for (revision, name) in [(2, "First"), (3, "Second")] {
        assert!(matches!(changes.next(), Some(Change::Updated(record))
            if record.id == initial.id && record.metadata.incarnation == initial.metadata.incarnation
                && record.metadata.revision.get() == revision && record.data.name.as_str() == name));
    }
    assert!(matches!(changes.next(), Some(Change::Deleted(record))
        if record.id == initial.id && record.metadata.incarnation == initial.metadata.incarnation
            && record.metadata.revision.get() == 3 && record.data.name.as_str() == "Second"));
    assert!(changes.next().is_none());
    assert!(matches!(
        engine.get(&initial.id).await,
        Err(Error::NotFound)
    ));
    assert_eq!(snapshot(&publication).await?.cursor, update.cursor);
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB replica set"]
async fn atomic_rollback_discards_changes_from_earlier_native_writes() -> Result<()> {
    let database = database().await?;
    let (publication, engine) = setup(&database).await?;
    let engine = engine.with_context(&());
    let initial = engine.create(cat("Mochi")?).await?;
    engine.create(cat("Nori")?).await?;
    let mut before = snapshot(&publication).await?;
    let result = engine
        .atomic(vec![
            Mutation::Patch {
                target: initial.id.clone().into(),
                input: rename("Temporary")?,
            },
            Mutation::Patch {
                target: initial.id.clone().into(),
                input: rename("Nori")?,
            },
        ])
        .await;
    assert!(matches!(
        result,
        Err(AtomicError::Aborted {
            index: Some(1),
            error: Error::AlreadyExists
        })
    ));
    assert_eq!(engine.get(&initial.id).await?, initial);
    assert_eq!(snapshot(&publication).await?.cursor, before.cursor);
    let sentinel = engine.create(cat("Miso")?).await?;
    let update = next(&mut before.feed).await?;
    assert!(
        matches!(update.changes.iter().next(), Some(Change::Created(record)) if *record == sentinel)
    );
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a MongoDB replica set with enableTestCommands=1"]
async fn bulk_capture_failure_retains_confirmed_receipts_and_ends_the_feed() -> Result<()> {
    let _guard = FAILPOINT_LOCK.lock().await;
    let database = named_database("firehawk-bulk-capture-gap").await?;
    let (publication, engine) = setup(&database).await?;
    let engine = engine.with_context(&());
    let mut feed = snapshot(&publication).await?.feed;
    let inputs = vec![cat("Mochi")?, cat("Miso")?];
    failpoint(
        &database,
        "alwaysOn".into(),
        doc! {
            "failCommands": ["find"], "errorCode": 2, "appName": "firehawk-bulk-capture-gap",
            "namespace": format!("{}.{}", database.name(), Cats::COLLECTION),
        },
    )
    .await?;
    let result = engine.create_many(inputs).await;
    failpoint(&database, "off".into(), Document::new()).await?;
    let Err(BatchError::Interrupted { outcomes, error }) = result else {
        return Err("expected a capture failure".into());
    };
    assert_eq!(outcomes.len(), 2);
    for (outcome, name) in outcomes.into_iter().zip(["Mochi", "Miso"]) {
        let BatchOutcome::Succeeded(receipt) = outcome else {
            return Err(format!("missing confirmed receipt: {outcome:?}, {error}").into());
        };
        assert_eq!(engine.get(&receipt.id).await?.data.name.as_str(), name);
    }
    assert_gap(&mut feed).await?;
    assert!(matches!(
        engine.create(cat("Nori")?).await,
        Err(Error::PublicationUnavailable)
    ));
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a MongoDB replica set with enableTestCommands=1"]
async fn unknown_atomic_acknowledgement_ends_the_feed_without_publishing_candidates() -> Result<()>
{
    let _guard = FAILPOINT_LOCK.lock().await;
    let database = named_database("firehawk-atomic-capture-gap").await?;
    let (publication, engine) = setup(&database).await?;
    let engine = engine.with_context(&());
    let mut feed = snapshot(&publication).await?.feed;
    let mutations = vec![Mutation::Create(cat("Mochi")?)];
    failpoint(&database, doc! { "times": 2 }.into(), doc! {
        "failCommands": ["commitTransaction"], "appName": "firehawk-atomic-capture-gap",
        "writeConcernError": { "code": 64, "errmsg": "injected commit acknowledgement failure" },
        "errorLabels": ["UnknownTransactionCommitResult"],
    }).await?;
    let result = engine.atomic(mutations).await;
    failpoint(&database, "off".into(), Document::new()).await?;
    let Err(AtomicError::CommitUnknown { candidates, .. }) = result else {
        return Err("expected an uncertain commit".into());
    };
    let receipt = candidates.first().ok_or("missing recovery receipt")?;
    assert_eq!(engine.get(&receipt.id).await?.data.name.as_str(), "Mochi");
    assert_gap(&mut feed).await?;
    assert!(snapshot(&publication).await.is_err());
    database.drop().await?;
    Ok(())
}

async fn assert_gap(feed: &mut Feed<Cats>) -> Result<()> {
    use firehawk::subscription::Gap;

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), feed.next()).await?,
        Some(Err(Gap::StreamEnded))
    ));
    assert!(feed.next().await.is_none());
    Ok(())
}
