use std::{
    future::poll_fn,
    pin::pin,
    sync::atomic::{AtomicU64, Ordering},
    task::Poll,
    time::SystemTime,
};

use tokio::sync::oneshot;

use crate::{Incarnation, Metadata, Record, Revision};

use super::*;

struct Records;

impl Service for Records {
    type Id = u64;
    type Data = u64;
    type Create = ();
    type Update = ();
    type Patch = ();
    type Filter = ();
    type Order = ();
    type Cursor = ();
}

fn record(data: u64) -> ServiceRecord<Records> {
    Record {
        id: 1,
        data,
        metadata: Metadata {
            incarnation: Incarnation::generate(),
            revision: Revision::INITIAL,
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
        },
    }
}

async fn snapshot(publication: &PublicationCoordinator<Records>) -> Snapshot<Records, ()> {
    publication
        .snapshot(async { Ok::<(), PublicationError>(()) })
        .await
        .expect("snapshot")
}

#[tokio::test]
async fn snapshot_waits_for_publication_after_the_write_caller_disconnects() {
    let publication = Arc::new(PublicationCoordinator::<Records>::new(NonZeroU16::MIN));
    let persisted = Arc::new(AtomicU64::new(0));
    let mut before = snapshot(&publication).await;
    let (started, writing) = oneshot::channel();
    let (finish, finishing) = oneshot::channel();
    let caller = tokio::spawn({
        let publication = Arc::clone(&publication);
        let persisted = Arc::clone(&persisted);
        async move {
            publication
                .commit(async move {
                    persisted.store(1, Ordering::Relaxed);
                    started.send(()).expect("write started");
                    finishing.await.expect("finish write");
                    Commit::changed((), Change::Created(record(1)))
                })
                .await
        }
    });
    writing.await.expect("write started");
    caller.abort();
    assert!(caller.await.expect_err("caller cancelled").is_cancelled());

    let mut concurrent_snapshot = pin!(
        publication
            .snapshot(async { Ok::<_, PublicationError>(persisted.load(Ordering::Relaxed)) })
    );
    poll_fn(|cx| {
        assert!(concurrent_snapshot.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    finish.send(()).expect("finish write");
    let after = concurrent_snapshot.await.expect("snapshot after write");
    assert_eq!(after.value, 1);
    let update = before
        .feed
        .next()
        .await
        .expect("update")
        .expect("continuous feed");
    assert_ne!(update.cursor, before.cursor);
    assert_eq!(update.cursor, after.cursor);
    assert!(
        matches!(update.changes.iter().next(), Some(Change::Created(record)) if record.data == 1)
    );
}

#[tokio::test]
async fn atomic_publication_keeps_delete_and_id_reuse_in_order() {
    let publication = PublicationCoordinator::new(NonZeroU16::MIN);
    let mut snapshot = snapshot(&publication).await;
    let deleted = record(1);
    let recreated = record(2);
    let old = deleted.metadata.incarnation;
    let new = recreated.metadata.incarnation;
    assert_ne!(old, new);
    publication
        .commit(async {
            Commit::Confirmed {
                result: (),
                changes: vec![ChangeSet::new(
                    Change::Deleted(deleted),
                    vec![Change::Created(recreated)],
                )],
            }
        })
        .await
        .expect("commit");

    let update = snapshot.feed.next().await.expect("update").expect("no lag");
    let mut changes = update.changes.iter();
    assert!(
        matches!(changes.next(), Some(Change::Deleted(record)) if record.metadata.incarnation == old)
    );
    assert!(
        matches!(changes.next(), Some(Change::Created(record)) if record.metadata.incarnation == new)
    );
    assert!(changes.next().is_none());
}

#[tokio::test]
async fn overflow_ends_only_the_lagging_feed() {
    let publication = PublicationCoordinator::new(NonZeroU16::MIN);
    let mut slow = snapshot(&publication).await.feed;
    let mut current = snapshot(&publication).await.feed;
    for value in [1, 2] {
        publication
            .commit(async move { Commit::changed((), Change::Updated(record(value))) })
            .await
            .expect("commit");
        let update = current.next().await.expect("update").expect("no lag");
        assert!(
            matches!(update.changes.iter().next(), Some(Change::Updated(record)) if record.data == value)
        );
    }

    assert!(matches!(slow.next().await, Some(Err(Gap::Overflow))));
    assert!(slow.next().await.is_none());
}

#[tokio::test]
async fn uncertain_write_ends_feeds_and_withholds_new_boundaries() {
    let publication = PublicationCoordinator::new(NonZeroU16::new(2).expect("capacity"));
    let mut feed = snapshot(&publication).await.feed;
    publication
        .commit(async { Commit::changed((), Change::Created(record(1))) })
        .await
        .expect("commit");
    assert_eq!(
        publication
            .commit(async {
                Commit::Uncertain {
                    result: "unknown",
                    changes: vec![ChangeSet::new(Change::Created(record(2)), Vec::new())],
                }
            })
            .await,
        Ok("unknown")
    );

    for value in [1, 2] {
        let update = feed
            .next()
            .await
            .expect("confirmed update")
            .expect("continuous prefix");
        assert!(
            matches!(update.changes.iter().next(), Some(Change::Created(record)) if record.data == value)
        );
    }
    assert!(matches!(feed.next().await, Some(Err(Gap::StreamEnded))));
    assert!(feed.next().await.is_none());
    assert!(matches!(
        publication
            .snapshot(async { Ok::<(), PublicationError>(()) })
            .await,
        Err(PublicationError::Unavailable)
    ));
    let (later_write, ran) = oneshot::channel();
    let write = async move { Commit::unchanged(later_write.send(())) };
    assert_eq!(
        publication.commit(write).await,
        Err(PublicationError::Unavailable)
    );
    assert!(ran.await.is_err());
}

#[tokio::test]
async fn a_write_waits_until_the_snapshot_and_feed_are_ready() {
    let publication = Arc::new(PublicationCoordinator::<Records>::new(NonZeroU16::MIN));
    let (reading, started) = oneshot::channel();
    let (finish_read, finishing) = oneshot::channel();
    let reader = tokio::spawn({
        let publication = Arc::clone(&publication);
        async move {
            publication
                .snapshot(async {
                    reading.send(()).expect("read started");
                    finishing.await.expect("finish read");
                    Ok::<_, PublicationError>(0)
                })
                .await
                .expect("snapshot")
        }
    });
    started.await.expect("read started");
    let (writing, began) = oneshot::channel();
    let mut write = pin!(publication.commit(async move {
        writing.send(()).expect("write started");
        Commit::changed((), Change::Created(record(1)))
    }));
    poll_fn(|cx| {
        assert!(write.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    finish_read.send(()).expect("finish read");
    let mut snapshot = reader.await.expect("reader");
    write.await.expect("commit");
    began.await.expect("write started");
    assert_eq!(snapshot.value, 0);
    assert!(matches!(snapshot.feed.next().await, Some(Ok(_))));
}
