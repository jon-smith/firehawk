use std::{
    future::{Future, pending, poll_fn, ready},
    num::NonZeroU16,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

use firehawk::{
    PatchCheck, Policy, PolicyError, RemoveCheck, SchemaService,
    subscription::{
        ProjectedChange, PublicationCoordinator, PublishingStorage, SubscriptionEnd,
        SubscriptionPolicy,
    },
};

use super::*;

type GeneratedCats = SchemaService<GeneratedCat>;
type Engine = ServiceEngine<
    GeneratedCats,
    PublishingStorage<GeneratedCats, MongoStorage<GeneratedCats>>,
    Access,
>;

struct Access;

#[derive(Default)]
struct Viewer {
    revoked: AtomicBool,
    pause: AtomicBool,
}

impl Policy<GeneratedCats> for Access {
    type Context = Viewer;

    fn before_get(
        &self,
        _: &Viewer,
        _: &[&NonEmptyString],
    ) -> impl Future<Output = std::result::Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn after_read(
        &self,
        viewer: &Viewer,
        _: &[&ServiceRecord<GeneratedCats>],
    ) -> impl Future<Output = std::result::Result<(), PolicyError>> + Send {
        ready(if viewer.revoked.load(Ordering::Relaxed) {
            Err(PolicyError::Forbidden)
        } else {
            Ok(())
        })
    }

    fn before_atomic(
        &self,
        _: &Viewer,
        _: &[Mutation<GeneratedCats>],
    ) -> impl Future<Output = std::result::Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_create(
        &self,
        _: &Viewer,
        _: &[&GeneratedCatCreate],
    ) -> impl Future<Output = std::result::Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_patch(
        &self,
        _: &Viewer,
        _: &[PatchCheck<'_, GeneratedCats>],
    ) -> impl Future<Output = std::result::Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_remove(
        &self,
        _: &Viewer,
        _: &[RemoveCheck<'_, GeneratedCats>],
    ) -> impl Future<Output = std::result::Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }
}

impl SubscriptionPolicy<GeneratedCats> for Access {
    async fn before_subscribe(
        &self,
        viewer: &Viewer,
        _: &GeneratedCatChannel,
        projection: &GeneratedCatProjection,
    ) -> std::result::Result<(), PolicyError> {
        if viewer.pause.load(Ordering::Relaxed) {
            pending::<()>().await;
        }
        if projection.note {
            Err(PolicyError::Forbidden)
        } else {
            Ok(())
        }
    }
}

async fn setup(
    database: &Database,
) -> Result<(Arc<PublicationCoordinator<GeneratedCats>>, Engine)> {
    let publication = Arc::new(PublicationCoordinator::new(
        NonZeroU16::new(8).ok_or("capacity")?,
    ));
    let storage =
        PublishingStorage::new(MongoStorage::new(database).await?, Arc::clone(&publication));
    Ok((publication, ServiceEngine::new(storage, Access)))
}

fn input(cafe: &str, room: &str, name: &str) -> Result<GeneratedCatCreate> {
    Ok(GeneratedCatCreate {
        cafe: NonEmptyString::new(cafe)?,
        room: NonEmptyString::new(room)?,
        name: NonEmptyString::new(name)?,
        note: Some(NonEmptyString::new("private")?),
    })
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn generated_channels_route_snapshots_and_live_changes_with_the_same_projection() -> Result<()>
{
    let database = database().await?;
    let (publication, engine) = setup(&database).await?;
    let viewer = Viewer::default();
    let request = engine.with_context(&viewer);
    let mochi = request.create(input("north", "quiet", "Mochi")?).await?;
    let miso = request.create(input("north", "bright", "Miso")?).await?;
    let nori = request.create(input("south", "quiet", "Nori")?).await?;
    let limit = NonZeroUsize::new(4).ok_or("limit")?;
    let names = GeneratedCatProjection {
        name: true,
        note: false,
    };
    for (channel, count) in [
        (GeneratedCatChannel::All, 3),
        (
            GeneratedCatChannel::Id {
                id: mochi.id.clone(),
            },
            1,
        ),
        (
            GeneratedCatChannel::ByCafe {
                cafe: mochi.data.cafe.clone(),
            },
            2,
        ),
    ] {
        assert_eq!(
            request
                .subscribe(&publication, channel, names, limit)
                .await?
                .records
                .len(),
            count
        );
    }
    assert!(matches!(
        request
            .subscribe(
                &publication,
                GeneratedCatChannel::All,
                names,
                NonZeroUsize::MIN
            )
            .await,
        Err(Error::Validation(_))
    ));
    let channel = GeneratedCatChannel::ByCafeAndRoom {
        cafe: mochi.data.cafe.clone(),
        room: mochi.data.room.clone(),
    };
    let mut snapshot = request
        .subscribe(&publication, channel, names, limit)
        .await?;
    let [record] = snapshot.records.as_slice() else {
        return Err("expected only Mochi".into());
    };
    assert_eq!(record.id, mochi.id);
    assert_eq!(bson::to_document(&record.data)?, doc! { "name": "Mochi" });

    let ready = NonEmptyString::new("Ready")?;
    let mutations = [miso.id, nori.id, mochi.id.clone()]
        .into_iter()
        .map(|id| Mutation::Patch {
            target: id.into(),
            input: GeneratedCatPatch {
                name: Patch::Set(ready.clone()),
                ..GeneratedCatPatch::default()
            },
        })
        .collect();
    request.atomic(mutations).await?;
    let update = tokio::time::timeout(
        Duration::from_secs(5),
        request.next_subscription(&mut snapshot.subscription),
    )
    .await?
    .ok_or("missing update")??;
    let [ProjectedChange::Updated(record)] = update.changes.as_slice() else {
        return Err("expected a projected update".into());
    };
    assert_eq!(record.id, mochi.id);
    assert_eq!(bson::to_document(&record.data)?, doc! { "name": "Ready" });

    request.remove(mochi.id.clone()).await?;
    let deleted = tokio::time::timeout(
        Duration::from_secs(5),
        request.next_subscription(&mut snapshot.subscription),
    )
    .await?
    .ok_or("missing deletion")??;
    assert!(
        matches!(deleted.changes.as_slice(), [ProjectedChange::Deleted { id, incarnation }]
        if id == &mochi.id && incarnation == &mochi.metadata.incarnation)
    );
    database.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires FIREHAWK_MONGODB_URI pointing to an isolated MongoDB instance"]
async fn visibility_denial_and_cancelled_policy_checks_do_not_leak_or_drop_changes() -> Result<()> {
    let database = database().await?;
    let (publication, engine) = setup(&database).await?;
    let viewer = Viewer::default();
    let request = engine.with_context(&viewer);
    let mochi = request.create(input("north", "quiet", "Mochi")?).await?;
    let by_id = || GeneratedCatChannel::Id {
        id: mochi.id.clone(),
    };
    let denied = GeneratedCatProjection {
        name: false,
        note: true,
    };
    assert!(matches!(
        request
            .subscribe(&publication, by_id(), denied, NonZeroUsize::MIN)
            .await,
        Err(Error::Forbidden)
    ));
    let mut snapshot = request
        .subscribe(
            &publication,
            by_id(),
            GeneratedCatProjection::default(),
            NonZeroUsize::MIN,
        )
        .await?;
    request
        .patch(mochi.id.clone(), GeneratedCatPatch::default())
        .await?;

    viewer.pause.store(true, Ordering::Relaxed);
    {
        let mut pending = pin!(request.next_subscription(&mut snapshot.subscription));
        poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    viewer.pause.store(false, Ordering::Relaxed);
    let update = tokio::time::timeout(
        Duration::from_secs(5),
        request.next_subscription(&mut snapshot.subscription),
    )
    .await?
    .ok_or("missing update")??;
    let [ProjectedChange::Updated(record)] = update.changes.as_slice() else {
        return Err("expected update".into());
    };
    assert_eq!(bson::to_document(&record.data)?, doc! {});

    request
        .patch(mochi.id.clone(), GeneratedCatPatch::default())
        .await?;
    viewer.revoked.store(true, Ordering::Relaxed);
    let next = request.next_subscription(&mut snapshot.subscription).await;
    assert!(matches!(
        next,
        Some(Err(SubscriptionEnd::Policy(PolicyError::Forbidden)))
    ));
    assert!(
        request
            .next_subscription(&mut snapshot.subscription)
            .await
            .is_none()
    );
    database.drop().await?;
    Ok(())
}
