use std::{fmt, future::Future, num::NonZeroUsize, sync::Arc};

use crate::{
    Error, Incarnation, Policy, PolicyError, Query, Record, Service, ServiceRecord, Storage,
    SubscriptionChannel, SubscriptionSchema, SubscriptionScope, ValidationError,
    subscription::{Change, Cursor, Feed, Gap, Publication, PublicationCoordinator},
};

use super::ServiceRequest;

type Data<S> = <S as Service>::Data;
type Channel<S> = <Data<S> as SubscriptionSchema>::Channel;
type Projection<S> = <Data<S> as SubscriptionSchema>::Projection;
pub type ProjectedRecord<S> =
    Record<<S as Service>::Id, <Data<S> as SubscriptionSchema>::Projected>;

/// Grants access to both the channel and the requested fields. Deny by default.
/// Record-level read checks also apply to snapshots and live changes.
pub trait SubscriptionPolicy<S: Service>: Policy<S>
where
    S::Data: SubscriptionSchema<Id = S::Id, Filter = S::Filter>,
{
    fn before_subscribe(
        &self,
        _context: &Self::Context,
        _channel: &Channel<S>,
        _projection: &Projection<S>,
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        async { Err(PolicyError::Forbidden) }
    }
}

pub struct Subscription<S: Service>
where
    S::Data: SubscriptionSchema<Id = S::Id, Filter = S::Filter>,
{
    channel: Channel<S>,
    projection: Projection<S>,
    feed: Option<Feed<S>>,
    pending: Option<Arc<Publication<S>>>,
    id_only: bool,
}

pub struct SubscriptionSnapshot<S: Service>
where
    S::Data: SubscriptionSchema<Id = S::Id, Filter = S::Filter>,
{
    pub records: Vec<ProjectedRecord<S>>,
    pub cursor: Cursor,
    pub subscription: Subscription<S>,
}

pub enum ProjectedChange<S: Service>
where
    S::Data: SubscriptionSchema<Id = S::Id, Filter = S::Filter>,
{
    Created(ProjectedRecord<S>),
    Updated(ProjectedRecord<S>),
    Deleted { id: S::Id, incarnation: Incarnation },
}

pub struct ProjectedPublication<S: Service>
where
    S::Data: SubscriptionSchema<Id = S::Id, Filter = S::Filter>,
{
    pub cursor: Cursor,
    pub changes: Vec<ProjectedChange<S>>,
}

#[derive(Debug)]
pub enum SubscriptionEnd {
    Gap(Gap),
    Policy(PolicyError),
}

impl fmt::Display for SubscriptionEnd {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gap(Gap::Overflow) => formatter.write_str("subscription fell behind"),
            Self::Gap(Gap::StreamEnded) => formatter.write_str("subscription stream ended"),
            Self::Policy(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for SubscriptionEnd {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Policy(error) => Some(error),
            Self::Gap(_) => None,
        }
    }
}

impl<S, A, P> ServiceRequest<'_, S, A, P>
where
    S: Service + 'static,
    S::Data: SubscriptionSchema<Id = S::Id, Filter = S::Filter>,
    S::Id: Clone,
    S::Order: Default,
    A: Storage<S>,
    P: SubscriptionPolicy<S>,
{
    /// Authorises the channel separately from ordinary queries. Use the coordinator
    /// attached to this service's writes. Large snapshots fail before a feed is returned.
    pub async fn subscribe(
        &self,
        publication: &PublicationCoordinator<S>,
        channel: Channel<S>,
        projection: Projection<S>,
        limit: NonZeroUsize,
    ) -> Result<SubscriptionSnapshot<S>, Error<A::Error>> {
        let snapshot = publication
            .snapshot(async {
                self.policy
                    .before_subscribe(self.context, &channel, &projection)
                    .await?;
                let (records, id_only) = match channel.scope() {
                    SubscriptionScope::Id(id) => (vec![self.get(id).await?], true),
                    SubscriptionScope::Filter(filter) => {
                        let page = self
                            .storage
                            .find(Query {
                                filter,
                                order: S::Order::default(),
                                limit,
                                after: None,
                            })
                            .await?;
                        if page.next.is_some() || page.items.len() > limit.get() {
                            return Err(Error::Validation(ValidationError(
                                "subscription snapshot exceeds its record limit".into(),
                            )));
                        }
                        let records: Vec<_> = page.items.iter().collect();
                        self.policy.after_read(self.context, &records).await?;
                        (page.items, false)
                    }
                };
                if !records.iter().all(|record| channel.matches(record)) {
                    return Err(Error::InvalidResponse(
                        "subscription snapshot does not match its channel",
                    ));
                }
                Ok::<_, Error<A::Error>>((records, id_only))
            })
            .await?;
        let (records, id_only) = snapshot.value;
        let records = records
            .iter()
            .map(|record| project::<S>(record, &projection))
            .collect();
        Ok(SubscriptionSnapshot {
            records,
            cursor: snapshot.cursor,
            subscription: Subscription {
                channel,
                projection,
                feed: Some(snapshot.feed),
                pending: None,
                id_only,
            },
        })
    }

    /// Reauthorises matching changes before exposing any part of a publication.
    /// Permission failure ends the subscription and requires a fresh snapshot.
    pub async fn next_subscription(
        &self,
        subscription: &mut Subscription<S>,
    ) -> Option<Result<ProjectedPublication<S>, SubscriptionEnd>> {
        loop {
            if subscription.pending.is_none() {
                match subscription.feed.as_mut()?.next().await? {
                    Ok(publication) => subscription.pending = Some(publication),
                    Err(gap) => {
                        subscription.feed = None;
                        return Some(Err(SubscriptionEnd::Gap(gap)));
                    }
                }
            }
            // Keep the publication across cancellation while policy hooks are pending.
            let publication = subscription.pending.as_ref()?;
            let matching: Vec<_> = publication
                .changes
                .iter()
                .filter(|change| subscription.channel.matches(record(change)))
                .collect();
            if matching.is_empty() {
                subscription.pending = None;
                continue;
            }
            if let Err(error) = self.authorize_publication(subscription, &matching).await {
                subscription.feed = None;
                subscription.pending = None;
                return Some(Err(SubscriptionEnd::Policy(error)));
            }
            let selection = &subscription.projection;
            let changes = matching
                .into_iter()
                .map(|change| match change {
                    Change::Created(record) => {
                        ProjectedChange::Created(project::<S>(record, selection))
                    }
                    Change::Updated(record) => {
                        ProjectedChange::Updated(project::<S>(record, selection))
                    }
                    Change::Deleted(record) => ProjectedChange::Deleted {
                        id: record.id.clone(),
                        incarnation: record.metadata.incarnation,
                    },
                })
                .collect();
            let cursor = publication.cursor;
            subscription.pending = None;
            return Some(Ok(ProjectedPublication { cursor, changes }));
        }
    }

    async fn authorize_publication(
        &self,
        subscription: &Subscription<S>,
        changes: &[&Change<S>],
    ) -> Result<(), PolicyError> {
        self.policy
            .before_subscribe(
                self.context,
                &subscription.channel,
                &subscription.projection,
            )
            .await?;
        if subscription.id_only
            && let Some(change) = changes.first()
        {
            self.policy
                .before_get(self.context, &[&record(change).id])
                .await?;
        }
        let records: Vec<_> = changes.iter().map(|change| record(change)).collect();
        self.policy.after_read(self.context, &records).await
    }
}

const fn record<S: Service>(change: &Change<S>) -> &ServiceRecord<S> {
    match change {
        Change::Created(record) | Change::Updated(record) | Change::Deleted(record) => record,
    }
}

fn project<S>(record: &ServiceRecord<S>, selection: &Projection<S>) -> ProjectedRecord<S>
where
    S: Service,
    S::Data: SubscriptionSchema<Id = S::Id, Filter = S::Filter>,
    S::Id: Clone,
{
    Record {
        id: record.id.clone(),
        metadata: record.metadata,
        data: record.data.project(selection),
    }
}
