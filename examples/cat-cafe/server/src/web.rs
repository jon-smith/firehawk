use std::{num::NonZeroU64, sync::Arc, time::Duration};

use axum::{
    Router as HttpRouter,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header::ORIGIN},
    response::{IntoResponse, Response},
    routing::get,
};
use firehawk::{
    Revision, SubscriptionChannel,
    subscription::{Change, Feed},
};
use firehawk_ws::{Procedure, Router, RpcError};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::{
    Cafe, Care, Cat, PlayerId, ShiftChannel, ShiftId, ShiftRecord, Turn, TurnOutcome,
    TurnRejection, schema::Shifts,
};

pub(crate) struct Connection {
    pub(crate) cafe: Arc<Cafe>,
    pub(crate) player: PlayerId,
    pub(crate) id: Uuid,
    pub(crate) rooms: mpsc::Sender<crate::rooms::RoomFeed>,
    pub(crate) directory: mpsc::Sender<Option<crate::rooms::DirectoryFeed>>,
    subscriptions: mpsc::Sender<Subscription>,
}

#[derive(Clone)]
struct App {
    cafe: Arc<Cafe>,
    routes: Arc<Router<Connection>>,
    origin: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Authentication {
    token: Uuid,
}

fn player(token: Uuid) -> Option<PlayerId> {
    if token.get_version_num() != 4 || token.get_variant() != uuid::Variant::RFC4122 {
        return None;
    }
    PlayerId::new(format!(
        "anonymous:{}",
        hex::encode(Sha256::digest(token.as_bytes()))
    ))
    .ok()
}

async fn authenticate(socket: &mut WebSocket) -> Option<PlayerId> {
    let Some(Ok(Message::Text(text))) = socket.recv().await else {
        return None;
    };
    let authentication: Authentication = serde_json::from_str(text.as_str()).ok()?;
    let player = player(authentication.token)?;
    socket
        .send(Message::Text(r#"{"authenticated":true}"#.into()))
        .await
        .ok()?;
    Some(player)
}

async fn connect(
    State(app): State<App>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if headers.get(ORIGIN).and_then(|origin| origin.to_str().ok()) != Some(app.origin.as_str()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    firehawk_ws::configure(upgrade).on_upgrade(move |mut socket| async move {
        let Ok(Some(player)) =
            tokio::time::timeout(Duration::from_secs(5), authenticate(&mut socket)).await
        else {
            return;
        };
        let (subscriptions, changes) = mpsc::channel(1);
        let (rooms, room_feeds) = mpsc::channel(1);
        let (directory, directory_feeds) = mpsc::channel(1);
        let events = stream::select(
            shift_events(changes, player.clone()).map(Event::Shift),
            crate::rooms::events(room_feeds, Arc::clone(&app.cafe), player.clone())
                .map(Event::Room),
        );
        let events = stream::select(
            events,
            crate::rooms::directory_events(directory_feeds, player.clone()).map(Event::Directory),
        );
        let context = Connection {
            cafe: app.cafe,
            player,
            subscriptions,
            id: Uuid::new_v4(),
            rooms,
            directory,
        };
        firehawk_ws::serve_with_events(socket, &app.routes, &context, events).await;
        context
            .cafe
            .world
            .disconnected(context.player, context.id)
            .await;
    })
}

#[derive(Serialize)]
#[serde(untagged)]
enum Event {
    Shift(ShiftEvent),
    Room(crate::rooms::RoomEvent),
    Directory(crate::rooms::DirectoryEvent),
}

#[derive(Serialize)]
struct ShiftView {
    id: ShiftId,
    revision: String,
    visits: Vec<Cat>,
    visitor: Option<Cat>,
    needs: NeedsView,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct NeedsView {
    miso: Option<Care>,
    mochi: Option<Care>,
    nori: Option<Care>,
}

impl From<ShiftRecord> for ShiftView {
    fn from(record: ShiftRecord) -> Self {
        Self::from(&record)
    }
}

impl From<&ShiftRecord> for ShiftView {
    fn from(record: &ShiftRecord) -> Self {
        let game = record.data.game();
        Self {
            id: record.id.clone(),
            revision: record.metadata.revision.get().to_string(),
            visits: game.visits().to_vec(),
            visitor: game.visitor(),
            needs: NeedsView {
                miso: game.need(Cat::Miso),
                mochi: game.need(Cat::Mochi),
                nori: game.need(Cat::Nori),
            },
        }
    }
}

struct OpenShift;

impl Procedure<Connection> for OpenShift {
    const ROUTE: &'static str = "cat_cafe_shifts.open_shift";
    type Input = ();
    type Output = ShiftView;

    async fn call(context: &Connection, (): ()) -> Result<ShiftView, RpcError> {
        Ok(context
            .cafe
            .with_player(&context.player)
            .open_shift()
            .await?
            .into())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetInput {
    id: ShiftId,
}

struct GetShift;

impl Procedure<Connection> for GetShift {
    const ROUTE: &'static str = "cat_cafe_shifts.get";
    type Input = GetInput;
    type Output = ShiftView;

    async fn call(context: &Connection, input: GetInput) -> Result<ShiftView, RpcError> {
        Ok(context
            .cafe
            .with_player(&context.player)
            .get_shift(&input.id)
            .await?
            .into())
    }
}

struct Subscription {
    channel: ShiftChannel,
    feed: Feed<Shifts>,
}

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum ShiftEvent {
    ShiftUpdated { shift: ShiftView },
    SubscriptionGap,
}

impl Subscription {
    async fn next(&mut self, owner: &ShiftChannel) -> Option<ShiftEvent> {
        while let Some(update) = self.feed.next().await {
            let Ok(publication) = update else {
                return Some(ShiftEvent::SubscriptionGap);
            };
            for change in publication.changes.iter() {
                if let Change::Updated(record) = change
                    && self.channel.matches(record)
                    && owner.matches(record)
                {
                    return Some(ShiftEvent::ShiftUpdated {
                        shift: record.into(),
                    });
                }
            }
        }
        None
    }
}

fn shift_events(
    changes: mpsc::Receiver<Subscription>,
    player: PlayerId,
) -> impl futures_util::Stream<Item = ShiftEvent> {
    let owner = ShiftChannel::ByOwner { owner: player };
    stream::unfold(
        (changes, owner, None::<Subscription>),
        |(mut changes, owner, mut current)| async move {
            loop {
                if let Some(subscription) = &mut current {
                    tokio::select! {
                        biased;
                        next = changes.recv() => current = Some(next?),
                        event = subscription.next(&owner) => {
                            let event = event?;
                            return Some((event, (changes, owner, current)));
                        }
                    }
                } else {
                    current = Some(changes.recv().await?);
                }
            }
        },
    )
}

struct SubscribeShift;

impl Procedure<Connection> for SubscribeShift {
    const ROUTE: &'static str = "cat_cafe_shifts.subscribe";
    type Input = GetInput;
    type Output = ShiftView;

    async fn call(context: &Connection, input: GetInput) -> Result<ShiftView, RpcError> {
        let player = context.cafe.with_player(&context.player);
        let snapshot = context
            .cafe
            .publication
            .snapshot(player.get_shift(&input.id))
            .await?;
        context
            .subscriptions
            .try_send(Subscription {
                channel: ShiftChannel::Id { id: input.id },
                feed: snapshot.feed,
            })
            .map_err(|_| RpcError::Internal)?;
        Ok(snapshot.value.into())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlayInput {
    id: ShiftId,
    #[serde(deserialize_with = "revision_from_string")]
    revision: Revision,
    turn: Turn,
}

fn revision_from_string<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Revision, D::Error> {
    String::deserialize(deserializer)?
        .parse::<NonZeroU64>()
        .map(Revision::new)
        .map_err(serde::de::Error::custom)
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TurnView {
    Played {
        shift: ShiftView,
    },
    Rejected {
        shift: ShiftView,
        reason: TurnRejection,
    },
}

struct PlayTurn;

impl Procedure<Connection> for PlayTurn {
    const ROUTE: &'static str = "cat_cafe_shifts.play_turn";
    type Input = PlayInput;
    type Output = TurnView;

    async fn call(context: &Connection, input: PlayInput) -> Result<TurnView, RpcError> {
        let outcome = context
            .cafe
            .with_player(&context.player)
            .play_turn(&input.id, input.revision, input.turn)
            .await?;
        Ok(match outcome {
            TurnOutcome::Played(shift) => TurnView::Played {
                shift: shift.into(),
            },
            TurnOutcome::Rejected { shift, reason } => TurnView::Rejected {
                shift: shift.into(),
                reason,
            },
        })
    }
}

/// Local example: the random bearer token represents an anonymous player, not an account.
pub fn app(cafe: Cafe, origin: String) -> Result<HttpRouter, firehawk_ws::DuplicateRoute> {
    let mut routes = Router::default();
    crate::rooms::register(&mut routes)?;
    routes.register::<OpenShift>()?;
    routes.register::<GetShift>()?;
    routes.register::<SubscribeShift>()?;
    routes.register::<PlayTurn>()?;
    Ok(HttpRouter::new()
        .route("/ws", get(connect))
        .with_state(App {
            cafe: Arc::new(cafe),
            routes: Arc::new(routes),
            origin,
        }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_stored_shift_fields_are_available_to_generated_projections() {
        assert!(serde_json::from_str::<crate::ShiftProjection>("{}").is_ok());
        assert!(serde_json::from_str::<crate::ShiftProjection>(r#"{"game":true}"#).is_err());
        assert!(serde_json::from_str::<crate::ShiftProjection>("null").is_err());
    }

    #[test]
    fn revision_is_lossless_and_token_is_not_the_stored_owner() {
        let input: PlayInput = serde_json::from_str(r#"{"id":"shift","revision":"18446744073709551615","turn":{"cat":"Mochi","action":{"Care":"Play"}}}"#).expect("input");
        assert_eq!(input.revision.get(), u64::MAX);
        assert!(
            serde_json::from_str::<PlayInput>(
                r#"{"id":"shift","revision":1,"turn":{"cat":"Mochi","action":"Introduce"}}"#
            )
            .is_err()
        );
        let token = Uuid::parse_str("c7810c5f-d172-4b0d-9e6d-73a0e07c4087").expect("token");
        let owner = player(token).expect("owner");
        assert_eq!(player(token), Some(owner.clone()));
        assert!(!owner.as_str().contains(&token.to_string()));
        assert!(player(Uuid::nil()).is_none());
    }
}
