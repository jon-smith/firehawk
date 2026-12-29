use std::{
    collections::HashMap,
    convert::Infallible,
    future::{Future, ready},
    num::{NonZeroU16, NonZeroUsize},
    sync::Arc,
    time::Duration,
};

use firehawk::{
    Existing, Policy, PolicyError, Query, Schema, SchemaService, Service, ServiceEngine,
    ServiceQuery, ServiceRecord, StateRequirement, UpdateCheck, UpsertCondition, UpsertPolicy,
    UpsertService, WriteTarget,
    subscription::{
        Change, Feed, ProjectedChange, PublicationCoordinator, PublishingStorage, Subscription,
        SubscriptionPolicy,
    },
};
use firehawk_mongo::{
    MongoError, MongoQuery, MongoSchema, MongoStorage, MongoUpsertSchema, MongoWriteSchema,
};
use firehawk_ws::{Procedure, RpcError};
use futures_util::stream;
use mongodb::{
    Database, IndexModel,
    bson::{Document, doc},
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, mpsc, watch};
use uuid::Uuid;

use crate::{
    PlayerId,
    layout::{Direction, Layout, LayoutId, Tile},
    web::Connection,
};

const RECONNECT_GRACE: Duration = Duration::from_secs(10);
const CAFE_PAGE: usize = 32;

#[derive(Clone, Serialize, Deserialize)]
struct Resident {
    id: Uuid,
    kind: CatType,
    name: String,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum CatType {
    Tabby,
    Calico,
    Tuxedo,
}

#[derive(Clone, Serialize, Deserialize, Schema)]
#[firehawk(name = "cafes", id = String, serde, subscriptions)]
struct Room {
    #[firehawk(immutable, project)]
    name: String,
    #[firehawk(immutable, channel, project)]
    owner: PlayerId,
    #[firehawk(immutable, project)]
    layout: Option<LayoutId>,
    #[firehawk(project)]
    cats: Vec<Resident>,
}

struct Rooms;

impl Service for Rooms {
    type Id = String;
    type Data = Room;
    type Create = RoomCreate;
    type Update = RoomUpdate;
    type Patch = RoomPatch;
    type Filter = RoomFilter;
    type Order = ();
    type Cursor = String;

    fn schema_metadata() -> Option<firehawk::SchemaMetadata> {
        SchemaService::<Room>::schema_metadata()
    }
}

impl MongoSchema for Rooms {
    const COLLECTION: &'static str = <SchemaService<Room> as MongoSchema>::COLLECTION;

    fn query(filter: RoomFilter, (): (), after: Option<String>) -> Result<MongoQuery, MongoError> {
        let mut query = SchemaService::<Room>::query(filter, (), None)?;
        if let Some(after) = after {
            query.filter.insert("_id", doc! { "$lt": after });
        }
        query.sort = doc! { "_id": -1 };
        Ok(query)
    }

    fn cursor(record: &ServiceRecord<Self>) -> String {
        record.id.clone()
    }

    fn indexes() -> Vec<IndexModel> {
        SchemaService::<Room>::indexes()
    }
}

impl MongoWriteSchema for Rooms {
    const MUTABLE_FIELDS: &'static [&'static str] =
        <SchemaService<Room> as MongoWriteSchema>::MUTABLE_FIELDS;

    fn create_data(input: RoomCreate) -> Room {
        SchemaService::<Room>::create_data(input)
    }

    fn update_fields(input: RoomUpdate) -> Result<Document, MongoError> {
        SchemaService::<Room>::update_fields(input)
    }

    fn patch_fields(input: RoomPatch) -> Result<Document, MongoError> {
        SchemaService::<Room>::patch_fields(input)
    }
}

type RoomStorage = PublishingStorage<Rooms, MongoStorage<Rooms>>;

struct RoomPolicy;

impl Policy<Rooms> for RoomPolicy {
    type Context = PlayerId;

    const UPDATE_STATE: StateRequirement = StateRequirement::Existing;

    fn before_get(
        &self,
        _: &PlayerId,
        _: &[&String],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_find(
        &self,
        _: &PlayerId,
        query: ServiceQuery<Rooms>,
    ) -> impl Future<Output = Result<ServiceQuery<Rooms>, PolicyError>> + Send {
        ready(Ok(query))
    }

    fn before_create(
        &self,
        player: &PlayerId,
        inputs: &[&RoomCreate],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(if inputs.iter().all(|input| &input.owner == player) {
            Ok(())
        } else {
            Err(PolicyError::Forbidden)
        })
    }

    fn before_update(
        &self,
        player: &PlayerId,
        inputs: &[UpdateCheck<'_, Rooms>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(if inputs.iter().all(|check| matches!(check.existing, Existing::Record(record) if &record.data.owner == player)) {
            Ok(())
        } else {
            Err(PolicyError::Forbidden)
        })
    }
}

impl SubscriptionPolicy<Rooms> for RoomPolicy {
    fn before_subscribe(
        &self,
        _: &PlayerId,
        channel: &RoomChannel,
        _: &RoomProjection,
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(if matches!(channel, RoomChannel::Id { .. }) {
            Ok(())
        } else {
            Err(PolicyError::Forbidden)
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Position {
    cafe: String,
    tile: Tile,
}

struct Positions;

impl Service for Positions {
    type Id = PlayerId;
    type Data = Position;
    type Create = Infallible;
    type Update = Infallible;
    type Patch = Infallible;
    type Filter = Infallible;
    type Order = ();
    type Cursor = PlayerId;
}

impl MongoSchema for Positions {
    const COLLECTION: &'static str = "cafe_positions";

    fn query(filter: Infallible, (): (), _: Option<PlayerId>) -> Result<MongoQuery, MongoError> {
        match filter {}
    }

    fn cursor(record: &ServiceRecord<Self>) -> PlayerId {
        record.id.clone()
    }
}

impl UpsertService for Positions {
    type Upsert = Position;
}

impl MongoUpsertSchema for Positions {
    fn upsert_data(input: Position) -> Position {
        input
    }
}

struct PositionPolicy;

impl Policy<Positions> for PositionPolicy {
    type Context = PlayerId;
}

impl UpsertPolicy<Positions> for PositionPolicy {
    fn before_upsert(
        &self,
        player: &PlayerId,
        id: &PlayerId,
        _: UpsertCondition,
        _: &Position,
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(if player == id {
            Ok(())
        } else {
            Err(PolicyError::Forbidden)
        })
    }
}

#[derive(Clone, Serialize)]
struct Avatar {
    id: Uuid,
    owner: bool,
    tile: Tile,
}

struct Visit {
    cafe: String,
    layout: LayoutId,
    connection: Uuid,
    request: Uuid,
    avatar: Avatar,
    expires: Option<tokio::time::Instant>,
    _feed: watch::Sender<()>,
}

#[derive(Default)]
struct Presence {
    players: HashMap<PlayerId, Visit>,
    rooms: HashMap<String, watch::Sender<Vec<Avatar>>>,
}

impl Presence {
    fn publish(&mut self, cafe: &str) {
        let avatars: Vec<_> = self
            .players
            .values()
            .filter(|visit| visit.cafe == cafe)
            .map(|visit| visit.avatar.clone())
            .collect();
        if let Some(sender) = self.rooms.get(cafe) {
            let empty = avatars.is_empty();
            sender.send_replace(avatars);
            if empty {
                self.rooms.remove(cafe);
            }
        }
    }
}

pub struct World {
    rooms: ServiceEngine<Rooms, RoomStorage, RoomPolicy>,
    publication: Arc<PublicationCoordinator<Rooms>>,
    positions: ServiceEngine<Positions, MongoStorage<Positions>, PositionPolicy>,
    presence: Mutex<Presence>,
    classic_layout: Layout,
    loft_layout: Layout,
}

impl World {
    pub async fn new(database: &Database) -> Result<Self, MongoError> {
        let classic_layout =
            Layout::load(LayoutId::Classic).map_err(MongoError::InvalidConfiguration)?;
        let loft_layout = Layout::load(LayoutId::Loft).map_err(MongoError::InvalidConfiguration)?;
        let publication = Arc::new(PublicationCoordinator::new(
            NonZeroU16::new(64).unwrap_or(NonZeroU16::MIN),
        ));
        let rooms =
            PublishingStorage::new(MongoStorage::new(database).await?, Arc::clone(&publication));
        Ok(Self {
            rooms: ServiceEngine::new(rooms, RoomPolicy),
            publication,
            positions: ServiceEngine::new(MongoStorage::new(database).await?, PositionPolicy),
            presence: Mutex::default(),
            classic_layout,
            loft_layout,
        })
    }

    const fn layout(&self, id: LayoutId) -> &Layout {
        match id {
            LayoutId::Classic => &self.classic_layout,
            LayoutId::Loft => &self.loft_layout,
        }
    }

    async fn save(&self, player: &PlayerId, cafe: String, tile: Tile) -> Result<(), RpcError> {
        self.positions
            .with_context(player)
            .upsert(
                player.clone(),
                UpsertCondition::Unconditional,
                Position { cafe, tile },
            )
            .await?;
        Ok(())
    }

    pub async fn disconnected(self: &Arc<Self>, player: PlayerId, connection: Uuid) {
        let mut presence = self.presence.lock().await;
        let Some(visit) = presence
            .players
            .get_mut(&player)
            .filter(|visit| visit.connection == connection)
        else {
            return;
        };
        let expires = tokio::time::Instant::now() + RECONNECT_GRACE;
        visit.expires = Some(expires);
        drop(presence);
        let world = Arc::clone(self);
        tokio::spawn(async move {
            tokio::time::sleep_until(expires).await;
            let mut presence = world.presence.lock().await;
            if presence.players.get(&player).is_some_and(|visit| {
                visit.connection == connection && visit.expires == Some(expires)
            }) && let Some(visit) = presence.players.remove(&player)
            {
                presence.publish(&visit.cafe);
            }
        });
    }
}

#[derive(Serialize)]
struct RoomView {
    id: String,
    name: String,
    cats: Vec<Resident>,
    layout: LayoutId,
    owned: bool,
}

fn view(id: String, room: Room, player: &PlayerId) -> RoomView {
    RoomView {
        id,
        name: room.name,
        cats: room.cats,
        layout: room.layout.unwrap_or_default(),
        owned: &room.owner == player,
    }
}

fn projected(
    record: firehawk::subscription::ProjectedRecord<Rooms>,
    player: &PlayerId,
) -> Result<RoomView, RpcError> {
    let RoomProjected {
        name: Some(name),
        owner: Some(owner),
        cats: Some(cats),
        layout: Some(layout),
    } = record.data
    else {
        return Err(RpcError::Internal);
    };
    Ok(view(
        record.id,
        Room {
            name,
            owner,
            layout,
            cats,
        },
        player,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListInput {
    after: Option<String>,
}

#[derive(Serialize)]
struct DirectoryEntry {
    id: String,
    name: String,
    owned: bool,
}

fn directory_entry(id: String, room: &Room, player: &PlayerId) -> DirectoryEntry {
    DirectoryEntry {
        id,
        name: room.name.clone(),
        owned: &room.owner == player,
    }
}

#[derive(Serialize)]
struct RoomPage {
    items: Vec<DirectoryEntry>,
    next: Option<String>,
}

struct List;
impl Procedure<Connection> for List {
    const ROUTE: &'static str = "cafes.list";
    type Input = ListInput;
    type Output = RoomPage;

    async fn call(context: &Connection, input: ListInput) -> Result<RoomPage, RpcError> {
        Ok(directory_page(&context.cafe.world, &context.player, input.after).await?)
    }
}

async fn directory_page(
    world: &World,
    player: &PlayerId,
    after: Option<String>,
) -> Result<RoomPage, firehawk::Error<MongoError>> {
    let page = world
        .rooms
        .with_context(player)
        .find(Query {
            filter: RoomFilter::default(),
            order: (),
            limit: NonZeroUsize::new(CAFE_PAGE).unwrap_or(NonZeroUsize::MIN),
            after,
        })
        .await?;
    Ok(RoomPage {
        next: page.next,
        items: page
            .items
            .into_iter()
            .map(|record| directory_entry(record.id, &record.data, player))
            .collect(),
    })
}

pub struct DirectoryFeed {
    request: Uuid,
    feed: Feed<Rooms>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectoryInput {
    request: Option<Uuid>,
}

struct WatchDirectory;

impl Procedure<Connection> for WatchDirectory {
    const ROUTE: &'static str = "cafes.watch_directory";
    type Input = DirectoryInput;
    type Output = Option<RoomPage>;

    async fn call(context: &Connection, input: DirectoryInput) -> Result<Self::Output, RpcError> {
        let (feed, page) = if let Some(request) = input.request {
            let world = &context.cafe.world;
            let snapshot = world
                .publication
                .snapshot(directory_page(world, &context.player, None))
                .await?;
            (
                Some(DirectoryFeed {
                    request,
                    feed: snapshot.feed,
                }),
                Some(snapshot.value),
            )
        } else {
            (None, None)
        };
        context
            .directory
            .try_send(feed)
            .map_err(|_| RpcError::Internal)?;
        Ok(page)
    }
}

#[derive(Serialize)]
pub struct DirectoryEvent {
    request: Uuid,
    #[serde(flatten)]
    update: DirectoryUpdate,
}

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum DirectoryUpdate {
    DirectoryCreated { rooms: Vec<DirectoryEntry> },
    DirectoryGap,
}

impl DirectoryFeed {
    async fn next(&mut self, player: &PlayerId) -> DirectoryUpdate {
        while let Some(Ok(publication)) = self.feed.next().await {
            let rooms: Vec<_> = publication
                .changes
                .iter()
                .filter_map(|change| {
                    if let Change::Created(record) = change {
                        Some(directory_entry(record.id.clone(), &record.data, player))
                    } else {
                        None
                    }
                })
                .collect();
            if !rooms.is_empty() {
                return DirectoryUpdate::DirectoryCreated { rooms };
            }
        }
        DirectoryUpdate::DirectoryGap
    }
}

pub fn directory_events(
    feeds: mpsc::Receiver<Option<DirectoryFeed>>,
    player: PlayerId,
) -> impl futures_util::Stream<Item = DirectoryEvent> {
    stream::unfold(
        (feeds, player, None::<DirectoryFeed>),
        |(mut feeds, player, mut active)| async move {
            loop {
                let Some(feed) = &mut active else {
                    active = feeds.recv().await?;
                    continue;
                };
                let update = tokio::select! {
                    biased;
                    next = feeds.recv() => {
                        active = next?;
                        continue;
                    }
                    update = feed.next(&player) => update,
                };
                let request = feed.request;
                if matches!(update, DirectoryUpdate::DirectoryGap) {
                    active = None;
                }
                return Some((DirectoryEvent { request, update }, (feeds, player, active)));
            }
        },
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateInput {
    name: String,
    #[serde(default)]
    layout: LayoutId,
}

fn name(value: &str) -> Result<String, RpcError> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > 40 || value.chars().any(char::is_control) {
        return Err(RpcError::InvalidInput);
    }
    Ok(value.to_owned())
}

struct Create;
impl Procedure<Connection> for Create {
    const ROUTE: &'static str = "cafes.create";
    type Input = CreateInput;
    type Output = RoomView;

    async fn call(context: &Connection, input: CreateInput) -> Result<RoomView, RpcError> {
        let world = &context.cafe.world;
        let cats = world
            .layout(input.layout)
            .cat_spots
            .iter()
            .map(|_| {
                let id = Uuid::new_v4();
                Resident {
                    id,
                    kind: match id.as_bytes().first().copied().unwrap_or_default() % 3 {
                        0 => CatType::Tabby,
                        1 => CatType::Calico,
                        _ => CatType::Tuxedo,
                    },
                    name: String::new(),
                }
            })
            .collect();
        let record = context
            .cafe
            .world
            .rooms
            .with_context(&context.player)
            .create(RoomCreate {
                name: name(&input.name)?,
                owner: context.player.clone(),
                layout: Some(input.layout),
                cats,
            })
            .await?;
        Ok(view(record.id, record.data, &context.player))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EnterInput {
    cafe: String,
    request: Uuid,
}

#[derive(Serialize)]
struct RoomSnapshot {
    room: RoomView,
    avatar: Uuid,
    players: Vec<Avatar>,
}

pub struct RoomFeed {
    request: Uuid,
    room: Subscription<Rooms>,
    players: watch::Receiver<Vec<Avatar>>,
    visit: watch::Receiver<()>,
}

struct Enter;
impl Procedure<Connection> for Enter {
    const ROUTE: &'static str = "cafes.subscribe";
    type Input = EnterInput;
    type Output = RoomSnapshot;

    async fn call(context: &Connection, input: EnterInput) -> Result<RoomSnapshot, RpcError> {
        let world = &context.cafe.world;
        let mut presence = world.presence.lock().await;
        let permit = context
            .rooms
            .try_reserve()
            .map_err(|_| RpcError::Internal)?;
        let mut snapshot = world
            .rooms
            .with_context(&context.player)
            .subscribe(
                &world.publication,
                RoomChannel::Id {
                    id: input.cafe.clone(),
                },
                RoomProjection {
                    name: true,
                    owner: true,
                    cats: true,
                    layout: true,
                },
                NonZeroUsize::MIN,
            )
            .await?;
        let room = projected(
            snapshot.records.pop().ok_or(RpcError::Internal)?,
            &context.player,
        )?;
        let resumed = presence.players.get(&context.player).filter(|visit| {
            visit.cafe == input.cafe
                && visit
                    .expires
                    .is_none_or(|until| until > tokio::time::Instant::now())
        });
        let avatar = if let Some(visit) = resumed {
            visit.avatar.clone()
        } else {
            let tile = world.layout(room.layout).entrance.clone();
            world
                .save(&context.player, input.cafe.clone(), tile.clone())
                .await?;
            Avatar {
                id: Uuid::new_v4(),
                owner: room.owned,
                tile,
            }
        };
        let (feed, visit) = watch::channel(());
        let previous = presence.players.insert(
            context.player.clone(),
            Visit {
                cafe: input.cafe.clone(),
                layout: room.layout,
                connection: context.id,
                request: input.request,
                avatar: avatar.clone(),
                expires: None,
                _feed: feed,
            },
        );
        if let Some(previous) = previous.filter(|visit| visit.cafe != input.cafe) {
            presence.publish(&previous.cafe);
        }
        let mut players = presence
            .rooms
            .entry(input.cafe.clone())
            .or_insert_with(|| watch::channel(Vec::new()).0)
            .subscribe();
        presence.publish(&input.cafe);
        let current = players.borrow_and_update().clone();
        permit.send(RoomFeed {
            request: input.request,
            room: snapshot.subscription,
            players,
            visit,
        });
        drop(presence);
        Ok(RoomSnapshot {
            room,
            avatar: avatar.id,
            players: current,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveInput {
    request: Uuid,
    direction: Direction,
}

fn active_visit<'a>(
    presence: &'a mut Presence,
    context: &Connection,
    request: Uuid,
) -> Result<&'a mut Visit, RpcError> {
    presence
        .players
        .get_mut(&context.player)
        .filter(|visit| visit.connection == context.id && visit.request == request)
        .ok_or(RpcError::Conflict)
}

struct Move;
impl Procedure<Connection> for Move {
    const ROUTE: &'static str = "cafes.move";
    type Input = MoveInput;
    type Output = ();

    async fn call(context: &Connection, input: MoveInput) -> Result<(), RpcError> {
        let world = &context.cafe.world;
        let mut presence = world.presence.lock().await;
        let visit = active_visit(&mut presence, context, input.request)?;
        if let Some(tile) = world
            .layout(visit.layout)
            .step(&visit.avatar.tile, input.direction)
            && tile != visit.avatar.tile
        {
            let cafe = visit.cafe.clone();
            world
                .save(&context.player, cafe.clone(), tile.clone())
                .await?;
            visit.avatar.tile = tile;
            presence.publish(&cafe);
        }
        drop(presence);
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RenameInput {
    request: Uuid,
    cat: Uuid,
    name: String,
}

struct Rename;
impl Procedure<Connection> for Rename {
    const ROUTE: &'static str = "cafes.rename";
    type Input = RenameInput;
    type Output = ();

    async fn call(context: &Connection, input: RenameInput) -> Result<(), RpcError> {
        let world = &context.cafe.world;
        let mut presence = world.presence.lock().await;
        let cafe = active_visit(&mut presence, context, input.request)?
            .cafe
            .clone();
        drop(presence);
        let rooms = world.rooms.with_context(&context.player);
        let record = rooms.get(&cafe).await?;
        if record.data.owner != context.player {
            return Err(RpcError::Forbidden);
        }
        let mut cats = record.data.cats;
        cats.iter_mut()
            .find(|cat| cat.id == input.cat)
            .ok_or(RpcError::InvalidInput)?
            .name = name(&input.name)?;
        rooms
            .update(
                WriteTarget::at_revision(record.id, record.metadata.revision),
                RoomUpdate { cats },
            )
            .await?;
        Ok(())
    }
}

#[derive(Serialize)]
pub struct RoomEvent {
    request: Uuid,
    #[serde(flatten)]
    update: RoomUpdateEvent,
}

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum RoomUpdateEvent {
    RoomUpdated { room: RoomView },
    PlayersUpdated { players: Vec<Avatar> },
    RoomGap,
}

pub fn events(
    feeds: mpsc::Receiver<RoomFeed>,
    cafe: Arc<crate::Cafe>,
    player: PlayerId,
) -> impl futures_util::Stream<Item = RoomEvent> {
    stream::unfold(
        (feeds, cafe, player, None::<RoomFeed>),
        |(mut feeds, cafe, player, mut active)| async move {
            loop {
                let update = if let Some(feed) = active.as_mut() {
                    let request = cafe.world.rooms.with_context(&player);
                    tokio::select! {
                        biased;
                        next = feeds.recv() => {
                            active = Some(next?);
                            continue;
                        }
                        _ = feed.visit.changed() => {
                            active = None;
                            continue;
                        }
                        changed = feed.players.changed() => {
                            if changed.is_ok() {
                                RoomUpdateEvent::PlayersUpdated { players: feed.players.borrow_and_update().clone() }
                            } else {
                                RoomUpdateEvent::PlayersUpdated { players: Vec::new() }
                            }
                        }
                        next = request.next_subscription(&mut feed.room) => {
                            next.and_then(Result::ok).and_then(|publication| {
                                publication.changes.into_iter().find_map(|change| match change {
                                    ProjectedChange::Created(record) | ProjectedChange::Updated(record) => projected(record, &player).ok(),
                                    ProjectedChange::Deleted { .. } => None,
                                })
                            }).map_or(RoomUpdateEvent::RoomGap, |room| RoomUpdateEvent::RoomUpdated { room })
                        }
                    }
                } else {
                    active = Some(feeds.recv().await?);
                    continue;
                };
                let request = active.as_ref()?.request;
                if matches!(update, RoomUpdateEvent::RoomGap)
                    || active.as_ref()?.players.has_changed().is_err()
                {
                    active = None;
                }
                return Some((RoomEvent { request, update }, (feeds, cafe, player, active)));
            }
        },
    )
}

pub fn register(
    router: &mut firehawk_ws::Router<Connection>,
) -> Result<(), firehawk_ws::DuplicateRoute> {
    router.register::<List>()?;
    router.register::<WatchDirectory>()?;
    router.register::<Create>()?;
    router.register::<Enter>()?;
    router.register::<Move>()?;
    router.register::<Rename>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_cafes_use_the_classic_layout() -> Result<(), Box<dyn std::error::Error>> {
        let room: Room = serde_json::from_str(r#"{"name":"Café","owner":"owner","cats":[]}"#)?;
        let owner = PlayerId::new("owner")?;
        assert!(matches!(
            view("cafe".to_owned(), room, &owner).layout,
            LayoutId::Classic
        ));
        Ok(())
    }
}
