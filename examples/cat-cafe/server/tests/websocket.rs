use cat_cafe::{Cafe, web};
use futures_util::{SinkExt, StreamExt};
use mongodb::{Client, bson::oid::ObjectId};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const ORIGIN: &str = "http://localhost:5173";
const OWNER: &str = "c7810c5f-d172-4b0d-9e6d-73a0e07c4087";
const OTHER: &str = "b892dbbd-8c89-4db3-b7e0-d73aa19ac329";

async fn send(socket: &mut Socket, value: Value) -> TestResult<()> {
    socket.send(Message::Text(value.to_string().into())).await?;
    Ok(())
}

async fn receive(socket: &mut Socket) -> TestResult<Value> {
    let message = tokio::time::timeout(std::time::Duration::from_secs(15), socket.next())
        .await?
        .ok_or("connection closed")??;
    Ok(serde_json::from_str(message.to_text()?)?)
}

async fn connect(url: &str, token: &str) -> TestResult<Socket> {
    let mut request = url.into_client_request()?;
    request.headers_mut().insert("Origin", ORIGIN.parse()?);
    let (mut socket, _) = connect_async(request).await?;
    send(&mut socket, json!({"token": token})).await?;
    assert_eq!(receive(&mut socket).await?, json!({"authenticated":true}));
    Ok(socket)
}

async fn call(socket: &mut Socket, id: &str, route: &str, input: Value) -> TestResult<Value> {
    send(
        socket,
        json!({"id":id,"route":format!("cat_cafe_shifts.{route}"),"input":input}),
    )
    .await?;
    let response = receive(socket).await?;
    assert_eq!(response.get("id"), Some(&json!(id)));
    Ok(response)
}

#[tokio::test]
#[ignore = "requires local socket binding and FIREHAWK_MONGODB_URI"]
async fn resume_and_conflict_over_websocket() -> TestResult<()> {
    let client = Client::with_uri_str(std::env::var("FIREHAWK_MONGODB_URI")?).await?;
    let database = client.database(&format!("cat_cafe_ws_{}", ObjectId::new().to_hex()));
    let cafe = Cafe::new(&database).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}/ws", listener.local_addr()?);
    let app = web::app(cafe, ORIGIN.into())?;
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let result = exercise(&url).await;
    server.abort();
    database.drop().await?;
    result
}

async fn exercise(url: &str) -> TestResult<()> {
    assert!(connect_async(url).await.is_err());
    let mut first = connect(url, OWNER).await?;
    let opened = call(&mut first, "1", "open_shift", Value::Null).await?;
    let shift = opened.get("result").ok_or("missing shift")?;
    let id = shift.get("id").ok_or("missing ID")?;
    assert_eq!(shift.get("revision"), Some(&json!("1")));
    assert!(shift.get("owner").is_none());
    let mut second = connect(url, OWNER).await?;
    let mut foreign = connect(url, OTHER).await?;
    let request = json!({"id":id, "revision":"1","turn":{"cat":"Mochi","action":{"Care":"Play"}}});
    let left = call(&mut first, "2", "play_turn", request.clone());
    let right = call(&mut second, "3", "play_turn", request.clone());
    let (left, right) = tokio::try_join!(left, right)?;
    let successes = [&left, &right]
        .into_iter()
        .filter(|response| response.get("status") == Some(&json!("ok")))
        .count();
    assert_eq!(successes, 1);
    assert!(
        [&left, &right]
            .into_iter()
            .any(|response| response.get("error") == Some(&json!("conflict")))
    );
    assert_eq!(
        call(&mut foreign, "4", "get", json!({"id":id}))
            .await?
            .get("error"),
        Some(&json!("forbidden"))
    );
    assert_eq!(
        call(&mut foreign, "5", "play_turn", request)
            .await?
            .get("error"),
        Some(&json!("forbidden"))
    );

    // The same connection can carry independent requests without relying on response order.
    for request_id in ["get-a", "get-b"] {
        send(
            &mut second,
            json!({"id":request_id,"route":"cat_cafe_shifts.get","input":{"id":id}}),
        )
        .await?;
    }
    let one = receive(&mut second).await?;
    let two = receive(&mut second).await?;
    assert_ne!(one.get("id"), two.get("id"));
    for response in [&one, &two] {
        assert!(matches!(
            response.get("id").and_then(Value::as_str),
            Some("get-a" | "get-b")
        ));
        assert_eq!(response.get("status"), Some(&json!("ok")));
    }

    exercise_subscription(&mut first, &mut second, &mut foreign, id).await?;

    first.close(None).await?;
    let mut resumed = connect(url, OWNER).await?;
    let loaded = call(&mut resumed, "6", "get", json!({"id":id})).await?;
    let result = loaded.get("result").ok_or("missing resumed shift")?;
    assert_eq!(result.get("revision"), Some(&json!("4")));
    assert_eq!(
        result.get("needs").and_then(|needs| needs.get("Miso")),
        Some(&Value::Null)
    );
    Ok(())
}

async fn exercise_subscription(
    first: &mut Socket,
    second: &mut Socket,
    foreign: &mut Socket,
    id: &Value,
) -> TestResult<()> {
    assert_eq!(
        call(foreign, "subscribe", "subscribe", json!({"id":id}))
            .await?
            .get("error"),
        Some(&json!("forbidden"))
    );
    let snapshot = call(second, "subscribe", "subscribe", json!({"id":id})).await?;
    assert_eq!(snapshot.pointer("/result/revision"), Some(&json!("2")));
    let rejected = json!({"id":id, "revision":"2","turn":{"cat":"Mochi","action":{"Care":"Feed"}}});
    let rejected = call(first, "reject", "play_turn", rejected).await?;
    assert_eq!(rejected.pointer("/result/kind"), Some(&json!("rejected")));

    let introduce = json!({"id":id, "revision":"2","turn":{"cat":"Mochi","action":"Introduce"}});
    let played = call(first, "introduce", "play_turn", introduce).await?;
    assert_eq!(played.pointer("/result/kind"), Some(&json!("played")));
    assert_eq!(
        receive(second).await?,
        json!({"event":"shift_updated","shift":played.pointer("/result/shift").ok_or("missing played shift")?})
    );
    // A denied subscription cannot leave a live feed on the connection.
    assert_eq!(
        call(foreign, "probe", "get", json!({"id":id}))
            .await?
            .get("error"),
        Some(&json!("forbidden"))
    );

    let other = call(second, "open", "open_shift", Value::Null).await?;
    let other_id = other
        .pointer("/result/id")
        .ok_or("missing replay shift ID")?;
    assert_eq!(
        call(second, "switch", "subscribe", json!({"id":other_id}))
            .await?
            .get("result"),
        other.get("result")
    );
    let turn = json!({"id":id, "revision":"3","turn":{"cat":"Miso","action":{"Care":"Feed"}}});
    let played = call(first, "feed", "play_turn", turn).await?;
    assert_eq!(played.pointer("/result/kind"), Some(&json!("played")));
    assert_eq!(
        call(second, "probe", "get", json!({"id":other_id}))
            .await?
            .get("result"),
        other.get("result")
    );

    Ok(())
}

async fn room_call(socket: &mut Socket, route: &str, input: Value) -> TestResult<Value> {
    send(
        socket,
        json!({"id":route,"route":format!("cafes.{route}"),"input":input}),
    )
    .await?;
    loop {
        let response = receive(socket).await?;
        if response.get("id") == Some(&json!(route)) {
            return Ok(response);
        }
        assert!(response.get("event").is_some(), "{response}");
    }
}

async fn room_event(socket: &mut Socket, request: &str, event: &str) -> TestResult<Value> {
    loop {
        let response = receive(socket).await?;
        assert_eq!(
            response.get("request").and_then(Value::as_str),
            Some(request)
        );
        if response.get("event").and_then(Value::as_str) == Some(event) {
            return Ok(response);
        }
    }
}

#[tokio::test]
#[ignore = "requires local socket binding and FIREHAWK_MONGODB_URI"]
async fn shared_cafes_scope_movement_names_and_reconnects() -> TestResult<()> {
    let client = Client::with_uri_str(std::env::var("FIREHAWK_MONGODB_URI")?).await?;
    let database = client.database(&format!("cat_cafe_rooms_{}", ObjectId::new().to_hex()));
    let cafe = Cafe::new(&database).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}/ws", listener.local_addr()?);
    let app = web::app(cafe, ORIGIN.into())?;
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let result = async {
        exercise_rooms(&url).await?;
        exercise_loft(&url).await
    }
    .await;
    if result.is_ok() {
        let positions = database.collection::<mongodb::bson::Document>("cafe_positions");
        let visitor = positions
            .find_one(mongodb::bson::doc! {"_meta.revision": {"$gte": 4_i64}})
            .await?
            .ok_or("missing persisted visitor position")?;
        assert!(!visitor.contains_key("_history"));
        assert!(visitor.get_document("data")?.contains_key("tile"));
    }
    server.abort();
    database.drop().await?;
    result
}

fn players<'a>(value: &'a Value, pointer: &str) -> TestResult<&'a [Value]> {
    value
        .pointer(pointer)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| "missing players".into())
}

fn assert_tile(players: &[Value], avatar: &Value, x: u8, y: u8) {
    assert!(players.iter().any(|player| player.get("id") == Some(avatar)
        && player.get("tile") == Some(&json!({"floor":"ground", "x": x, "y": y}))));
}

async fn enter(socket: &mut Socket, cafe: &Value, request: &str) -> TestResult<Value> {
    let response = room_call(socket, "subscribe", json!({"cafe":cafe,"request":request})).await?;
    response
        .get("result")
        .cloned()
        .ok_or_else(|| format!("subscribe failed: {response}").into())
}

async fn rename(socket: &mut Socket, request: &str, cat: &Value, name: &str) -> TestResult<Value> {
    room_call(
        socket,
        "rename",
        json!({"request":request,"cat":cat,"name":name}),
    )
    .await
}

async fn exercise_directory(
    owner: &mut Socket,
    visitor: &mut Socket,
) -> TestResult<(Value, Value)> {
    let directory = uuid::Uuid::new_v4().to_string();
    let subscribed = room_call(visitor, "watch_directory", json!({"request":directory})).await?;
    assert_eq!(subscribed.pointer("/result/items"), Some(&json!([])));
    let first = room_call(owner, "create", json!({"name":"First"})).await?;
    let created = room_event(visitor, &directory, "directory_created").await?;
    assert_eq!(created.pointer("/rooms/0/name"), Some(&json!("First")));
    assert_eq!(created.pointer("/rooms/0/owned"), Some(&json!(false)));
    assert!(created.pointer("/rooms/0/cats").is_none());
    let stopped = room_call(visitor, "watch_directory", json!({"request":null})).await?;
    assert_eq!(stopped.get("status"), Some(&json!("ok")));
    let second = room_call(owner, "create", json!({"name":"Second"})).await?;
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(150), visitor.next())
            .await
            .is_err()
    );
    Ok((first, second))
}

async fn exercise_rooms(url: &str) -> TestResult<()> {
    let mut owner = connect(url, OWNER).await?;
    let mut visitor = connect(url, OTHER).await?;
    let (first, second) = exercise_directory(&mut owner, &mut visitor).await?;
    let first_id = first.pointer("/result/id").ok_or("missing café")?;
    let second_id = second.pointer("/result/id").ok_or("missing café")?;
    let cat = first.pointer("/result/cats/0/id").ok_or("missing cat")?;
    assert_eq!(
        first
            .pointer("/result/cats")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(3)
    );
    let page = room_call(&mut visitor, "list", json!({})).await?;
    assert_eq!(
        page.pointer("/result/items")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(2)
    );

    let owner_request = uuid::Uuid::new_v4().to_string();
    let visitor_request = uuid::Uuid::new_v4().to_string();
    let opened = enter(&mut owner, first_id, &owner_request).await?;
    assert_eq!(opened.pointer("/room/owned"), Some(&json!(true)));
    assert_eq!(opened.pointer("/room/layout"), Some(&json!("classic")));
    let joined = enter(&mut visitor, first_id, &visitor_request).await?;
    assert_eq!(joined.pointer("/room/owned"), Some(&json!(false)));
    assert_eq!(players(&joined, "/players")?.len(), 2);
    let avatar = joined.get("avatar").ok_or("missing avatar")?;
    let avatars = players(&joined, "/players")?;
    assert!(avatars.iter().any(
        |player| player.get("id") == Some(avatar) && player.get("owner") == Some(&json!(false))
    ));
    assert!(
        avatars
            .iter()
            .any(|player| player.get("owner") == Some(&json!(true)))
    );
    assert_tile(avatars, avatar, 8, 0);
    room_event(&mut owner, &owner_request, "players_updated").await?;

    let stepped = room_call(
        &mut visitor,
        "move",
        json!({"request":visitor_request,"direction":"Left"}),
    )
    .await?;
    assert_eq!(stepped.get("status"), Some(&json!("ok")));
    let moved = room_event(&mut owner, &owner_request, "players_updated").await?;
    assert_tile(players(&moved, "/players")?, avatar, 7, 0);

    let denied = rename(&mut visitor, &visitor_request, cat, "Bean").await?;
    assert_eq!(denied.get("error"), Some(&json!("forbidden")));
    let renamed = rename(&mut owner, &owner_request, cat, "Bean").await?;
    assert_eq!(renamed.get("status"), Some(&json!("ok")));
    let named = room_event(&mut visitor, &visitor_request, "room_updated").await?;
    assert_eq!(named.pointer("/room/cats/0/name"), Some(&json!("Bean")));

    visitor.close(None).await?;
    let mut visitor = connect(url, OTHER).await?;
    let resumed = enter(&mut visitor, first_id, &visitor_request).await?;
    assert_eq!(resumed.get("avatar"), Some(avatar));
    assert_tile(players(&resumed, "/players")?, avatar, 7, 0);
    let resumed_event = room_event(&mut owner, &owner_request, "players_updated").await?;
    assert_eq!(players(&resumed_event, "/players")?.len(), 2);

    let new_request = uuid::Uuid::new_v4().to_string();
    let switched = enter(&mut visitor, second_id, &new_request).await?;
    assert_eq!(
        switched.pointer("/players/0/tile"),
        Some(&json!({"floor":"ground","x":8,"y":0}))
    );
    assert_ne!(switched.get("avatar"), Some(avatar));
    let remaining = room_event(&mut owner, &owner_request, "players_updated").await?;
    assert_eq!(players(&remaining, "/players")?.len(), 1);

    let stale = room_call(
        &mut visitor,
        "move",
        json!({"request":visitor_request,"direction":"Right"}),
    )
    .await?;
    assert_eq!(stale.get("error"), Some(&json!("conflict")));
    let renamed = rename(&mut owner, &owner_request, cat, "Biscuit").await?;
    assert_eq!(renamed.get("status"), Some(&json!("ok")));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(150), visitor.next())
            .await
            .is_err()
    );

    let returned = enter(&mut visitor, first_id, &visitor_request).await?;
    assert_tile(
        players(&returned, "/players")?,
        returned.get("avatar").ok_or("missing avatar")?,
        8,
        0,
    );
    room_event(&mut owner, &owner_request, "players_updated").await?;
    visitor.close(None).await?;
    let expired = room_event(&mut owner, &owner_request, "players_updated").await?;
    assert_eq!(players(&expired, "/players")?.len(), 1);
    Ok(())
}

async fn exercise_loft(url: &str) -> TestResult<()> {
    let mut socket = connect(url, OWNER).await?;
    let created = room_call(
        &mut socket,
        "create",
        json!({"name":"Loft","layout":"loft"}),
    )
    .await?;
    assert_eq!(created.pointer("/result/layout"), Some(&json!("loft")));
    let cafe = created.pointer("/result/id").ok_or("missing loft")?;
    let request = uuid::Uuid::new_v4().to_string();
    let opened = enter(&mut socket, cafe, &request).await?;
    assert_eq!(
        opened.pointer("/players/0/tile"),
        Some(&json!({"floor":"ground","x":3,"y":0}))
    );

    walk(
        &mut socket,
        &request,
        ["Down", "Down", "Right", "Right", "Right", "Right"],
    )
    .await?;
    walk(&mut socket, &request, ["Up"; 6]).await?;
    let reopened = enter(&mut socket, cafe, &request).await?;
    assert_eq!(
        reopened.pointer("/players/0/tile"),
        Some(&json!({"floor":"upper","x":6,"y":2}))
    );
    assert_eq!(reopened.get("avatar"), opened.get("avatar"));

    walk(&mut socket, &request, ["Down"; 6]).await?;
    let returned = enter(&mut socket, cafe, &request).await?;
    assert_eq!(
        returned.pointer("/players/0/tile"),
        Some(&json!({"floor":"ground","x":7,"y":2}))
    );
    Ok(())
}

async fn walk<'a>(
    socket: &mut Socket,
    request: &str,
    directions: impl IntoIterator<Item = &'a str>,
) -> TestResult<()> {
    for direction in directions {
        let moved = room_call(
            socket,
            "move",
            json!({"request":request,"direction":direction}),
        )
        .await?;
        assert_eq!(moved.get("status"), Some(&json!("ok")));
    }
    Ok(())
}
