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
    let message = tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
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
