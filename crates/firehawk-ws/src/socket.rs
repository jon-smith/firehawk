use std::{collections::HashSet, pin::pin, time::Duration};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use futures_util::{
    Stream, StreamExt,
    stream::{self, FuturesUnordered},
};
use serde::Serialize;

use crate::{Request, Response, Router};

const MAX_MESSAGE_SIZE: usize = 64 * 1024;
const MAX_IN_FLIGHT: usize = 16;
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

pub fn configure(upgrade: WebSocketUpgrade) -> WebSocketUpgrade {
    upgrade
        .max_message_size(MAX_MESSAGE_SIZE)
        .max_frame_size(MAX_MESSAGE_SIZE)
}

/// Multiplex bounded requests on an already authenticated connection.
/// Accepted requests finish after disconnect; responses may be lost.
pub async fn serve<C: Sync>(socket: WebSocket, router: &Router<C>, context: &C) {
    serve_with_events(socket, router, context, stream::pending::<()>()).await;
}

/// Sends application events alongside RPC responses. An ended event stream closes the connection.
pub async fn serve_with_events<C: Sync, E: Serialize>(
    mut socket: WebSocket,
    router: &Router<C>,
    context: &C,
    events: impl Stream<Item = E>,
) {
    let mut events = pin!(events);
    let mut active = HashSet::new();
    let mut pending = FuturesUnordered::new();
    loop {
        let text = tokio::select! {
            incoming = socket.recv(), if active.len() < MAX_IN_FLIGHT => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        match Request::parse(text.as_str()) {
                            Ok(request) => {
                                if !active.insert(request.id.clone()) {
                                    break;
                                }
                                pending.push(router.dispatch(context, request));
                                continue;
                            }
                            Err(_) => serde_json::to_string(&Response::invalid_request()),
                        }
                    }
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    _ => break,
                }
            }
            response = pending.next(), if !pending.is_empty() => {
                let Some(response) = response else { break };
                if let Some(id) = &response.id { active.remove(id); }
                serde_json::to_string(&response)
            }
            event = events.next() => {
                let Some(event) = event else { break };
                serde_json::to_string(&event)
            }
        };
        let Ok(text) = text else {
            break;
        };
        if !matches!(
            tokio::time::timeout(SEND_TIMEOUT, socket.send(Message::Text(text.into()))).await,
            Ok(Ok(()))
        ) {
            break;
        }
    }
    drop(socket);
    while pending.next().await.is_some() {}
}
