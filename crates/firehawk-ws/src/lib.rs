mod socket;

use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    pin::Pin,
};

use firehawk::Error;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;

pub use socket::{configure, serve, serve_with_events};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcError {
    InvalidRequest,
    InvalidInput,
    UnknownRoute,
    Forbidden,
    NotFound,
    Conflict,
    AlreadyExists,
    RevisionExhausted,
    Unsupported,
    Internal,
    OutcomeUnknown,
}

impl<E> From<Error<E>> for RpcError {
    fn from(error: Error<E>) -> Self {
        match error {
            Error::Validation(_) => Self::InvalidInput,
            Error::Forbidden => Self::Forbidden,
            Error::NotFound => Self::NotFound,
            Error::Conflict { .. } => Self::Conflict,
            Error::AlreadyExists => Self::AlreadyExists,
            Error::RevisionExhausted => Self::RevisionExhausted,
            Error::Unsupported(_) => Self::Unsupported,
            Error::Policy(_) | Error::PublicationUnavailable => Self::Internal,
            Error::Storage(_) | Error::InvalidResponse(_) | Error::PublicationFailed => {
                Self::OutcomeUnknown
            }
        }
    }
}

pub trait Procedure<C>: Send + Sync {
    const ROUTE: &'static str;
    type Input: DeserializeOwned + Send;
    type Output: Serialize + Send;

    fn call(
        context: &C,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, RpcError>> + Send;
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: String,
    route: String,
    input: Box<RawValue>,
}

impl Request {
    fn parse(text: &str) -> Result<Self, RpcError> {
        let request: Self = serde_json::from_str(text).map_err(|_| RpcError::InvalidRequest)?;
        if request.id.is_empty() || request.id.len() > 128 || request.route.is_empty() {
            return Err(RpcError::InvalidRequest);
        }
        Ok(request)
    }
}

#[derive(Serialize)]
struct Response {
    id: Option<String>,
    #[serde(flatten)]
    outcome: Outcome,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Outcome {
    Ok { result: Box<RawValue> },
    Error { error: RpcError },
}

impl Response {
    const fn invalid_request() -> Self {
        Self {
            id: None,
            outcome: Outcome::Error {
                error: RpcError::InvalidRequest,
            },
        }
    }
}

type HandlerFuture<'a> = Pin<Box<dyn Future<Output = Result<Box<RawValue>, RpcError>> + Send + 'a>>;
type Handler<C> = for<'a> fn(&'a C, Box<RawValue>) -> HandlerFuture<'a>;

pub struct Router<C> {
    routes: HashMap<&'static str, Handler<C>>,
}

impl<C> Default for Router<C> {
    fn default() -> Self {
        Self {
            routes: HashMap::new(),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct DuplicateRoute(pub &'static str);

impl std::fmt::Display for DuplicateRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "duplicate route: {}", self.0)
    }
}

impl std::error::Error for DuplicateRoute {}

impl<C: Sync> Router<C> {
    pub fn register<P: Procedure<C>>(&mut self) -> Result<(), DuplicateRoute> {
        match self.routes.entry(P::ROUTE) {
            Entry::Occupied(_) => Err(DuplicateRoute(P::ROUTE)),
            Entry::Vacant(entry) => {
                entry.insert(invoke::<C, P>);
                Ok(())
            }
        }
    }

    async fn dispatch(&self, context: &C, request: Request) -> Response {
        let outcome = match self.routes.get(request.route.as_str()) {
            Some(handler) => handler(context, request.input).await,
            None => Err(RpcError::UnknownRoute),
        };
        Response {
            id: Some(request.id),
            outcome: match outcome {
                Ok(result) => Outcome::Ok { result },
                Err(error) => Outcome::Error { error },
            },
        }
    }

    /// Handles one JSON message using an application-authenticated context.
    pub async fn handle(&self, context: &C, text: &str) -> Result<String, serde_json::Error> {
        let response = match Request::parse(text) {
            Ok(request) => self.dispatch(context, request).await,
            Err(_) => Response::invalid_request(),
        };
        serde_json::to_string(&response)
    }
}

fn invoke<C: Sync, P: Procedure<C>>(context: &C, input: Box<RawValue>) -> HandlerFuture<'_> {
    Box::pin(async move {
        let input = serde_json::from_str(input.get()).map_err(|_| RpcError::InvalidInput)?;
        let output = P::call(context, input).await?;
        serde_json::value::to_raw_value(&output).map_err(|_| RpcError::OutcomeUnknown)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    struct Add;
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input {
        value: u32,
    }

    impl Procedure<u32> for Add {
        const ROUTE: &'static str = "add";
        type Input = Input;
        type Output = u32;

        fn call(context: &u32, input: Input) -> impl Future<Output = Result<u32, RpcError>> + Send {
            std::future::ready(
                context
                    .checked_add(input.value)
                    .ok_or(RpcError::InvalidInput),
            )
        }
    }

    #[tokio::test]
    async fn typed_dispatch_preserves_correlation_and_rejects_malformed_inputs() {
        let mut router = Router::default();
        router.register::<Add>().expect("route");
        assert_eq!(router.register::<Add>(), Err(DuplicateRoute("add")));
        for (message, expected) in [
            (
                r#"{"id":"a","route":"add","input":{"value":3}}"#,
                json!({"id":"a","status":"ok","result":5}),
            ),
            (
                r#"{"id":"b","route":"add","input":{"value":1,"value":2}}"#,
                json!({"id":"b","status":"error","error":"invalid_input"}),
            ),
            (
                r#"{"id":"c","route":"missing","input":null}"#,
                json!({"id":"c","status":"error","error":"unknown_route"}),
            ),
            (
                r#"{"id":"d","route":"add","input":{"value":3},"owner":"other"}"#,
                json!({"id":null,"status":"error","error":"invalid_request"}),
            ),
        ] {
            let response = router.handle(&2, message).await.expect("response");
            assert_eq!(
                serde_json::from_str::<Value>(&response).expect("JSON"),
                expected
            );
        }
    }
}
