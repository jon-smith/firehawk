mod policy;
pub use policy::AllowAll;

use std::{
    future::Future,
    task::{Context, Poll, Waker},
};

#[expect(
    clippy::expect_used,
    reason = "test-only helper for immediately ready fixtures"
)]
pub fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let result = match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(result) => Some(result),
        Poll::Pending => None,
    };
    result.expect("the test fixture never suspends")
}
