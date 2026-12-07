use crate::waker::TaskWake;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

/// Drives a possibly borrowed, non-Send future to completion on this thread.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let task = Arc::new(TaskWake::current());
    let waker = Waker::from(task.clone());
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => task.wait(),
        }
    }
}
