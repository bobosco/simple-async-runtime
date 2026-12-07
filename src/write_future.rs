use crate::AsyncFd;
use crate::async_io::Interest;
use crate::reactor::Registration;
use std::io::{self, Write};
use std::os::fd::AsFd;
use std::pin::Pin;
use std::task::{Context, Poll};

impl<T: AsFd + Write> AsyncFd<T> {
    /// Attempts one nonblocking write, waiting for space when necessary.
    /// The returned byte count may be smaller than the buffer length.
    pub fn write<'a>(&'a mut self, buf: &'a [u8]) -> WriteFuture<'a, T> {
        WriteFuture {
            source: self,
            buf,
            registration: None,
        }
    }
}

/// Completes one write. Dropping this future cancels any pending wait.
#[must_use = "futures are only driven when polled"]
pub struct WriteFuture<'a, T> {
    source: &'a mut AsyncFd<T>,
    buf: &'a [u8],
    registration: Option<Registration>,
}

impl<T: AsFd + Write> Future for WriteFuture<'_, T> {
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        this.source
            .poll_io(&mut this.registration, Interest::WRITABLE, cx, |io| {
                io.write(this.buf)
            })
    }
}
