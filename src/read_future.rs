use crate::async_io::Interest;
use crate::reactor::{Reactor, Registration, stopped};
use std::io::{self, Read};
use std::os::fd::AsFd;
use std::pin::Pin;
use std::sync::Weak;
use std::task::{Context, Poll};

/// An owned nonblocking I/O object associated with a runtime.
pub struct AsyncFd<T> {
    io: T,
    reactor: Weak<Reactor>,
}

impl<T> AsyncFd<T> {
    pub(crate) fn new(io: T, reactor: Weak<Reactor>) -> Self {
        Self { io, reactor }
    }
}

impl<T: AsFd + Read> AsyncFd<T> {
    pub fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> ReadFuture<'a, T> {
        ReadFuture {
            source: self,
            buf,
            registration: None,
        }
    }
}

impl<T: AsFd> AsyncFd<T> {
    pub(crate) fn poll_io(
        &mut self,
        registration: &mut Option<Registration>,
        interest: Interest,
        cx: &mut Context<'_>,
        mut operation: impl FnMut(&mut T) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        *registration = None;
        loop {
            match operation(&mut self.io) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    let reactor = self.reactor.upgrade().ok_or_else(stopped)?;
                    *registration =
                        Some(reactor.register(self.io.as_fd(), interest, cx.waker())?);
                    return Poll::Pending;
                }
                result => return Poll::Ready(result),
            }
        }
    }
}

/// Completes one read. Dropping this future cancels any pending wait.
#[must_use = "futures are only driven when polled"]
pub struct ReadFuture<'a, T> {
    source: &'a mut AsyncFd<T>,
    buf: &'a mut [u8],
    registration: Option<Registration>,
}

impl<T: AsFd + Read> Future for ReadFuture<'_, T> {
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        this.source
            .poll_io(&mut this.registration, Interest::READABLE, cx, |io| {
                io.read(this.buf)
            })
    }
}
