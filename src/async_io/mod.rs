//! Read/write readiness and cross-thread notifications for a single poller.

use std::io;
use std::os::fd::BorrowedFd;
use std::time::Duration;

#[cfg(target_os = "macos")]
mod kqueue;
#[cfg(target_os = "macos")]
use kqueue::KQueue;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Token(pub usize);

/// The direction to monitor for readiness on a descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interest {
    Readable,
    Writable,
}

impl Interest {
    pub const READABLE: Self = Self::Readable;
    pub const WRITABLE: Self = Self::Writable;
}

pub struct Poll {
    registry: Registry,
}

impl Poll {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            registry: Registry(KQueue::new()?),
        })
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Replaces the previous batch. A zero timeout checks immediately.
    pub fn poll(&mut self, events: &mut Events, timeout: Option<Duration>) -> io::Result<()> {
        self.registry.0.poll(&mut events.0, timeout)
    }
}

pub struct Registry(KQueue);

impl Registry {
    pub fn try_clone(&self) -> io::Result<Self> {
        self.0.try_clone().map(Self)
    }

    /// Adds or updates this direction. Each direction may have its own token.
    pub fn register(&self, fd: BorrowedFd<'_>, token: Token, interest: Interest) -> io::Result<()> {
        self.0.listen(fd, token, interest)
    }

    /// Replaces the descriptor's interests with this direction and token.
    pub fn reregister(
        &self,
        fd: BorrowedFd<'_>,
        token: Token,
        interest: Interest,
    ) -> io::Result<()> {
        self.0.relisten(fd, token, interest)
    }

    /// Removes all directions registered for this descriptor.
    pub fn deregister(&self, fd: BorrowedFd<'_>) -> io::Result<()> {
        self.0.unlisten(fd)
    }
}

pub struct Events(kqueue::Buffer);

impl Events {
    /// Panics if capacity is zero.
    pub fn with_capacity(capacity: usize) -> Self {
        Self(kqueue::Buffer::with_capacity(capacity))
    }

    pub fn iter(&self) -> impl Iterator<Item = Event> + '_ {
        self.0.iter()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Event {
    token: Token,
    interest: Interest,
}

impl Event {
    pub fn token(&self) -> Token {
        self.token
    }

    pub fn is_readable(&self) -> bool {
        self.interest == Interest::READABLE
    }

    pub fn is_writable(&self) -> bool {
        self.interest == Interest::WRITABLE
    }
}

/// Wakes a blocked poller. Multiple outstanding wakes can coalesce.
pub struct Waker {
    registry: Registry,
    token: Token,
}

impl Waker {
    pub fn new(registry: &Registry, token: Token) -> io::Result<Self> {
        let registry = registry.try_clone()?;
        registry.0.add_waker(token)?;
        Ok(Self { registry, token })
    }

    pub fn wake(&self) -> io::Result<()> {
        self.registry.0.wake(self.token)
    }
}

impl Drop for Waker {
    fn drop(&mut self) {
        let _ = self.registry.0.remove_waker();
    }
}
