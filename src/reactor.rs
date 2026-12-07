use crate::async_io::{Events, Interest, Poll, Registry, Token, Waker as PollWaker};
use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;
use std::thread::{self, JoinHandle};

const STOP: Token = Token(0);

pub(crate) fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "the I/O runtime has stopped")
}

pub(crate) struct Reactor {
    state: Arc<ReactorState>,
    shutdown: PollWaker,
    thread: Option<JoinHandle<()>>,
}

struct ReactorState {
    registry: Registry,
    stopping: AtomicBool,
    waits: Mutex<Waits>,
}

#[derive(Default)]
struct Waits {
    last_token: usize,
    entries: HashMap<Token, Waiter>,
    failure: Option<io::Error>,
}

struct Waiter {
    // The kernel registration owns a distinct fd. Even forgetting the future
    // and closing the stream cannot redirect cancellation to a reused fd.
    fd: OwnedFd,
    waker: Waker,
}

impl ReactorState {
    fn remove(&self, token: Token) -> Option<Waiter> {
        let mut waits = self.waits.lock().unwrap();
        let waiter = waits.entries.remove(&token)?;
        let _ = self.registry.deregister(waiter.fd.as_fd());
        Some(waiter)
    }
}

pub(crate) struct Registration {
    state: Weak<ReactorState>,
    token: Token,
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            state.remove(self.token);
        }
    }
}

impl Reactor {
    pub(crate) fn new() -> io::Result<Self> {
        let poll = Poll::new()?;
        let registry = poll.registry().try_clone()?;
        let shutdown = PollWaker::new(&registry, STOP)?;
        let state = Arc::new(ReactorState {
            registry,
            stopping: AtomicBool::new(false),
            waits: Mutex::default(),
        });
        let worker_state = state.clone();
        let thread = thread::Builder::new()
            .name("kqueue-reactor".into())
            .spawn(move || Self::run(poll, worker_state))?;
        Ok(Self {
            state,
            shutdown,
            thread: Some(thread),
        })
    }

    pub(crate) fn register(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        waker: &Waker,
    ) -> io::Result<Registration> {
        let waker = waker.clone();
        let mut waits = self.state.waits.lock().unwrap();
        if let Some(error) = &waits.failure {
            return Err(error.raw_os_error().map_or_else(
                || io::Error::new(error.kind(), error.to_string()),
                io::Error::from_raw_os_error,
            ));
        }
        waits.last_token = waits
            .last_token
            .checked_add(1)
            .ok_or_else(|| io::Error::other("reactor token space exhausted"))?;
        let token = Token(waits.last_token);
        let fd = fd.try_clone_to_owned()?;
        // Publish only on success. Dispatch uses the same lock, so it cannot
        // consume an already-ready registration before the waiter is visible.
        self.state.registry.register(fd.as_fd(), token, interest)?;
        waits.entries.insert(token, Waiter { fd, waker });
        Ok(Registration {
            state: Arc::downgrade(&self.state),
            token,
        })
    }

    fn run(mut poll: Poll, state: Arc<ReactorState>) {
        let mut events = Events::with_capacity(128);
        let failure = loop {
            if state.stopping.load(Ordering::Acquire) {
                break None;
            }
            match poll.poll(&mut events, None) {
                Ok(()) => {
                    for event in events.iter() {
                        if event.token() != STOP
                            && let Some(waiter) = state.remove(event.token())
                        {
                            waiter.waker.wake();
                        }
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => break Some(error),
            }
        };

        let entries = {
            let mut waits = state.waits.lock().unwrap();
            waits.failure = failure;
            std::mem::take(&mut waits.entries)
        };
        for (_, waiter) in entries {
            drop(waiter.fd);
            waiter.waker.wake();
        }
    }
}

impl Drop for Reactor {
    fn drop(&mut self) {
        self.state.stopping.store(true, Ordering::Release);
        let _ = self.shutdown.wake();
        if let Some(worker) = self.thread.take()
            && worker.thread().id() != thread::current().id()
        {
            // A task waker can itself drop the runtime on the reactor thread.
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn late_event_for_a_cancelled_wait_leaves_its_replacement_registered() {
        let reactor = Reactor::new().unwrap();
        let (socket, _peer) = UnixStream::pair().unwrap();
        let original = reactor
            .register(socket.as_fd(), Interest::READABLE, Waker::noop())
            .unwrap();
        let stale_token = original.token;
        drop(original);
        let replacement = reactor
            .register(socket.as_fd(), Interest::READABLE, Waker::noop())
            .unwrap();

        // Dispatch a token as if poll had already copied it into its event
        // batch before cancellation acquired the table lock.
        assert!(reactor.state.remove(stale_token).is_none());
        assert!(reactor.state.remove(replacement.token).is_some());
    }
}
