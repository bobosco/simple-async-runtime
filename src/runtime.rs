use crate::AsyncFd;
use crate::executor;
use crate::reactor::Reactor;
use std::io;
use std::net::TcpStream;
use std::os::fd::AsFd;
use std::sync::Arc;

/// Runs a root future on the caller's thread and monitors I/O on a reactor thread.
pub struct Runtime {
    reactor: Arc<Reactor>,
}

impl Runtime {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            reactor: Arc::new(Reactor::new()?),
        })
    }

    pub fn block_on<F: Future>(&mut self, future: F) -> F::Output {
        executor::block_on(future)
    }

    /// Takes ownership of a readiness-capable I/O object already in nonblocking mode.
    pub fn async_fd<T: AsFd>(&self, io: T) -> AsyncFd<T> {
        AsyncFd::new(io, Arc::downgrade(&self.reactor))
    }

    /// Enables nonblocking reads and writes on a connected TCP stream.
    pub fn tcp_stream(&self, stream: TcpStream) -> io::Result<AsyncFd<TcpStream>> {
        stream.set_nonblocking(true)?;
        Ok(self.async_fd(stream))
    }
}
