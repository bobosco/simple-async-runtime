//! A single-threaded executor with a background kqueue reactor for macOS.

#[cfg(not(target_os = "macos"))]
compile_error!("simple-async-runtime currently requires macOS");
#[cfg(target_os = "macos")]
pub mod async_io;
pub mod executor;
#[cfg(target_os = "macos")]
pub mod reactor;
#[cfg(target_os = "macos")]
pub mod read_future;
#[cfg(target_os = "macos")]
pub mod runtime;
pub mod waker;
#[cfg(target_os = "macos")]
pub mod write_future;

#[cfg(target_os = "macos")]
pub use read_future::{AsyncFd, ReadFuture};
#[cfg(target_os = "macos")]
pub use runtime::Runtime;
#[cfg(target_os = "macos")]
pub use write_future::WriteFuture;
