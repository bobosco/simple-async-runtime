# How the Rust async runtime works

This runtime drives one root future on the thread that calls `Runtime::block_on`. A second thread waits for socket readiness using macOS kqueue. The caller's thread owns the future and performs each read or write. The reactor thread needs only a file descriptor, an interest in reading or writing, and a task waker. The application's data buffer stays with the future throughout the operation.

## Following one read across the threads

Suppose a read finds an empty socket and the peer sends a byte a moment later. Two different operations named *poll* participate. Rust's `Future::poll` attempts to advance the computation. The runtime's `async_io::Poll::poll` waits for the kernel to report events.

```mermaid
sequenceDiagram
    participant E as Caller thread (executor and ReadFuture)
    participant K as Kernel (kqueue)
    participant R as Reactor thread
    R->>K: Wait for events
    E->>E: Try read and receive WouldBlock
    E->>K: Register read interest with token 7
    E->>E: Record waiter 7 and return Pending
    Note over K: The peer sends a byte
    K-->>R: Readable event for token 7
    R->>R: Remove waiter 7 and its filter
    R-->>E: Wake the task
    E->>E: Poll again and read the byte into the buffer
```

The token identifies **one wait**. It connects the kernel event to the waker for this attempt. If a later read on the same socket also has to wait, it gets a fresh token. A write follows the same sequence when the send buffer fills and the peer subsequently frees space.

## Crate root and public API

The crate root exposes `Runtime`, `AsyncFd`, `ReadFuture`, and `WriteFuture`. Lower-level callers can access readiness polling through `async_io` or run a future directly with `executor::block_on`. The crate selects its I/O modules on macOS and emits a compile-time error on other platforms. [Crate root](../src/lib.rs)

This example uses a local socket pair. The byte is already available when the future is first polled, so it also illustrates the path that completes without registering a wait.

```rust
use simple_async_runtime::Runtime;
use std::io::{self, Write};
use std::os::unix::net::UnixStream;

fn main() -> io::Result<()> {
    let mut rt = Runtime::new()?;
    let (socket, mut peer) = UnixStream::pair()?;
    socket.set_nonblocking(true)?;
    let mut stream = rt.async_fd(socket);

    peer.write_all(b"x")?;
    let mut byte = [0; 1];
    let count = rt.block_on(stream.read(&mut byte))?;
    assert_eq!(count, 1);
    assert_eq!(byte, *b"x");
    Ok(())
}
```

## Runtime owns the reactor

`Runtime::new` starts a reactor and stores it in an `Arc<Reactor>`. `block_on` delegates to the executor. The two I/O constructors determine who sets nonblocking mode. `tcp_stream` sets it on a connected TCP stream and then calls `async_fd`. The generic `async_fd` accepts an owned, readiness-capable object that the caller has already put in nonblocking mode. A blocking descriptor could stall the executor inside its first I/O attempt. [runtime.rs](../src/runtime.rs)

Each `AsyncFd<T>` owns its `T` and holds a `Weak<Reactor>`. An open stream therefore does not keep the worker thread alive after the runtime is dropped. This ownership choice has an observable consequence: buffered data can still be read after shutdown, because a successful read needs only the socket. If the read returns `WouldBlock`, the attempt to upgrade the weak reference fails with `BrokenPipe`. [AsyncFd and poll_io](../src/read_future.rs)

## Executor polls the root future

`executor::block_on` pins the root future on the caller's stack, constructs a `Context` from a task waker, and immediately calls `Future::poll`. Pinning keeps the future at a stable address across polls. Because the future stays on the caller's thread, it can borrow a local buffer or capture a non-`Send` value such as `Rc`. [executor.rs](../src/executor.rs)

A `Ready(output)` result returns directly to the caller. On `Pending`, the executor calls `TaskWake::wait` and polls again once notified. The same loop works for a socket operation, a future that wakes itself, or a waker invoked by another thread.

## TaskWake remembers early notifications

`TaskWake` implements `std::task::Wake`. It captures the executor's `Thread` handle and an atomic `notified` flag. Both waking methods set the flag with release ordering and call `unpark()`. The waiting side consumes the flag with `swap(false, Ordering::Acquire)`. If the flag was clear, it calls `park()` and checks again. [waker.rs](../src/waker.rs)

Consider a socket that becomes ready while its future is still returning `Pending`. A wake before the flag check leaves the flag set, so the executor skips parking. A wake between the check and `park()` supplies the thread's unpark token, so `park()` can return immediately. The loop also rechecks the flag after a spurious return. Multiple wake calls can coalesce because one more poll gives the future a chance to observe the current state.

## AsyncFd and ReadFuture attempt the operation first

`AsyncFd::read` requires `T: AsFd + Read`. Constructing the future only borrows the wrapper and destination buffer and initializes its registration to `None`. Its first poll returns `Ok(0)` immediately for an empty buffer. Otherwise it passes a call to `T::read` and `Interest::READABLE` to `AsyncFd::poll_io`. [read_future.rs](../src/read_future.rs)

`poll_io` supplies the retry logic for both reads and writes. At the start of each poll it drops the previous `Registration`, if present. A future can be polled again with a different waker, so a fresh wait must capture the waker from the current context.

| Result of the I/O attempt | Action in the current poll |
| --- | --- |
| `Ok(n)` | Return `Ready(Ok(n))`, including a short transfer. For a socket read into a nonempty buffer, zero indicates EOF. |
| `Interrupted` | Retry the operation immediately on the same thread. |
| `WouldBlock` | Upgrade the reactor reference, register the descriptor and current waker for the requested direction, save the registration, and return `Pending`. If registration fails, return the error. |
| Other error | Return `Ready(Err(error))` to the caller. |

Readiness tells the executor when another attempt is worthwhile. The next `read` determines how many bytes arrived and whether the peer closed the stream. If that attempt still returns `WouldBlock`, the future registers again.

## WriteFuture waits for space

`AsyncFd::write` requires `T: AsFd + Write`. Its future borrows the wrapper mutably and the source bytes as a shared slice. A nonempty write passes `T::write` and `Interest::WRITABLE` to the same `poll_io` loop. An empty slice returns `Ok(0)` immediately. A successful short write completes the future with the actual byte count. A caller sending a whole message must advance by that count before submitting the remaining bytes. [write_future.rs](../src/write_future.rs)

Both operation futures hold `&mut AsyncFd<T>`, so each wrapper lends itself to one operation at a time. Each future owns its optional registration. Dropping a pending write cancels its wait and leaves the socket available for a subsequent operation.

## Reactor matches events to tasks

`Reactor::new` creates a `Poll`, clones its registry, and creates a poll waker with the reserved `Token(0)`. It moves the poller onto the thread named `kqueue-reactor`. The worker holds an `Arc<ReactorState>`, while the outer `Reactor` owns the shutdown waker and thread join handle. Setup and thread creation return I/O errors to `Runtime::new`. [reactor.rs](../src/reactor.rs)

### Publishing a wait

`Reactor::register` clones the task waker and locks the wait table. It checks for a recorded polling failure, assigns a fresh nonzero token using checked addition, and duplicates the descriptor into an `OwnedFd`. The duplicate refers to the same I/O object and gives this wait a descriptor whose lifetime the reactor controls. Cleanup can therefore target the original registration even if application code later closes and reuses its own descriptor number.

Under that same lock, the reactor registers the duplicate with the kernel and then inserts `token → Waiter { fd, waker }` in the table. A registration error leaves no waiter in the table. The ordering matters when a peer sends data between the first read and registration. Adding the read filter can immediately produce an event for the already-readable descriptor. The worker must acquire the wait-table lock to dispatch it, so it can only look up the token after publication is complete.

### Dispatch and cancellation

The worker reuses a buffer of 128 events and waits with an unlimited timeout. For each token other than the shutdown token it takes the matching waiter and deregisters its descriptor under the table lock. It then releases the lock and invokes the task waker. This keeps user-supplied wake code outside the critical section.

The future's `Registration` holds its token and a weak reference to the shared state. Its destructor uses the same removal operation. Suppose a batch already contains event 7, the future cancels wait 7, and a replacement registers as wait 8. Dispatch of event 7 finds no entry. Wait 8 remains intact. If dispatch won the race and already took the waker, a wake can still arrive after cancellation. The token check protects the replacement in either order.

### Shutdown and polling errors

Dropping the reactor sets its stop flag and triggers the reserved poll waker. This brings an idle worker out of the kernel wait so it can observe the flag. The worker takes the remaining waiters out of the table, drops their descriptors, and wakes their tasks. The dropping thread joins the worker unless it is itself the worker, as can happen when a task waker drops the runtime.

An interrupted kernel poll restarts the loop. On another polling error the worker records the failure under the wait-table lock before draining and waking the waiters. A task that wakes and still needs to register receives the stored failure. Recording it and draining the table under one lock prevents a new wait from being left with no worker to service it.

## The async_io module exposes readiness operations

`Poll` owns a `Registry` and waits for a batch of events. A cloned registry refers to the same kernel queue, so one thread can change registrations while another waits. `Poll::poll` replaces the previous contents of `Events`. A timeout of `None` waits indefinitely, a zero duration checks immediately, and a positive duration bounds the wait. Event buffers require a positive capacity. [async_io/mod.rs](../src/async_io/mod.rs)

| Registry method | Effect on a descriptor |
| --- | --- |
| `register(fd, token, interest)` | Add or update one direction. Separate calls can give read and write their own tokens. |
| `reregister(fd, token, interest)` | Install the selected direction and token, then remove the opposite direction. |
| `deregister(fd)` | Remove both read and write interests. |

`Event::token()` identifies the registration. `is_readable()` and `is_writable()` expose the direction. The module also provides `async_io::Waker`, which makes the **polling thread** return from its kernel wait with a chosen token. The reactor uses it for shutdown. In the other direction, the reactor calls a **task waker** to make the executor poll a future again.

## The kqueue backend translates interests and tokens

`KQueue` creates the queue with `libc::kqueue`, stores the descriptor in an `OwnedFd`, and sets its close-on-exec flag. Each clone duplicates the queue descriptor and shares a mutex with the other handles. This mutex serializes changes to read and write filters, including changes that need two system calls. The separate reactor mutex coordinates those registrations with publication of task wakers. [async_io/kqueue.rs](../src/async_io/kqueue.rs)

Read and write interests map to `EVFILT_READ` and `EVFILT_WRITE`. The backend submits `EV_ADD | EV_CLEAR` and places the token in the native event's `udata`. After delivery, `EV_CLEAR` resets the reported event state. The filter stays installed until removal. The reactor turns such a registration into a single task wake by explicitly removing it during dispatch. Filter changes retry interrupted system calls.

The poll waker uses `EVFILT_USER`. Each waker owns a distinct cloned queue descriptor and uses its descriptor number as the user event's identifier. Calling `wake()` sends `NOTE_TRIGGER`. The translated event carries the caller's token and reports readable. The reactor recognizes its shutdown event by token. Dropping the waker deletes its user filter.

For each poll, the backend clears the reusable vector and passes its spare capacity to `kevent64`. The kernel returns the number of native events it initialized. Only then does the backend set the vector length to that count. This keeps uninitialized slots out of iteration and confines raw pointers, descriptor adoption, and the unsafe system calls to this module.

## Tests that exercise the design

Run `cargo test` on macOS. Three groups exercise different parts of the runtime:

- The readiness tests use real sockets to check token delivery, switching directions, simultaneous read and write filters, deregistration, and repeated poll wakeups. [Readiness tests](../tests/async_io.rs)
- The runtime tests drive borrowed futures, early and delayed wakes, local TCP and Unix-stream I/O, cancellation, and shutdown. The pending-write test fills a socket until writing would block, cancels one write, and checks that draining the peer wakes its replacement. [Runtime tests](../tests/runtime.rs)
- The reactor unit test passes a stale token to the same removal operation used by dispatch. This exercises the cancellation race deterministically, without relying on kernel timing. [Reactor unit test](../src/reactor.rs)
