use simple_async_runtime::{Runtime, executor::block_on};
use std::cell::Cell;
use std::future::poll_fn;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(3);

struct Notify(mpsc::Sender<()>);

impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

fn notification() -> (Waker, mpsc::Receiver<()>) {
    let (tx, rx) = mpsc::channel();
    (Waker::from(Arc::new(Notify(tx))), rx)
}

fn pair() -> (UnixStream, UnixStream) {
    let (reader, writer) = UnixStream::pair().unwrap();
    reader.set_nonblocking(true).unwrap();
    (reader, writer)
}

#[test]
fn pending_write_wakes_when_the_peer_drains_the_socket() {
    let mut rt = Runtime::new().unwrap();
    let (mut socket, mut peer) = pair();
    let mut filled = 0;
    let padding = [0; 8192];
    loop {
        match socket.write(&padding) {
            Ok(0) => panic!("socket stopped accepting data"),
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) => panic!("{e}"),
        }
    }
    let mut stream = rt.async_fd(socket);
    assert_eq!(rt.block_on(stream.write(&[])).unwrap(), 0);
    let (old, old_wakes) = notification();
    let mut cancelled = stream.write(b"x");
    assert!(
        Pin::new(&mut cancelled)
            .poll(&mut Context::from_waker(&old))
            .is_pending()
    );
    drop(cancelled);
    let (waker, wakes) = notification();
    let mut write = stream.write(b"y");
    assert!(
        Pin::new(&mut write)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    peer.read_exact(&mut vec![0; filled]).unwrap();
    wakes.recv_timeout(LIMIT).unwrap();
    assert!(old_wakes.try_recv().is_err());
    assert_eq!(rt.block_on(write).unwrap(), 1);
    let mut buf = [0];
    peer.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"y");
}

#[test]
fn executor_polls_immediately_and_remembers_a_self_wake() {
    let local = Rc::new(Cell::new(0));
    assert_eq!(block_on(async { &local }).get(), 0);
    block_on(poll_fn(|cx| {
        if local.replace(1) == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(())
    }));
    assert_eq!(local.get(), 1);
}

#[test]
fn executor_waits_for_a_cross_thread_wake() {
    let (tx, rx) = mpsc::channel::<Waker>();
    let (result, value) = mpsc::channel();
    let worker = thread::spawn(move || {
        let waker = rx.recv_timeout(LIMIT).unwrap();
        thread::sleep(Duration::from_millis(10));
        result.send(19).unwrap();
        waker.wake();
    });
    let mut tx = Some(tx);
    assert_eq!(
        block_on(poll_fn(|cx| {
            if let Some(tx) = tx.take() {
                tx.send(cx.waker().clone()).unwrap();
                return Poll::Pending;
            }
            Poll::Ready(value.try_recv().unwrap())
        })),
        19
    );
    worker.join().unwrap();
}

#[test]
fn tcp_stream_waits_for_data_and_returns_a_short_read() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut server, _) = listener.accept().unwrap();
    let (pending, go) = mpsc::channel();
    let writer = thread::spawn(move || {
        go.recv_timeout(LIMIT).unwrap();
        server.write_all(b"tcp").unwrap();
    });
    let mut rt = Runtime::new().unwrap();
    let mut stream = rt.tcp_stream(client).unwrap();
    let mut buf = [0; 32];
    let mut read = stream.read(&mut buf);
    let mut pending = Some(pending);
    let n = rt
        .block_on(poll_fn(|cx| {
            let poll = Pin::new(&mut read).poll(cx);
            if poll.is_pending()
                && let Some(tx) = pending.take()
            {
                tx.send(()).unwrap();
            }
            poll
        }))
        .unwrap();
    assert_eq!(&buf[..n], b"tcp");
    writer.join().unwrap();
}

#[test]
fn unix_stream_reads_buffered_data_and_wakes_on_eof() {
    let mut rt = Runtime::new().unwrap();
    let (reader, mut peer) = pair();
    let mut stream = rt.async_fd(reader);
    assert_eq!(rt.block_on(stream.read(&mut [])).unwrap(), 0);
    peer.write_all(b"abcdef").unwrap();
    let mut buf = [0; 4];
    assert_eq!(rt.block_on(stream.read(&mut buf)).unwrap(), 4);
    assert_eq!(&buf, b"abcd");
    assert_eq!(rt.block_on(stream.read(&mut buf)).unwrap(), 2);
    assert_eq!(&buf[..2], b"ef");
    let mut read = stream.read(&mut buf);
    let (waker, wakes) = notification();
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    peer.shutdown(Shutdown::Write).unwrap();
    wakes.recv_timeout(LIMIT).unwrap();
    assert_eq!(rt.block_on(read).unwrap(), 0);
}

#[test]
fn cancelled_and_repolled_reads_leave_only_the_latest_waker() {
    let mut rt = Runtime::new().unwrap();
    let (reader, mut peer) = pair();
    let mut stream = rt.async_fd(reader);
    let mut buf = [0];
    let (old, old_wakes) = notification();
    let mut cancelled = stream.read(&mut buf);
    assert!(
        Pin::new(&mut cancelled)
            .poll(&mut Context::from_waker(&old))
            .is_pending()
    );
    drop(cancelled);
    let mut read = stream.read(&mut buf);
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(&old))
            .is_pending()
    );
    let (new, new_wakes) = notification();
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(&new))
            .is_pending()
    );
    peer.write_all(b"z").unwrap();
    new_wakes.recv_timeout(LIMIT).unwrap();
    assert!(old_wakes.try_recv().is_err());
    assert_eq!(rt.block_on(read).unwrap(), 1);
    assert_eq!(&buf, b"z");
}

#[test]
fn shutdown_wakes_pending_reads_and_allows_buffered_reads() {
    drop(Runtime::new().unwrap());
    let rt = Runtime::new().unwrap();
    let (reader, mut peer) = pair();
    let mut stream = rt.async_fd(reader);
    let mut buf = [0];
    let mut read = stream.read(&mut buf);
    let (waker, wakes) = notification();
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(rt);
    wakes.recv_timeout(LIMIT).unwrap();
    assert_eq!(
        block_on(read).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    peer.write_all(b"x").unwrap();
    assert_eq!(block_on(stream.read(&mut buf)).unwrap(), 1);
}

struct InterruptOnce {
    socket: UnixStream,
    interrupted: bool,
}

impl AsFd for InterruptOnce {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.socket.as_fd()
    }
}

impl Read for InterruptOnce {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        if !self.interrupted {
            self.interrupted = true;
            Err(io::ErrorKind::Interrupted.into())
        } else {
            Err(io::ErrorKind::ConnectionReset.into())
        }
    }
}

impl Write for InterruptOnce {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !self.interrupted {
            self.interrupted = true;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.socket.write(&buf[..buf.len().min(1)])
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

#[test]
fn write_retries_interrupted_and_returns_a_short_write() {
    let mut rt = Runtime::new().unwrap();
    let (socket, mut peer) = pair();
    let mut stream = rt.async_fd(InterruptOnce {
        socket,
        interrupted: false,
    });
    assert_eq!(rt.block_on(stream.write(b"abc")).unwrap(), 1);
    let mut buf = [0];
    peer.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"a");
}

#[test]
fn read_retries_interrupted_and_returns_other_errors() {
    let mut rt = Runtime::new().unwrap();
    let (socket, _peer) = pair();
    let mut stream = rt.async_fd(InterruptOnce {
        socket,
        interrupted: false,
    });
    assert_eq!(
        rt.block_on(stream.read(&mut [0])).unwrap_err().kind(),
        io::ErrorKind::ConnectionReset
    );
}
