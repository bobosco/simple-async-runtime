use simple_async_runtime::async_io::{Events, Interest, Poll, Token, Waker};
use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(3);

#[test]
fn reregister_switches_between_read_and_write_on_a_ready_socket() {
    let mut poll = Poll::new().unwrap();
    let (socket, mut peer) = UnixStream::pair().unwrap();
    peer.write_all(b"x").unwrap();
    let fd = socket.as_fd();
    let mut events = Events::with_capacity(4);
    poll.registry()
        .register(fd, Token(1), Interest::READABLE)
        .unwrap();
    for (token, interest) in [
        (Token(2), Interest::WRITABLE),
        (Token(3), Interest::READABLE),
    ] {
        poll.registry().reregister(fd, token, interest).unwrap();
        poll.poll(&mut events, Some(LIMIT)).unwrap();
        let mut batch = events.iter();
        let event = batch.next().unwrap();
        assert_eq!(event.token(), token);
        assert_eq!(event.is_readable(), interest == Interest::READABLE);
        assert_eq!(event.is_writable(), interest == Interest::WRITABLE);
        assert!(batch.next().is_none());
    }
}

#[test]
fn read_and_write_filters_report_their_tokens_and_deregister_together() {
    let mut poll = Poll::new().unwrap();
    let (mut socket, mut peer) = UnixStream::pair().unwrap();
    let registry = poll.registry().try_clone().unwrap();
    registry
        .register(socket.as_fd(), Token(1), Interest::WRITABLE)
        .unwrap();
    registry
        .register(socket.as_fd(), Token(2), Interest::READABLE)
        .unwrap();
    peer.write_all(b"a").unwrap();
    let mut events = Events::with_capacity(4);
    poll.poll(&mut events, Some(LIMIT)).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.token() == Token(1) && e.is_writable())
    );
    assert!(
        events
            .iter()
            .any(|e| e.token() == Token(2) && e.is_readable())
    );
    socket.read_exact(&mut [0]).unwrap();
    // Rearm the write filter so deletion must also discard a queued event.
    registry
        .register(socket.as_fd(), Token(3), Interest::WRITABLE)
        .unwrap();
    registry.deregister(socket.as_fd()).unwrap();
    peer.write_all(b"b").unwrap();
    poll.poll(&mut events, Some(Duration::ZERO)).unwrap();
    assert_eq!(events.iter().count(), 0);
}

#[test]
fn registration_from_another_thread_reports_an_already_readable_fd() {
    let mut poll = Poll::new().unwrap();
    let registry = poll.registry().try_clone().unwrap();
    let (reader, mut writer) = UnixStream::pair().unwrap();
    writer.write_all(b"x").unwrap();
    let (started, polling) = mpsc::channel();
    let thread = thread::spawn(move || {
        let mut events = Events::with_capacity(4);
        started.send(()).unwrap();
        poll.poll(&mut events, Some(LIMIT)).unwrap();
        let event = events.iter().next().expect("registration should wake poll");
        assert_eq!(event.token(), Token(27));
        assert!(event.is_readable());
    });
    polling.recv_timeout(LIMIT).unwrap();
    registry
        .register(reader.as_fd(), Token(27), Interest::READABLE)
        .unwrap();
    thread.join().unwrap();
}

#[test]
fn updating_and_removing_a_registration_changes_subsequent_events() {
    let mut poll = Poll::new().unwrap();
    let (mut reader, mut writer) = UnixStream::pair().unwrap();
    let mut events = Events::with_capacity(4);
    poll.registry()
        .register(reader.as_fd(), Token(3), Interest::READABLE)
        .unwrap();
    writer.write_all(b"a").unwrap();
    poll.poll(&mut events, Some(LIMIT)).unwrap();
    assert_eq!(events.iter().next().unwrap().token(), Token(3));
    reader.read_exact(&mut [0]).unwrap();
    poll.registry()
        .reregister(reader.as_fd(), Token(4), Interest::READABLE)
        .unwrap();
    writer.write_all(b"b").unwrap();
    poll.poll(&mut events, Some(LIMIT)).unwrap();
    assert_eq!(events.iter().next().unwrap().token(), Token(4));
    poll.registry().deregister(reader.as_fd()).unwrap();
    writer.write_all(b"c").unwrap();
    poll.poll(&mut events, Some(Duration::ZERO)).unwrap();
    assert_eq!(events.iter().count(), 0);
}

#[test]
fn user_waker_interrupts_an_idle_poll_and_can_be_reused() {
    let mut poll = Poll::new().unwrap();
    let waker = Waker::new(poll.registry(), Token(42)).unwrap();
    let (ready, polling) = mpsc::channel();
    let worker = thread::spawn(move || {
        let mut events = Events::with_capacity(1);
        for _ in 0..2 {
            ready.send(()).unwrap();
            poll.poll(&mut events, Some(LIMIT)).unwrap();
            assert_eq!(events.iter().next().unwrap().token(), Token(42));
        }
    });
    for _ in 0..2 {
        polling.recv_timeout(LIMIT).unwrap();
        waker.wake().unwrap();
    }
    worker.join().unwrap();
}
