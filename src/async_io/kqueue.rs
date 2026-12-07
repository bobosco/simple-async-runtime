use super::{Event, Interest, Token};
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::ptr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(super) struct KQueue {
    fd: OwnedFd,
    // Replacing or removing both filters takes multiple changes. Keep
    // concurrent registry handles from interleaving these operations.
    changes: Arc<Mutex<()>>,
}

impl KQueue {
    pub(super) fn new() -> io::Result<Self> {
        // SAFETY: kqueue takes no arguments and returns a fresh fd on success.
        let fd = unsafe { libc::kqueue() };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: we take ownership of that fresh descriptor exactly once.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: fd is open and F_SETFD takes one integer flag argument.
        if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            fd,
            changes: Arc::default(),
        })
    }

    pub(super) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            fd: self.fd.try_clone()?,
            changes: self.changes.clone(),
        })
    }

    pub(super) fn listen(
        &self,
        fd: BorrowedFd<'_>,
        token: Token,
        interest: Interest,
    ) -> io::Result<()> {
        let _guard = self.changes.lock().unwrap();
        self.add(fd, token, interest)
    }

    fn add(&self, fd: BorrowedFd<'_>, token: Token, interest: Interest) -> io::Result<()> {
        let filter = match interest {
            Interest::Readable => libc::EVFILT_READ,
            Interest::Writable => libc::EVFILT_WRITE,
        };
        self.change(
            fd.as_raw_fd() as u64,
            filter,
            libc::EV_ADD | libc::EV_CLEAR,
            0,
            token,
        )
    }

    fn delete(&self, fd: BorrowedFd<'_>, filter: i16) -> io::Result<()> {
        self.change(fd.as_raw_fd() as u64, filter, libc::EV_DELETE, 0, Token(0))
    }

    pub(super) fn relisten(
        &self,
        fd: BorrowedFd<'_>,
        token: Token,
        interest: Interest,
    ) -> io::Result<()> {
        let _guard = self.changes.lock().unwrap();
        self.add(fd, token, interest)?;
        let old_filter = match interest {
            Interest::Readable => libc::EVFILT_WRITE,
            Interest::Writable => libc::EVFILT_READ,
        };
        match self.delete(fd, old_filter) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    pub(super) fn unlisten(&self, fd: BorrowedFd<'_>) -> io::Result<()> {
        let _guard = self.changes.lock().unwrap();
        let read = self.delete(fd, libc::EVFILT_READ);
        let write = self.delete(fd, libc::EVFILT_WRITE);
        match (read, write) {
            (Err(error), other) | (other, Err(error))
                if error.kind() == io::ErrorKind::NotFound =>
            {
                other
            }
            (read, write) => read.and(write),
        }
    }

    // Each user waker owns a distinct cloned queue fd, so its fd number
    // also supplies a unique EVFILT_USER identifier for its lifetime.
    pub(super) fn add_waker(&self, token: Token) -> io::Result<()> {
        self.user_event(libc::EV_ADD | libc::EV_CLEAR, 0, token)
    }

    pub(super) fn wake(&self, token: Token) -> io::Result<()> {
        self.user_event(0, libc::NOTE_TRIGGER, token)
    }

    pub(super) fn remove_waker(&self) -> io::Result<()> {
        self.user_event(libc::EV_DELETE, 0, Token(0))
    }

    fn user_event(&self, flags: u16, fflags: u32, token: Token) -> io::Result<()> {
        self.change(
            self.fd.as_raw_fd() as u64,
            libc::EVFILT_USER,
            flags,
            fflags,
            token,
        )
    }

    fn change(
        &self,
        ident: u64,
        filter: i16,
        flags: u16,
        fflags: u32,
        token: Token,
    ) -> io::Result<()> {
        let change = libc::kevent64_s {
            ident,
            filter,
            flags,
            fflags,
            data: 0,
            udata: token.0 as u64,
            ext: [0; 2],
        };
        loop {
            // SAFETY: change is initialized and live; no output buffer is requested.
            let result = unsafe {
                libc::kevent64(
                    self.fd.as_raw_fd(),
                    &change,
                    1,
                    ptr::null_mut(),
                    0,
                    0,
                    ptr::null(),
                )
            };
            if result >= 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }

    pub(super) fn poll(&self, events: &mut Buffer, timeout: Option<Duration>) -> io::Result<()> {
        events.0.clear();
        let timeout = timeout.map(|duration| libc::timespec {
            tv_sec: duration.as_secs().try_into().unwrap_or(libc::time_t::MAX),
            tv_nsec: duration.subsec_nanos().into(),
        });
        let slots = events.0.spare_capacity_mut();
        // SAFETY: slots has room for the specified number of native events.
        // The optional timespec and the output buffer live throughout the call.
        let count = unsafe {
            libc::kevent64(
                self.fd.as_raw_fd(),
                ptr::null(),
                0,
                slots.as_mut_ptr().cast(),
                slots.len().min(i32::MAX as usize) as i32,
                0,
                timeout.as_ref().map_or(ptr::null(), ptr::from_ref),
            )
        };
        if count < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the kernel initialized exactly count elements.
        unsafe { events.0.set_len(count as usize) };
        Ok(())
    }
}

pub(super) struct Buffer(Vec<libc::kevent64_s>);

impl Buffer {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        assert!(capacity > 0, "polling requires at least one event slot");
        Self(Vec::with_capacity(capacity))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = Event> + '_ {
        self.0.iter().filter_map(|event| {
            let interest = match event.filter {
                libc::EVFILT_READ | libc::EVFILT_USER => Interest::Readable,
                libc::EVFILT_WRITE => Interest::Writable,
                _ => return None,
            };
            Some(Event {
                token: Token(event.udata as usize),
                interest,
            })
        })
    }
}
