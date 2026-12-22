//! Thousands of connections on a few threads: the engine behind `pub conns`.
//!
//! Protocol sessions are written as plain blocking code. [`run`] gives each one its own small
//! stack (a coroutine) instead of its own thread. When a session would block on its socket, the
//! hooks in [`crate::transport`] ([`read`], [`write`], [`connect`]) park the stack and the worker
//! thread carries on with another session; epoll or kqueue says which stacks can continue. The
//! sessions can't tell the difference, so no protocol code is written twice.
//!
//! Outside [`run`] the hooks are ordinary blocking calls.
//!
//! Rules for code that runs as a [`Job`]:
//! - never hold a lock across socket I/O: another session on the same thread may want it;
//! - anything else that blocks (name resolution, files, `sleep`) holds up the whole worker, so do
//!   it once and share the result (see [`crate::transport::Shared`]).
//!
//! All the unsafe code is in this file. It rests on three facts: a coroutine is only ever resumed
//! by the worker thread that made it; [`Fiber`] lives on the stack of the coroutine it describes;
//! and a worker finishes, drops or leaks its coroutines before anything they borrow goes away.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use corosensei::stack::DefaultStack;
use corosensei::{Coroutine, CoroutineResult, Yielder};
use mio::unix::SourceFd;
use mio::{Events, Interest, Poll, Token, Waker};
use socket2::Socket;

/// Address space per session. Only the pages a session touches use memory.
pub const DEFAULT_STACK_SIZE: usize = 256 * 1024;

/// Reads a session may do in a row before the others on its worker get a turn.
const READS_PER_TURN: u32 = 64;

const WAKER: Token = Token(usize::MAX);

/// What [`run`] does `count` times.
pub trait Job: Sync {
    /// Session number `n`, on its own stack. Call [`started`] once it is connected.
    fn run(&self, n: usize);

    /// There was no memory for session `n`'s stack; `run` won't be called for it.
    fn no_stack(&self, n: usize, error: io::Error);
}

#[derive(Debug, Clone)]
pub struct Options {
    /// Sessions to run in all.
    pub count: usize,
    pub workers: usize,
    /// Sessions to start per second; `None` = as fast as `starting` allows.
    pub rate: Option<f64>,
    /// Sessions that may be connecting (not yet [`started`]) at once.
    pub starting: usize,
    pub stack_size: usize,
    /// How long sessions get to finish after a stop, before they are abandoned.
    pub grace: Duration,
}

struct Control {
    stop: AtomicBool,
    working: AtomicUsize,
    abandoned: AtomicUsize,
    wakers: Vec<Waker>,
}

/// The running pool, as its supervisor sees it.
pub struct Handle<'a>(&'a Control);

impl Handle<'_> {
    /// Start no more sessions, and end the running ones: the next read of each fails, once, so
    /// they can still say goodbye to the server.
    pub fn stop(&self) {
        self.0.stop.store(true, Ordering::SeqCst);
        for w in &self.0.wakers {
            let _ = w.wake();
        }
    }

    /// Every session has ended.
    pub fn finished(&self) -> bool {
        self.0.working.load(Ordering::SeqCst) == 0
    }
}

/// Stops the pool even if the supervisor panics, so the worker threads can be joined.
struct StopOnDrop<'a>(&'a Control);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        Handle(self.0).stop();
    }
}

/// Run `opts.count` sessions of `job` while `supervise` watches from the calling thread. When
/// `supervise` returns, the sessions still running are stopped. Returns its result and the
/// number of sessions that didn't finish within `opts.grace`.
pub fn run<R>(
    opts: &Options,
    job: &dyn Job,
    supervise: impl FnOnce(&Handle) -> R,
) -> io::Result<(R, usize)> {
    let workers = opts.workers.clamp(1, opts.count.max(1));
    let polls = (0..workers)
        .map(|_| Poll::new())
        .collect::<io::Result<Vec<_>>>()?;
    let wakers = polls
        .iter()
        .map(|p| Waker::new(p.registry(), WAKER))
        .collect::<io::Result<Vec<_>>>()?;
    let control = Control {
        stop: AtomicBool::new(false),
        working: AtomicUsize::new(workers),
        abandoned: AtomicUsize::new(0),
        wakers,
    };
    let begun = Instant::now();
    let result = std::thread::scope(|scope| {
        let stop = StopOnDrop(&control);
        for (i, poll) in polls.into_iter().enumerate() {
            let control = &control;
            std::thread::Builder::new()
                .name(format!("pool-{i}"))
                .spawn_scoped(scope, move || {
                    let _done = Done(control);
                    work(poll, i, workers, begun, opts, job, control);
                })?;
        }
        let result = supervise(&Handle(&control));
        drop(stop);
        io::Result::Ok(result)
    })?;
    Ok((result, control.abandoned.load(Ordering::SeqCst)))
}

/// Counts a worker as finished, also when it panics.
struct Done<'a>(&'a Control);

impl Drop for Done<'_> {
    fn drop(&mut self) {
        self.0.working.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Why a session gave up its turn.
enum Park {
    /// Until its socket is ready, or this time.
    Io(Option<Instant>),
    /// Only to let the others run.
    Turn,
}

/// Resumed because: the deadline passed (`true`), or anything else.
type TimedOut = bool;
type Stack = Coroutine<TimedOut, Park, (), DefaultStack>;

struct Slot {
    stack: Stack,
    deadline: Option<Instant>,
    /// Waiting for a turn, not for its socket.
    queued: bool,
}

/// One worker's state that its sessions reach through [`Fiber`].
struct Worker<'a> {
    registry: &'a mio::Registry,
    stopping: Cell<bool>,
    starting: Cell<usize>,
}

/// The session running now. It lives on that session's own stack.
struct Fiber<'a> {
    yielder: &'a Yielder<TimedOut, Park>,
    worker: &'a Worker<'a>,
    token: Token,
    starting: Cell<bool>,
    /// It has been told to stop; its reads work again, to say goodbye.
    told: Cell<bool>,
    reads: Cell<u32>,
}

thread_local! {
    static CURRENT: Cell<*const Fiber<'static>> = const { Cell::new(ptr::null()) };
}

/// Run `f` with the current session, or `None` outside the pool.
fn with_current<R>(f: impl FnOnce(Option<&Fiber>) -> R) -> R {
    let current = CURRENT.with(Cell::get);
    // SAFETY: CURRENT is set only while the session it points to is running on this thread
    // (cleared whenever it parks or ends), and `f` runs on that same stack, above the Fiber.
    f(unsafe { current.as_ref() })
}

impl Fiber<'_> {
    fn enter(&self) {
        CURRENT.with(|c| c.set(ptr::from_ref(self).cast()));
    }

    fn leave() {
        CURRENT.with(|c| c.set(ptr::null()));
    }

    fn suspend(&self, why: Park) -> TimedOut {
        Self::leave();
        let timed_out = self.yielder.suspend(why);
        self.enter();
        timed_out
    }

    /// Wait for something to happen on the socket. Wakes may be spurious: try again, and park
    /// again with the same deadline. False once the deadline has passed.
    fn wait(&self, deadline: Option<Instant>) -> bool {
        self.reads.set(0);
        !self.suspend(Park::Io(deadline))
    }

    /// Fails one read after the pool was stopped, which ends the session's wait.
    fn check_stop(&self) -> io::Result<()> {
        if self.worker.stopping.get() && !self.told.replace(true) {
            return Err(stopped());
        }
        Ok(())
    }

    fn register(&self, fd: RawFd) -> io::Result<()> {
        // Once per socket: edge-triggered, for both directions. Closing the socket removes it.
        self.worker.registry.register(
            &mut SourceFd(&fd),
            self.token,
            Interest::READABLE | Interest::WRITABLE,
        )
    }

    fn started(&self) {
        if self.starting.replace(false) {
            let n = self.worker.starting.get();
            self.worker.starting.set(n - 1);
        }
    }
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "stopped")
}

/// The current session is connected: it no longer counts against `Options::starting`.
pub fn started() {
    with_current(|f| {
        if let Some(f) = f {
            f.started();
        }
    });
}

/// Whether the pool running the current session was stopped.
pub fn stopping() -> bool {
    with_current(|f| f.is_some_and(|f| f.worker.stopping.get()))
}

pub(crate) fn read(mut tcp: &TcpStream, buf: &mut [u8]) -> io::Result<usize> {
    with_current(|f| {
        let Some(f) = f else {
            return tcp.read(buf);
        };
        // A server that never stops sending would otherwise keep the worker to itself.
        f.reads.set(f.reads.get() + 1);
        if f.reads.get() > READS_PER_TURN {
            f.reads.set(0);
            f.suspend(Park::Turn);
        }
        f.check_stop()?;
        let mut deadline = None;
        loop {
            match tcp.read(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    let until = match deadline {
                        Some(d) => d,
                        None => *deadline.insert(after(tcp.read_timeout()?)),
                    };
                    if !f.wait(until) {
                        return Err(e);
                    }
                    f.check_stop()?;
                }
                r => return r,
            }
        }
    })
}

pub(crate) fn write(mut tcp: &TcpStream, buf: &[u8]) -> io::Result<usize> {
    with_current(|f| {
        let Some(f) = f else {
            return tcp.write(buf);
        };
        let mut deadline = None;
        loop {
            match tcp.write(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    let until = match deadline {
                        Some(d) => d,
                        None => *deadline.insert(after(tcp.write_timeout()?)),
                    };
                    if !f.wait(until) {
                        return Err(e);
                    }
                }
                r => return r,
            }
        }
    })
}

fn after(timeout: Option<Duration>) -> Option<Instant> {
    timeout.map(|t| Instant::now() + t)
}

pub(crate) fn connect(
    socket: &Socket,
    addr: &SocketAddr,
    timeout: Option<Duration>,
) -> io::Result<()> {
    with_current(|f| {
        let addr = (*addr).into();
        let Some(f) = f else {
            return match timeout {
                Some(t) => socket.connect_timeout(&addr, t),
                None => socket.connect(&addr),
            };
        };
        if f.worker.stopping.get() {
            return Err(stopped());
        }
        socket.set_nonblocking(true)?;
        let done = match socket.connect(&addr) {
            Ok(()) => true,
            Err(e) if e.raw_os_error() == Some(libc::EINPROGRESS) => false,
            Err(e) => return Err(e),
        };
        f.register(socket.as_raw_fd())?;
        if done {
            return Ok(());
        }
        let deadline = after(timeout);
        loop {
            if !f.wait(deadline) {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "connection timed out",
                ));
            }
            if f.worker.stopping.get() {
                return Err(stopped());
            }
            if let Some(e) = socket.take_error()? {
                return Err(e);
            }
            // Not every wake means connected: a connected socket has a peer.
            match socket.peer_addr() {
                Ok(_) => return Ok(()),
                Err(e) if e.kind() == io::ErrorKind::NotConnected => {}
                Err(e) => return Err(e),
            }
        }
    })
}

/// The sessions of one worker, and what each is waiting for.
#[derive(Default)]
struct Slots {
    slots: Vec<Option<Slot>>,
    free: Vec<usize>,
    live: usize,
    timers: BTreeSet<(Instant, usize)>,
    turns: Vec<usize>,
    /// Stacks of finished sessions, to use again.
    stacks: Vec<DefaultStack>,
}

impl Slots {
    fn reserve(&mut self) -> usize {
        self.free.pop().unwrap_or_else(|| {
            self.slots.push(None);
            self.slots.len() - 1
        })
    }

    /// Let session `i` continue until it parks or ends.
    fn resume(&mut self, i: usize, timed_out: TimedOut) {
        let Some(slot) = self.slots.get_mut(i).and_then(Option::as_mut) else {
            return;
        };
        slot.queued = false;
        if let Some(d) = slot.deadline.take() {
            self.timers.remove(&(d, i));
        }
        match slot.stack.resume(timed_out) {
            CoroutineResult::Yield(Park::Io(deadline)) => {
                slot.deadline = deadline;
                if let Some(d) = deadline {
                    self.timers.insert((d, i));
                }
            }
            CoroutineResult::Yield(Park::Turn) => {
                slot.queued = true;
                self.turns.push(i);
            }
            CoroutineResult::Return(()) => {
                if let Some(slot) = self.slots[i].take() {
                    self.stacks.push(slot.stack.into_stack());
                }
                self.free.push(i);
                self.live -= 1;
            }
        }
    }

    /// Something happened on session `i`'s socket, or it should look around.
    fn wake(&mut self, i: usize) {
        // One waiting for a turn gets it anyway.
        if matches!(self.slots.get(i), Some(Some(s)) if !s.queued) {
            self.resume(i, false);
        }
    }

    /// Leak the sessions that won't end: they never run again.
    fn abandon(&mut self) -> usize {
        for slot in self.slots.drain(..).flatten() {
            std::mem::forget(slot.stack);
        }
        std::mem::take(&mut self.live)
    }
}

/// One worker thread: sessions `first`, `first + step`, ... of the run.
fn work(
    mut poll: Poll,
    first: usize,
    step: usize,
    begun: Instant,
    opts: &Options,
    job: &dyn Job,
    control: &Control,
) {
    let registry = match poll.registry().try_clone() {
        Ok(r) => r,
        Err(e) => panic!("cannot copy the poll handle: {e}"),
    };
    // Declared before the sessions, which borrow it, so it is dropped after them.
    let worker = Worker {
        registry: &registry,
        stopping: Cell::new(false),
        starting: Cell::new(0),
    };
    let mut slots = Slots::default();
    let mut events = Events::with_capacity(1024);
    let limit = (opts.starting / step).max(1);
    let due = |n: usize| {
        opts.rate
            .map(|r| begun + Duration::from_secs_f64(n as f64 / r))
    };
    let mut next = first;
    let mut give_up = None;

    loop {
        while next < opts.count
            && !worker.stopping.get()
            && worker.starting.get() < limit
            && due(next).is_none_or(|t| t <= Instant::now())
        {
            let n = next;
            next += step;
            let stack = match slots.stacks.pop() {
                Some(s) => s,
                None => match DefaultStack::new(opts.stack_size) {
                    Ok(s) => s,
                    Err(e) => {
                        job.no_stack(n, e);
                        continue;
                    }
                },
            };
            let i = slots.reserve();
            let worker = &worker;
            worker.starting.set(worker.starting.get() + 1);
            let body = move |yielder: &Yielder<TimedOut, Park>, _: TimedOut| {
                let fiber = Fiber {
                    yielder,
                    worker,
                    token: Token(i),
                    starting: Cell::new(true),
                    told: Cell::new(false),
                    reads: Cell::new(0),
                };
                fiber.enter();
                job.run(n);
                fiber.started();
                Fiber::leave();
            };
            // SAFETY: `body` borrows `worker` and `job`. Both outlive `slots`, where the
            // coroutine stays until it has finished, is dropped, or is leaked by `abandon`,
            // after which nothing on its stack is used again.
            let stack = unsafe { Coroutine::with_stack_unchecked(stack, body) };
            slots.slots[i] = Some(Slot {
                stack,
                deadline: None,
                queued: false,
            });
            slots.live += 1;
            slots.resume(i, false);
        }

        if slots.live == 0 && (next >= opts.count || worker.stopping.get()) {
            return;
        }
        if give_up.is_some_and(|t| t <= Instant::now()) {
            control
                .abandoned
                .fetch_add(slots.abandon(), Ordering::SeqCst);
            return;
        }

        let start_at =
            (next < opts.count && !worker.stopping.get() && worker.starting.get() < limit)
                .then(|| due(next).unwrap_or(begun));
        let timer = slots.timers.first().map(|(t, _)| *t);
        let wait = if slots.turns.is_empty() {
            [start_at, timer, give_up]
                .into_iter()
                .flatten()
                .min()
                .map(|t| t.saturating_duration_since(Instant::now()))
        } else {
            Some(Duration::ZERO)
        };
        if let Err(e) = poll.poll(&mut events, wait) {
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            panic!("cannot wait for sockets: {e}");
        }

        for event in &events {
            if event.token() != WAKER {
                slots.wake(event.token().0);
            }
        }
        if !worker.stopping.get() && control.stop.load(Ordering::SeqCst) {
            worker.stopping.set(true);
            give_up = Some(Instant::now() + opts.grace);
            for i in 0..slots.slots.len() {
                slots.wake(i);
            }
        }
        let now = Instant::now();
        while let Some(&(t, i)) = slots.timers.first()
            && t <= now
        {
            slots.resume(i, true);
        }
        for i in std::mem::take(&mut slots.turns) {
            slots.resume(i, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::Sock;
    use socket2::{Domain, Type};
    use std::net::TcpListener;
    use std::sync::Mutex;

    struct Test<F>(F);

    impl<F: Fn(usize) + Sync> Job for Test<F> {
        fn run(&self, n: usize) {
            (self.0)(n)
        }
        fn no_stack(&self, n: usize, error: io::Error) {
            panic!("no stack for {n}: {error}")
        }
    }

    fn options(count: usize, workers: usize) -> Options {
        Options {
            count,
            workers,
            rate: None,
            starting: 1000,
            stack_size: DEFAULT_STACK_SIZE,
            grace: Duration::from_secs(10),
        }
    }

    /// Both ends of the connections are in this process; macOS starts with 256 files.
    fn open(addr: &SocketAddr) -> io::Result<Sock> {
        let _ = crate::process::allow_open_files(2048);
        let s = Socket::new(Domain::for_address(*addr), Type::STREAM, None)?;
        connect(&s, addr, Some(Duration::from_secs(5)))?;
        Ok(Sock(s.into()))
    }

    /// A server that runs `serve` on a thread per connection.
    fn server(serve: impl Fn(TcpStream) + Send + Sync + Clone + 'static) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for s in listener.incoming() {
                let serve = serve.clone();
                std::thread::spawn(move || serve(s.unwrap()));
            }
        });
        addr
    }

    fn until_finished(pool: &Handle) {
        let begun = Instant::now();
        while !pool.finished() {
            assert!(begun.elapsed() < Duration::from_secs(20), "stuck");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn many_sessions_share_one_thread() {
        // Nobody gets an answer until all 100 are connected and have asked.
        let all = std::sync::Arc::new(std::sync::Barrier::new(100));
        let addr = server(move |mut s| {
            let mut b = [0; 4];
            s.read_exact(&mut b).unwrap();
            all.wait();
            s.write_all(&b).unwrap();
        });
        let threads = Mutex::new(std::collections::HashSet::new());
        let done = AtomicUsize::new(0);
        let job = Test(|n: usize| {
            let mut s = open(&addr).unwrap();
            started();
            let sent = (n as u32).to_be_bytes();
            s.write_all(&sent).unwrap();
            let mut got = [0; 4];
            s.read_exact(&mut got).unwrap();
            assert_eq!(got, sent);
            threads.lock().unwrap().insert(std::thread::current().id());
            done.fetch_add(1, Ordering::SeqCst);
        });
        let ((), abandoned) = run(&options(100, 1), &job, until_finished).unwrap();
        assert_eq!(abandoned, 0);
        assert_eq!(done.load(Ordering::SeqCst), 100);
        assert_eq!(threads.lock().unwrap().len(), 1);
    }

    #[test]
    fn read_timeouts_and_refused_connections() {
        let silent = server(|s| {
            std::thread::sleep(Duration::from_secs(5));
            drop(s);
        });
        let refused = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        let job = Test(|n: usize| {
            if n == 0 {
                let e = open(&refused).unwrap_err();
                assert_eq!(e.kind(), io::ErrorKind::ConnectionRefused);
                return;
            }
            let mut s = open(&silent).unwrap();
            let t = Duration::from_millis(100);
            s.0.set_read_timeout(Some(t)).unwrap();
            for _ in 0..2 {
                let begun = Instant::now();
                let e = s.read(&mut [0; 8]).unwrap_err();
                assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
                assert!(begun.elapsed() >= t && begun.elapsed() < t * 20);
            }
        });
        run(&options(20, 2), &job, until_finished).unwrap();
    }

    #[test]
    fn stopping_ends_one_read_and_leaves_time_to_say_goodbye() {
        let addr = server(|mut s| {
            let mut b = [0; 3];
            s.read_exact(&mut b).unwrap();
            s.write_all(b"ok").unwrap();
        });
        let (up, goodbyes) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let job = Test(|_| {
            let mut s = open(&addr).unwrap();
            started();
            up.fetch_add(1, Ordering::SeqCst);
            assert!(!stopping());
            let e = s.read(&mut [0; 8]).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::ConnectionAborted);
            assert!(stopping());
            s.write_all(b"bye").unwrap();
            let mut b = [0; 2];
            s.read_exact(&mut b).unwrap();
            assert_eq!(&b, b"ok");
            goodbyes.fetch_add(1, Ordering::SeqCst);
        });
        let ((), abandoned) = run(&options(50, 3), &job, |_| {
            while up.load(Ordering::SeqCst) < 50 {
                std::thread::sleep(Duration::from_millis(5));
            }
        })
        .unwrap();
        assert_eq!(abandoned, 0);
        assert_eq!(goodbyes.load(Ordering::SeqCst), 50);
    }

    #[test]
    fn sessions_that_wont_end_are_abandoned() {
        let addr = server(|s| {
            std::thread::sleep(Duration::from_secs(30));
            drop(s);
        });
        let up = AtomicUsize::new(0);
        let job = Test(|_| {
            let mut s = open(&addr).unwrap();
            up.fetch_add(1, Ordering::SeqCst);
            loop {
                let _ = s.read(&mut [0; 8]);
            }
        });
        let opts = Options {
            grace: Duration::from_millis(200),
            ..options(4, 2)
        };
        let ((), abandoned) = run(&opts, &job, |_| {
            while up.load(Ordering::SeqCst) < 4 {
                std::thread::sleep(Duration::from_millis(5));
            }
        })
        .unwrap();
        assert_eq!(abandoned, 4);
    }

    #[test]
    fn a_busy_session_doesnt_starve_the_others() {
        // Session 0's server never stops sending; session 1 still gets its answer.
        let flood = server(|mut s| while s.write_all(&[7; 65536]).is_ok() {});
        let answer = server(|mut s| s.write_all(b"hi").unwrap());
        let answered = AtomicBool::new(false);
        let job = Test(|n: usize| {
            if n == 0 {
                let mut s = open(&flood).unwrap();
                while !answered.load(Ordering::SeqCst) {
                    s.read_exact(&mut [0; 64]).unwrap();
                }
            } else {
                let mut b = [0; 2];
                open(&answer).unwrap().read_exact(&mut b).unwrap();
                answered.store(true, Ordering::SeqCst);
            }
        });
        run(&options(2, 1), &job, until_finished).unwrap();
        assert!(answered.load(Ordering::SeqCst));
    }

    #[test]
    fn rate_and_starting_limit_the_ramp() {
        let addr = server(|mut s| {
            std::thread::sleep(Duration::from_millis(20));
            let _ = s.write_all(b"!");
        });
        let (now, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let job = Test(|_| {
            most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            let mut s = open(&addr).unwrap();
            s.read_exact(&mut [0]).unwrap();
            now.fetch_sub(1, Ordering::SeqCst);
            started();
        });
        let opts = Options {
            starting: 4,
            ..options(30, 2)
        };
        run(&opts, &job, until_finished).unwrap();
        assert!(most.load(Ordering::SeqCst) <= 4);

        let opts = Options {
            rate: Some(100.0),
            ..options(21, 2)
        };
        let begun = Instant::now();
        run(&opts, &job, until_finished).unwrap();
        assert!(begun.elapsed() >= Duration::from_millis(200));
    }
}
