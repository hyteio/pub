//! `pub conns`: open many connections, hold them, and report how it went.

use std::collections::HashMap;
use std::io::{self, IsTerminal, Write};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use pub_core::error::{Error, ErrorKind, kind_of};
use pub_core::module::connect_any;
use pub_core::transport::Shared;
use pub_core::{
    Context, Endpoint, Module, ReceiveOptions, Registry, Result, SchemeInfo, Session, Trace, Verb,
    bail_kind, err, pool, process,
};
use serde_json::json;

use crate::cli::ConnsArgs;
use crate::messaging::{destination, resolve};

/// Replaced by the connection's number, from 1, in settings, the user name and the destination.
const NUMBER: &str = "{i}";
/// Files pub needs open besides the connections: the terminal, epoll, a CA file being read.
const OTHER_FILES: u64 = 64;
/// How long the connections get to close at the end.
const CLOSE_WAIT: Duration = Duration::from_secs(30);
/// Different reasons listed for failures and for drops; the rest are counted together.
const MAX_REASONS: usize = 10;

pub fn conns(registry: &Registry, args: ConnsArgs) -> Result<()> {
    let hold = pub_core::endpoint::parse_duration(&args.hold)
        .ok_or_else(|| err!(Usage, "invalid --hold '{}'", args.hold))?;
    let hold = (!hold.is_zero()).then_some(hold);
    if args.rate.is_some_and(|r| !r.is_finite() || r <= 0.0) {
        bail_kind!(Usage, "--rate must be more than 0");
    }
    let (mut ep, _) = resolve(registry, &args.conn)?;
    let (module, scheme) = registry.for_verb(&ep, Verb::Connections)?;
    let dest = match args.subscribe {
        true => Some(destination(module, &ep, &args.dest)?),
        false => None,
    };
    check_numbering(&ep, args.connections)?;
    check_limits(&ep, args.connections)?;
    ep.shared.0 = Some(Arc::new(Shared::default()));

    let workers = args.workers.unwrap_or_else(|| {
        std::thread::available_parallelism()
            .map_or(1, |n| n.get())
            .min(4)
    });
    let opts = pool::Options {
        count: args.connections,
        workers,
        rate: args.rate,
        starting: args.connecting,
        stack_size: pool::DEFAULT_STACK_SIZE,
        grace: CLOSE_WAIT,
    };
    let test = Test {
        registry,
        module,
        scheme: &scheme,
        ep: &ep,
        dest,
        verbose: args.conn.verbose,
        tally: Tally::default(),
    };
    let stop = process::stop_on_signal();
    let begun = Instant::now();
    let (watched, unfinished) = pool::run(&opts, &test, |pool| {
        test.watch(pool, args.connections, hold, begun, stop)
    })
    .map_err(|e| err!(Io, "cannot start the workers: {e}"))?;
    if let Some(e) = lock(&test.tally.fatal).take() {
        return Err(e);
    }

    let report = Report::new(&test, args.connections, watched, unfinished);
    let mut out = io::stdout().lock();
    if args.json {
        writeln!(out, "{:#}", report.json())?;
    } else {
        report.print(&mut out)?;
    }
    out.flush()?;
    report.verdict()
}

/// One client ID can't be used by many connections: brokers refuse the second, or (MQTT)
/// disconnect the first.
fn check_numbering(ep: &Endpoint, connections: usize) -> Result<()> {
    if connections > 1
        && let Some(id) = ep.prop("client-id").filter(|id| !id.is_empty())
        && !id.contains(NUMBER)
    {
        bail_kind!(
            Usage,
            "client-id '{id}' would be the same for every connection: put {NUMBER} in it, e.g. \
             client-id={id}-{NUMBER}"
        );
    }
    // The TLS setup is made once, for all of them.
    for key in ["ca-file", "cert", "key", "server-name", "server-spiffe-id"] {
        if ep.prop(key).is_some_and(|v| v.contains(NUMBER)) {
            bail_kind!(Usage, "{NUMBER} can't be used in {key}");
        }
    }
    Ok(())
}

/// What the operating system must allow for this many sockets.
fn check_limits(ep: &Endpoint, connections: usize) -> Result<()> {
    let files = connections as u64 + OTHER_FILES;
    if let Err(most) = process::allow_open_files(files) {
        bail_kind!(
            Usage,
            "{connections} connections need {files} open files, and this process may have {most}: \
             raise the limit (ulimit -Hn), or use fewer connections"
        );
    }
    let servers = ep.servers.len().max(1);
    if let Some(ports) = local_ports()
        && connections > ports.saturating_mul(servers)
    {
        eprintln!(
            "pub: warning: this system has {ports} local ports for connections to one server \
             address (net.ipv4.ip_local_port_range); {connections} connections to {servers} \
             may run out"
        );
    }
    Ok(())
}

/// How many connections to one address and port this system can have, where it says.
fn local_ports() -> Option<usize> {
    let range = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").ok()?;
    let mut ends = range.split_whitespace().map(str::parse::<usize>);
    let (low, high) = (ends.next()?.ok()?, ends.next()?.ok()?);
    Some((high + 1).saturating_sub(low))
}

/// Locks here are held for a moment, never across socket I/O (see `pub_core::pool`).
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Reasons for failures or drops, each with how often and which kind of error it was.
#[derive(Default)]
struct Reasons(HashMap<String, (usize, ErrorKind)>);

impl Reasons {
    fn add(&mut self, reason: String, kind: ErrorKind) {
        let reason = if self.0.len() < MAX_REASONS || self.0.contains_key(&reason) {
            reason
        } else {
            "other reasons".to_string()
        };
        self.0.entry(reason).or_insert((0, kind)).0 += 1;
    }

    fn total(&self) -> usize {
        self.0.values().map(|(n, _)| n).sum()
    }

    /// Most frequent first.
    fn sorted(&self) -> Vec<(&str, usize, ErrorKind)> {
        let mut all: Vec<_> = self
            .0
            .iter()
            .map(|(r, &(n, kind))| (r.as_str(), n, kind))
            .collect();
        all.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        all
    }
}

#[derive(Default)]
struct Tally {
    /// Attempts that ended, either way.
    tried: AtomicUsize,
    connected: AtomicUsize,
    messages: AtomicU64,
    /// Connections that got at least one message.
    served: AtomicUsize,
    /// How long each successful connection took.
    times: Mutex<Vec<Duration>>,
    failures: Mutex<Reasons>,
    drops: Mutex<Reasons>,
    /// A mistake in the command or its settings: no connection can work.
    fatal: Mutex<Option<pub_core::anyhow::Error>>,
}

/// The connections of one run, all alike but for their number.
struct Test<'a> {
    registry: &'a Registry,
    module: &'a dyn Module,
    scheme: &'a SchemeInfo,
    ep: &'a Endpoint,
    /// Subscribe to this.
    dest: Option<String>,
    verbose: u8,
    tally: Tally,
}

impl pool::Job for Test<'_> {
    fn run(&self, n: usize) {
        let number = (n + 1).to_string();
        let mut ep = self.ep.clone();
        for v in ep.props.values_mut().chain(ep.username.as_mut()) {
            if v.contains(NUMBER) {
                *v = v.replace(NUMBER, &number);
            }
        }
        // -v shows the first connection; ten thousand would be no use to anyone.
        let trace = match n {
            0 => Trace::new(self.verbose),
            _ => Trace::silent(),
        };
        let ctx = Context {
            trace,
            scheme: *self.scheme,
        };
        let begun = Instant::now();
        let mut session = match connect_any(self.module, &ep, &ctx) {
            Ok(s) => s,
            Err(e) => {
                if !pool::stopping() {
                    self.note(&self.tally.failures, &ep, e);
                    self.tally.tried.fetch_add(1, SeqCst);
                }
                return;
            }
        };
        let took = begun.elapsed();
        pool::started();
        lock(&self.tally.times).push(took);
        self.tally.connected.fetch_add(1, SeqCst);
        self.tally.tried.fetch_add(1, SeqCst);

        let ended = self.stay(session.as_mut(), &ep, &number);
        // The pool ends the wait with an error too; that one is no surprise.
        if !pool::stopping() {
            let e = ended
                .err()
                .unwrap_or_else(|| err!(Protocol, "the subscription ended"));
            self.note(&self.tally.drops, &ep, e);
        }
        let _ = session.close();
    }

    fn no_stack(&self, _: usize, e: io::Error) {
        let hint = match cfg!(target_os = "linux") {
            true => " (each connection takes two memory mappings; see vm.max_map_count)",
            false => "",
        };
        lock(&self.tally.failures).add(
            format!("no memory for the connection's stack: {e}{hint}"),
            ErrorKind::Io,
        );
        self.tally.tried.fetch_add(1, SeqCst);
    }
}

impl Test<'_> {
    /// Keep a connection busy until the pool stops or it breaks.
    fn stay(&self, session: &mut dyn Session, ep: &Endpoint, number: &str) -> Result<()> {
        let Some(name) = &self.dest else {
            return session.stay(None);
        };
        let name = name.replace(NUMBER, number);
        let dest = self
            .registry
            .destination(ep, self.module, Verb::Receive, &name);
        let opts = ReceiveOptions {
            ack: true,
            ..Default::default()
        };
        let mut first = true;
        session
            .receive(&dest, &opts, &mut |_| {
                if std::mem::take(&mut first) {
                    self.tally.served.fetch_add(1, SeqCst);
                }
                self.tally.messages.fetch_add(1, SeqCst);
                Ok(())
            })
            .map(drop)
    }

    fn note(&self, reasons: &Mutex<Reasons>, ep: &Endpoint, e: pub_core::anyhow::Error) {
        let kind = kind_of(&e).unwrap_or(ErrorKind::Io);
        if matches!(
            kind,
            ErrorKind::Usage | ErrorKind::Config | ErrorKind::Unsupported
        ) {
            lock(&self.tally.fatal).get_or_insert(e);
            return;
        }
        let mut text = format!("{e:#}");
        // The same problem has the same text for every connection.
        for (key, template) in &self.ep.props {
            if template.contains(NUMBER)
                && let Some(value) = ep.props.get(key)
            {
                text = text.replace(value.as_str(), template);
            }
        }
        lock(reasons).add(text, kind);
    }

    /// Until the connections are up and have been held, or there is no point in waiting.
    fn watch(
        &self,
        pool: &pool::Handle,
        count: usize,
        hold: Option<Duration>,
        begun: Instant,
        stop: &std::sync::atomic::AtomicBool,
    ) -> Watched {
        let show = io::stderr().is_terminal() && self.verbose == 0;
        let mut shown = Instant::now();
        let mut up: Option<Instant> = None;
        let mut interrupted = false;
        loop {
            interrupted |= stop.load(SeqCst);
            let tried = self.tally.tried.load(SeqCst);
            if up.is_none() && tried >= count {
                up = Some(Instant::now());
                Trace::new(self.verbose).info(self.progress(count, true));
            }
            if interrupted
                || pool.finished()
                || lock(&self.tally.fatal).is_some()
                || up.zip(hold).is_some_and(|(t, h)| t.elapsed() >= h)
            {
                break;
            }
            if show && shown.elapsed() >= Duration::from_millis(500) {
                shown = Instant::now();
                eprint!("\r\x1b[K{}", self.progress(count, up.is_some()));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        if show {
            eprint!("\r\x1b[K");
        }
        Watched {
            ramp: up.map_or_else(|| begun.elapsed(), |t| t - begun),
            held: up.map(|t| t.elapsed()).unwrap_or_default(),
            interrupted,
        }
    }

    fn progress(&self, count: usize, up: bool) -> String {
        let t = &self.tally;
        let mut line = format!("{} of {count} connected", t.connected.load(SeqCst));
        for (n, what) in [
            (lock(&t.failures).total(), "failed"),
            (lock(&t.drops).total(), "dropped"),
        ] {
            if n > 0 {
                line += &format!(", {n} {what}");
            }
        }
        if self.dest.is_some() {
            line += &format!(", {} messages", t.messages.load(SeqCst));
        }
        if up {
            line += "; holding";
        }
        line
    }
}

struct Watched {
    ramp: Duration,
    held: Duration,
    interrupted: bool,
}

struct Report<'a> {
    target: String,
    requested: usize,
    tally: &'a Tally,
    subscribed: bool,
    /// Sorted.
    times: Vec<Duration>,
    watched: Watched,
    unfinished: usize,
}

fn ms(d: Duration) -> f64 {
    (d.as_secs_f64() * 1e5).round() / 100.0
}

/// The nearest-rank percentile of sorted `times`.
fn percentile(times: &[Duration], p: usize) -> Duration {
    let rank = (times.len() * p).div_ceil(100).max(1);
    times.get(rank - 1).copied().unwrap_or_default()
}

impl<'a> Report<'a> {
    fn new(test: &'a Test, requested: usize, watched: Watched, unfinished: usize) -> Self {
        let mut times = lock(&test.tally.times).clone();
        times.sort();
        Report {
            target: test.ep.display_url(),
            requested,
            tally: &test.tally,
            subscribed: test.dest.is_some(),
            times,
            watched,
            unfinished,
        }
    }

    fn percentiles(&self) -> [(&'static str, f64); 4] {
        [("p50", 50), ("p95", 95), ("p99", 99), ("max", 100)]
            .map(|(name, p)| (name, ms(percentile(&self.times, p))))
    }

    fn json(&self) -> serde_json::Value {
        let list = |r: &Mutex<Reasons>| -> Vec<_> {
            lock(r)
                .sorted()
                .into_iter()
                .map(|(reason, count, kind)| {
                    json!({"reason": reason, "count": count, "exit_code": kind.exit_code()})
                })
                .collect()
        };
        let t = self.tally;
        let mut out = json!({
            "target": self.target,
            "requested": self.requested,
            "connected": self.times.len(),
            "failed": lock(&t.failures).total(),
            "dropped": lock(&t.drops).total(),
            "interrupted": self.watched.interrupted,
            "ramp_ms": ms(self.watched.ramp),
            "held_ms": ms(self.watched.held),
        });
        if !self.times.is_empty() {
            out["connect_ms"] = self
                .percentiles()
                .into_iter()
                .map(|(k, v)| (k.to_string(), json!(v)))
                .collect();
        }
        if self.subscribed {
            out["messages"] = json!(t.messages.load(SeqCst));
            out["without_messages"] = json!(self.without_messages());
        }
        out["failures"] = json!(list(&t.failures));
        out["drops"] = json!(list(&t.drops));
        out["not_closed"] = json!(self.unfinished);
        out
    }

    fn without_messages(&self) -> usize {
        self.times.len() - self.tally.served.load(SeqCst).min(self.times.len())
    }

    fn print(&self, out: &mut dyn Write) -> io::Result<()> {
        let t = self.tally;
        let ramp = self.watched.ramp.as_secs_f64();
        writeln!(
            out,
            "{} {} of {} connected in {ramp:.2} s ({:.0}/s)",
            self.target,
            self.times.len(),
            self.requested,
            self.times.len() as f64 / ramp.max(0.001),
        )?;
        for (name, reasons) in [("failed", &t.failures), ("dropped", &t.drops)] {
            let reasons = lock(reasons);
            writeln!(out, "  {name:<9} {}", reasons.total())?;
            for (reason, n, _) in reasons.sorted() {
                writeln!(out, "            {n} x {reason}")?;
            }
        }
        if !self.times.is_empty() {
            let times = self.percentiles().map(|(k, v)| format!("{k} {v} ms"));
            writeln!(out, "  {:<9} {}", "connect", times.join(", "))?;
        }
        writeln!(
            out,
            "  {:<9} {:.1} s{}",
            "held",
            self.watched.held.as_secs_f64(),
            if self.watched.interrupted {
                " (interrupted)"
            } else {
                ""
            }
        )?;
        if self.subscribed {
            writeln!(
                out,
                "  {:<9} {} ({} connections got none)",
                "messages",
                t.messages.load(SeqCst),
                self.without_messages()
            )?;
        }
        if self.unfinished > 0 {
            writeln!(
                out,
                "  {:<9} {} did not close within {} s",
                "unclosed",
                self.unfinished,
                CLOSE_WAIT.as_secs()
            )?;
        }
        Ok(())
    }

    /// An error of the most common kind if any connection failed or was dropped.
    fn verdict(&self) -> Result<()> {
        let (failures, drops) = (lock(&self.tally.failures), lock(&self.tally.drops));
        let (failed, dropped) = (failures.total(), drops.total());
        let worst = [failures.sorted(), drops.sorted()]
            .concat()
            .into_iter()
            .max_by_key(|&(_, n, _)| n);
        let Some((_, _, kind)) = worst else {
            return Ok(());
        };
        Err(Error::new(
            kind,
            format!(
                "of {} connections, {failed} failed and {dropped} dropped",
                self.requested
            ),
        )
        .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_are_nearest_rank() {
        let times: Vec<_> = (1..=200).map(Duration::from_millis).collect();
        for (p, want) in [(50, 100), (95, 190), (99, 198), (100, 200)] {
            assert_eq!(percentile(&times, p), Duration::from_millis(want));
        }
        assert_eq!(percentile(&times[..1], 50), Duration::from_millis(1));
        assert_eq!(percentile(&[], 50), Duration::ZERO);
    }

    #[test]
    fn reasons_are_counted_and_capped() {
        let mut r = Reasons::default();
        for i in 0..MAX_REASONS + 5 {
            r.add(format!("reason {i}"), ErrorKind::Io);
        }
        r.add("reason 3".into(), ErrorKind::Io);
        assert_eq!(r.total(), MAX_REASONS + 6);
        let sorted = r.sorted();
        assert_eq!(sorted[0], ("other reasons", 5, ErrorKind::Io));
        assert_eq!(sorted[1], ("reason 3", 2, ErrorKind::Io));
        assert_eq!(sorted.len(), MAX_REASONS + 1);
    }
}
