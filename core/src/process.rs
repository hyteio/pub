//! Process-wide setup for the `pub` binary.

/// Exit quietly when the reader of stdout goes away (`pub modules | head`), as
/// `cat` does. Rust ignores SIGPIPE by default, which turns that into a write
/// error, and into a panic for `println!`.
pub fn default_sigpipe() {
    #[cfg(unix)]
    // SAFETY: restoring the default disposition of a signal, before any
    // threads are started.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

/// Set when the user asks the command to stop (see [`stop_on_signal`]).
#[cfg(unix)]
static STOP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(unix)]
extern "C" fn note_stop(sig: libc::c_int) {
    STOP.store(true, std::sync::atomic::Ordering::SeqCst);
    // SAFETY: signal is async-signal-safe. The next Ctrl-C ends the process the usual way.
    unsafe { libc::signal(sig, libc::SIG_DFL) };
}

/// From now on, the first Ctrl-C (or SIGTERM) only sets the returned flag, so the command can
/// finish properly; a second one ends the process.
#[cfg(unix)]
pub fn stop_on_signal() -> &'static std::sync::atomic::AtomicBool {
    let handler = note_stop as extern "C" fn(libc::c_int);
    for sig in [libc::SIGINT, libc::SIGTERM] {
        // SAFETY: installing a handler that only does async-signal-safe things.
        unsafe { libc::signal(sig, handler as libc::sighandler_t) };
    }
    &STOP
}

/// Make sure this process may have `needed` files (and sockets) open, raising its soft limit
/// when the hard one allows. Otherwise the error is the most it can have.
#[cfg(unix)]
pub fn allow_open_files(needed: u64) -> Result<(), u64> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit and setrlimit only read and write the struct they are given.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) != 0 {
            return Ok(());
        }
        if lim.rlim_cur >= needed {
            return Ok(());
        }
        if lim.rlim_max < needed {
            return Err(lim.rlim_max);
        }
        let before = lim.rlim_cur;
        lim.rlim_cur = needed;
        // macOS refuses more than kern.maxfilesperproc even when the hard limit is higher.
        if libc::setrlimit(libc::RLIMIT_NOFILE, &lim) != 0 {
            return Err(before);
        }
    }
    Ok(())
}
