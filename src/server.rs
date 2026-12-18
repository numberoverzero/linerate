use crate::{log, memory, replay, ring, transport};
use std::path::Path;
use std::{io, time::Duration};
use tokio::{runtime::Builder, signal, sync::watch};

const SOCKET_WORKERS: usize = 4;
pub(crate) const IDLE: Duration = Duration::from_secs(30);
const CONNECTION_GRACE: Duration = Duration::from_secs(1);

#[derive(PartialEq)]
pub(crate) enum Phase {
    Running,
    Draining,
    Drained,
}

#[cfg(unix)]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => (),
            _ = terminate.recv() => (),
        }
    })
}

#[cfg(windows)]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    let mut interrupt = signal::windows::ctrl_c()?;
    Ok(async move {
        interrupt.recv().await;
    })
}

/// Run a standalone socket server until interrupted. This blocking entry point
/// owns its Tokio runtime and installs process signal handlers. To use a log
/// inside an application without opening a listener, see [`crate::Log`].
pub fn serve(path: &Path, listen: &str, window_mib: usize, replay_slots: usize) -> io::Result<()> {
    let runtime = Builder::new_multi_thread()
        .worker_threads(SOCKET_WORKERS)
        .enable_all()
        .build()?;
    let stop = {
        let _entered = runtime.enter();
        stop_signal()?
    };
    let ring = ring::Ring::new(window_mib, SOCKET_WORKERS)?;
    let replay = replay::Pool::new(replay_slots)?;
    let group = memory::buffer(log::GROUP_BUFFER)?;

    let listener = runtime.block_on(transport::Listener::bind(listen))?;
    let address = listener.local_addr()?;
    let (log, workers) = log::open(path, ring, group, |e| eprintln!("append stopped: {e}"))?;
    let (phase, _) = watch::channel(Phase::Running);
    {
        let state = log.published.borrow();
        eprintln!(
            "{} listen={} first={} head={}",
            path.display(),
            address,
            state.first_id,
            state.head,
        );
    }
    let listening: io::Result<()> = runtime.block_on(async {
        tokio::pin!(stop);
        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break Ok(()),
                _ = workers.trim_failed.notified() => break Ok(()),
                accepted = listener.accept(&log, &replay, &phase) => accepted?,
            }
        }
    });

    drop(listener);
    phase.send_replace(Phase::Draining);
    drop(log.input);
    eprintln!("stopping");
    workers.join(|drained| {
        if drained && listening.is_ok() {
            phase.send_replace(Phase::Drained);
            // Final replies and writer half-closes share one deadline.
            runtime.block_on(async {
                let _ = tokio::time::timeout(CONNECTION_GRACE, phase.closed()).await;
            });
        }
        // Abandoned replay reads can outlive their sockets.
        runtime.shutdown_background();
    })?;
    listening?;
    let state = log.published.borrow();
    eprintln!("stopped first={} head={}", state.first_id, state.head);
    Ok(())
}
