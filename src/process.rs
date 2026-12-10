//! Supervision of spawned dogecoind children: tracked spawn, reaping, signalling and stop.

use std::collections::HashMap;
use std::io;
use std::process::Command;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use nix::sys::signal::{self, Signal};
use nix::sys::wait::{waitpid, WaitPidFlag};
use nix::unistd::Pid;
use tracing::{info, warn};

use crate::config::Config;
use crate::instance::ShadowInstance;
use crate::rpc::call_rpc_with_timeout;

/// A dogecoind child this process spawned. The generation tells two children
/// apart when the kernel hands a reaped child's pid number to a later one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildPid {
    pub pid: u32,
    generation: u64,
}

impl std::fmt::Display for ChildPid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.pid)
    }
}

/// The dogecoind child of one instance, shared by every copy of that
/// instance. A spawn writes the new child here before it returns, so the
/// instance table, an in-flight create or start, its panic supervisor and
/// DELETE all see the child the moment it exists, including the replacement
/// child of an auto-height restart.
#[derive(Clone, Default)]
pub struct ChildSlot(std::sync::Arc<Mutex<Option<ChildPid>>>);

impl ChildSlot {
    pub(crate) fn get(&self) -> Option<ChildPid> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn set(&self, child: ChildPid) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(child);
    }

    #[cfg(test)]
    pub(crate) fn is_some(&self) -> bool {
        self.get().is_some()
    }

    /// Clear the slot only if it still holds `child`: an observer of an old
    /// child must not erase a replacement that was published meanwhile.
    pub(crate) fn clear_if(&self, child: ChildPid) -> bool {
        let mut slot = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if *slot == Some(child) {
            *slot = None;
            true
        } else {
            false
        }
    }
}

impl std::fmt::Debug for ChildSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.get())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildState {
    Running,
    Exited,
}

/// Live (not yet reaped) children: pid -> generation. Reaping and signalling
/// both hold this lock for the whole syscall and only act on a handle whose
/// generation matches, so nothing is ever signalled after it was reaped, even
/// through a stale clone of a `ShadowInstance`. The syscalls never block.
static LIVE_CHILDREN: Mutex<Option<HashMap<u32, u64>>> = Mutex::new(None);
static NEXT_CHILD_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn live_children() -> std::sync::MutexGuard<'static, Option<HashMap<u32, u64>>> {
    LIVE_CHILDREN.lock().unwrap_or_else(|e| e.into_inner())
}

/// Spawn `cmd` and register the child. The std `Child` handle is dropped; the
/// child is reaped only through `reap_child`.
pub(crate) fn spawn_tracked_child(cmd: &mut Command) -> io::Result<ChildPid> {
    let mut children = live_children();
    let child = cmd.spawn()?;
    let handle = ChildPid {
        pid: child.id(),
        generation: NEXT_CHILD_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    };
    children
        .get_or_insert_with(HashMap::new)
        .insert(handle.pid, handle.generation);
    Ok(handle)
}

fn is_current_child(children: &Option<HashMap<u32, u64>>, handle: ChildPid) -> bool {
    children
        .as_ref()
        .and_then(|map| map.get(&handle.pid))
        .is_some_and(|generation| *generation == handle.generation)
}

/// Reap `handle` if it has exited (non-blocking). A handle that is no longer
/// registered was already reaped and reports `Exited`.
pub(crate) fn reap_child(handle: ChildPid) -> ChildState {
    let mut children = live_children();
    if !is_current_child(&children, handle) {
        return ChildState::Exited;
    }
    let nix_pid = Pid::from_raw(handle.pid as i32);
    loop {
        match waitpid(nix_pid, Some(WaitPidFlag::WNOHANG)) {
            Ok(nix::sys::wait::WaitStatus::StillAlive) => return ChildState::Running,
            Err(nix::errno::Errno::EINTR) => continue,
            Ok(_) | Err(nix::errno::Errno::ECHILD) => {
                if let Some(map) = children.as_mut() {
                    map.remove(&handle.pid);
                }
                return ChildState::Exited;
            }
            Err(e) => {
                warn!(
                    "waitpid({}) failed: {}; treating the child as running",
                    handle, e
                );
                return ChildState::Running;
            }
        }
    }
}

/// Send `sig` to `handle` if it is still a live child. Returns whether a
/// signal was sent.
pub(crate) fn signal_child(handle: ChildPid, sig: Signal) -> bool {
    let children = live_children();
    if !is_current_child(&children, handle) {
        return false;
    }
    signal::kill(Pid::from_raw(handle.pid as i32), sig).is_ok()
}

/// Poll `reap_child` until the child exits or `timeout` passes.
pub(crate) async fn wait_child_exit(handle: ChildPid, timeout: Duration) -> ChildState {
    let deadline = Instant::now() + timeout;
    loop {
        if reap_child(handle) == ChildState::Exited {
            return ChildState::Exited;
        }
        if Instant::now() >= deadline {
            return ChildState::Running;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Run blocking filesystem work off the async worker threads.
pub(crate) async fn run_blocking<T, F>(f: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| io::Error::other(format!("blocking task failed: {}", e)))?
}

/// Gracefully stop an instance process, then force kill if needed
pub(crate) async fn stop_instance_process(
    config: &Config,
    instance: &mut ShadowInstance,
) -> anyhow::Result<()> {
    stop_instance_process_within(
        config,
        instance,
        Duration::from_secs(10),
        Duration::from_secs(10),
    )
    .await
}

/// Ask dogecoind to stop over RPC and wait up to `graceful` (RPC included) for
/// it to exit; then SIGKILL and wait up to `kill_wait`. Returns an error, with
/// `instance.pid` kept, if the child is still running after that.
async fn stop_instance_process_within(
    config: &Config,
    instance: &mut ShadowInstance,
    graceful: Duration,
    kill_wait: Duration,
) -> anyhow::Result<()> {
    let Some(pid) = instance.pid.get() else {
        return Ok(());
    };
    let start = Instant::now();

    if reap_child(pid) == ChildState::Running {
        let rpc_timeout = graceful.min(Duration::from_secs(5));
        let _ = tokio::time::timeout(
            rpc_timeout,
            call_rpc_with_timeout(config, instance, "stop", &[], rpc_timeout),
        )
        .await;
    }
    let remaining = graceful.saturating_sub(start.elapsed());
    if wait_child_exit(pid, remaining).await == ChildState::Exited {
        info!("Process {} exited gracefully", pid);
        instance.pid.clear_if(pid);
        return Ok(());
    }

    warn!("Force killing dogecoind PID {}", pid);
    signal_child(pid, Signal::SIGKILL);
    if wait_child_exit(pid, kill_wait).await == ChildState::Exited {
        instance.pid.clear_if(pid);
        return Ok(());
    }
    anyhow::bail!(
        "dogecoind PID {} is still running {:?} after SIGKILL",
        pid,
        kill_wait
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    use nix::sys::signal::Signal;
    use nix::sys::wait::{waitpid, WaitPidFlag};
    use nix::unistd::Pid;

    use crate::test_support::{spawn_sh, state_for_mock};

    #[tokio::test]
    async fn exited_child_is_reaped_once_and_never_signalled_afterwards() {
        let child = spawn_sh("exit 3");
        assert_eq!(
            wait_child_exit(child, Duration::from_secs(10)).await,
            ChildState::Exited
        );
        // Reaped: the pid is no longer a zombie of ours.
        assert!(matches!(
            waitpid(Pid::from_raw(child.pid as i32), Some(WaitPidFlag::WNOHANG)),
            Err(nix::errno::Errno::ECHILD)
        ));
        assert!(!signal_child(child, Signal::SIGKILL));
        assert_eq!(reap_child(child), ChildState::Exited);
    }

    #[tokio::test]
    async fn stale_generation_cannot_signal_or_reap_a_newer_child() {
        let child = spawn_sh("sleep 30");
        let stale = ChildPid {
            pid: child.pid,
            generation: child.generation - 1,
        };
        assert!(!signal_child(stale, Signal::SIGKILL));
        assert_eq!(reap_child(stale), ChildState::Exited);
        assert_eq!(reap_child(child), ChildState::Running, "untouched");

        assert!(signal_child(child, Signal::SIGKILL));
        assert_eq!(
            wait_child_exit(child, Duration::from_secs(10)).await,
            ChildState::Exited
        );
    }

    #[tokio::test]
    async fn stop_kills_a_child_that_ignores_sigterm_and_rpc() {
        let dir = tempfile::tempdir().unwrap();
        let (state, id) = state_for_mock(dir.path(), 1).await;
        let mut instance = state.instances.read().await[&id].clone();
        let child = spawn_sh("trap '' TERM; while :; do sleep 0.05; done");
        instance.pid.set(child);

        let started = Instant::now();
        stop_instance_process_within(
            &state.config,
            &mut instance,
            Duration::from_millis(300),
            Duration::from_secs(10),
        )
        .await
        .expect("killed");
        assert!(!instance.pid.is_some());
        assert!(started.elapsed() < Duration::from_secs(10));
        assert_eq!(reap_child(child), ChildState::Exited);
    }

    #[tokio::test]
    async fn stop_and_a_concurrent_monitor_reap_the_child_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let (state, id) = state_for_mock(dir.path(), 1).await;
        let mut instance = state.instances.read().await[&id].clone();
        let child = spawn_sh("sleep 0.2");
        instance.pid.set(child);

        let monitor = tokio::spawn(async move {
            while reap_child(child) == ChildState::Running {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        stop_instance_process_within(
            &state.config,
            &mut instance,
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("stopped");
        monitor.await.unwrap();
        assert!(!instance.pid.is_some());
        assert!(!signal_child(child, Signal::SIGKILL));
    }
}

#[cfg(test)]
mod child_slot_tests {
    use super::*;
    use crate::test_support::spawn_sh;

    /// An observer that saw the old child exit must not clear the replacement
    /// child published after it (auto-height restart within one create).
    #[tokio::test]
    async fn stale_observer_cannot_clear_a_replacement_child() {
        let slot = ChildSlot::default();
        let shared = slot.clone();
        let old = spawn_sh("exit 0");
        slot.set(old);
        assert_eq!(
            wait_child_exit(old, Duration::from_secs(10)).await,
            ChildState::Exited
        );
        let replacement = spawn_sh("sleep 30");
        shared.set(replacement);

        assert!(!slot.clear_if(old), "stale observer");
        assert_eq!(shared.get(), Some(replacement));
        assert!(signal_child(replacement, Signal::SIGKILL));
        assert_eq!(
            wait_child_exit(replacement, Duration::from_secs(10)).await,
            ChildState::Exited
        );
        assert!(slot.clear_if(replacement));
        assert!(!shared.is_some());
    }
}
