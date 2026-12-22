//! Self-healing wrapper for long-running capture sessions.
//!
//! A live capture can end because of a device unplug, a driver hiccup, or the
//! game restarting its socket. Instead of treating that as fatal, [`supervise`]
//! reruns a capture attempt with capped exponential backoff until either the
//! session ends cleanly or the caller asks to stop. The runner closure decides
//! whether each attempt wants a restart ([`Attempt::Restart`]) or is finished
//! ([`Attempt::Done`]); the supervisor owns the backoff schedule so it can be
//! unit-tested deterministically against a scripted runner.

use std::time::Duration;

use tracing::{info, warn};

/// What the supervisor should do after one capture attempt ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attempt {
    /// The attempt ended unexpectedly; restart it after the backoff delay.
    Restart,
    /// The attempt is finished (user stop, clean end, or unrecoverable error).
    Done,
}

/// Backoff schedule for restarts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartPolicy {
    /// Delay before the first restart.
    pub base: Duration,
    /// Upper bound on the (doubling) delay.
    pub max: Duration,
    /// Stop after this many restarts (`None` = retry forever).
    pub max_restarts: Option<u32>,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(1),
            max: Duration::from_secs(30),
            max_restarts: None,
        }
    }
}

impl RestartPolicy {
    /// Delay before restart number `restarts` (0 = first restart): `base << n`, capped.
    #[must_use]
    pub fn backoff(&self, restarts: u32) -> Duration {
        let shift = restarts.min(31);
        let millis = (self.base.as_millis() as u64).saturating_mul(1u64 << shift);
        Duration::from_millis(millis.min(self.max.as_millis() as u64))
    }
}

/// Tally of what the supervisor did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SupervisorStats {
    /// Capture attempts launched (the first run plus every restart).
    pub attempts: u32,
    /// Restarts triggered by [`Attempt::Restart`].
    pub restarts: u32,
}

/// Run `attempt` repeatedly with backoff until it returns [`Attempt::Done`],
/// `should_stop` becomes true, or `policy.max_restarts` is reached.
///
/// `sleep` is injected so tests can run without wall-clock delays. `attempt`
/// receives the number of restarts already performed (0 for the first run) so a
/// caller can vary behavior per attempt.
pub fn supervise<F, S>(
    policy: &RestartPolicy,
    should_stop: impl Fn() -> bool,
    mut attempt: F,
    mut sleep: S,
) -> SupervisorStats
where
    F: FnMut(u32) -> Attempt,
    S: FnMut(Duration),
{
    let mut stats = SupervisorStats::default();
    loop {
        if should_stop() {
            break;
        }
        stats.attempts += 1;
        if attempt(stats.restarts) == Attempt::Done {
            break;
        }
        if should_stop() {
            break;
        }
        if policy.max_restarts.is_some_and(|max| stats.restarts >= max) {
            warn!(restarts = stats.restarts, "capture restart limit reached");
            break;
        }
        let delay = policy.backoff(stats.restarts);
        stats.restarts += 1;
        info!(
            restarts = stats.restarts,
            delay_ms = delay.as_millis(),
            "restarting capture after backoff"
        );
        sleep(delay);
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    #[test]
    fn backoff_doubles_and_caps() {
        let policy = RestartPolicy {
            base: Duration::from_millis(100),
            max: Duration::from_millis(1000),
            max_restarts: None,
        };
        assert_eq!(policy.backoff(0), Duration::from_millis(100));
        assert_eq!(policy.backoff(1), Duration::from_millis(200));
        assert_eq!(policy.backoff(3), Duration::from_millis(800));
        assert_eq!(policy.backoff(8), Duration::from_millis(1000));
    }

    #[test]
    fn restarts_with_increasing_backoff_until_done() {
        let policy = RestartPolicy {
            base: Duration::from_millis(10),
            max: Duration::from_secs(1),
            max_restarts: None,
        };
        let calls = Cell::new(0u32);
        let delays = RefCell::new(Vec::new());
        let stats = supervise(
            &policy,
            || false,
            |restarts| {
                calls.set(calls.get() + 1);
                assert_eq!(restarts, calls.get() - 1);
                if calls.get() < 3 {
                    Attempt::Restart
                } else {
                    Attempt::Done
                }
            },
            |delay| delays.borrow_mut().push(delay),
        );
        assert_eq!(stats.attempts, 3);
        assert_eq!(stats.restarts, 2);
        assert_eq!(
            delays.into_inner(),
            vec![Duration::from_millis(10), Duration::from_millis(20)]
        );
    }

    #[test]
    fn stop_predicate_halts_before_running() {
        let policy = RestartPolicy::default();
        let stats = supervise(&policy, || true, |_| Attempt::Restart, |_| {});
        assert_eq!(stats, SupervisorStats::default());
    }

    #[test]
    fn max_restarts_is_honored() {
        let policy = RestartPolicy {
            base: Duration::from_millis(1),
            max: Duration::from_millis(1),
            max_restarts: Some(2),
        };
        let stats = supervise(&policy, || false, |_| Attempt::Restart, |_| {});
        assert_eq!(stats.attempts, 3);
        assert_eq!(stats.restarts, 2);
    }
}
