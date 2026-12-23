//! Real timers from `ArmTimer { kind }`. The event loop sleeps until the next one.
//!
//! `Instant`, not `SystemTime`: a timeout must not jump when somebody sets the clock.
//! Spec: `docs/02-architecture.md` D15.

use std::collections::hash_map::RandomState;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hasher};
use std::time::{Duration, Instant};

use chronos_protocol::{TimerId, TimerKind};

/// Time until a failed base build is tried again.
const BASE_RETRY: Duration = Duration::from_secs(2);
/// Clients get a turn between two parts of a long log, each of which takes about 20 ms.
const APPLY_PAUSE: Duration = Duration::from_millis(1);

pub struct Timers {
    election: Duration,
    heartbeat: Duration,
    armed: BTreeMap<TimerId, Instant>,
}

impl Timers {
    /// Election timeouts are between `election` and twice that. A follower must miss several
    /// heartbeats before it campaigns.
    pub fn new(election: Duration) -> Self {
        Self {
            election,
            heartbeat: election / 6,
            armed: BTreeMap::new(),
        }
    }

    pub fn arm(&mut self, id: TimerId, kind: TimerKind) {
        let after = match kind {
            TimerKind::Election => self.election + random_up_to(self.election),
            TimerKind::Heartbeat => self.heartbeat,
            TimerKind::BaseRetry => BASE_RETRY,
            TimerKind::Apply => APPLY_PAUSE,
        };
        self.armed.insert(id, Instant::now() + after);
    }

    pub fn cancel(&mut self, id: TimerId) {
        self.armed.remove(&id);
    }

    pub fn next(&self) -> Option<Instant> {
        self.armed.values().min().copied()
    }

    /// Takes the timer that has been due for longest.
    pub fn take_due(&mut self) -> Option<TimerId> {
        let (id, at) = self.armed.iter().min_by_key(|(_, at)| **at)?;
        let id = (*at <= Instant::now()).then_some(*id)?;
        self.armed.remove(&id);
        Some(id)
    }
}

/// `std` has no random numbers, but it seeds its hash maps with some.
pub fn random_up_to(max: Duration) -> Duration {
    let nanos = u64::try_from(max.as_nanos()).unwrap_or(u64::MAX);
    let random = RandomState::new().build_hasher().finish();
    Duration::from_nanos(random % nanos.saturating_add(1).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::{TIMER_ELECTION, TIMER_HEARTBEAT};

    #[test]
    fn timers_fire_once_in_order_and_election_timeouts_differ() {
        let mut timers = Timers::new(Duration::from_millis(12));
        timers.arm(TIMER_ELECTION, TimerKind::Election);
        timers.arm(TIMER_HEARTBEAT, TimerKind::Heartbeat);
        assert_eq!(timers.take_due(), None);
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(timers.take_due(), Some(TIMER_HEARTBEAT));
        assert_eq!(timers.take_due(), Some(TIMER_ELECTION));
        assert_eq!((timers.take_due(), timers.next()), (None, None));

        let deadline = |_| {
            timers.arm(TIMER_ELECTION, TimerKind::Election);
            let left = timers.next().unwrap() - Instant::now();
            assert!(left <= Duration::from_millis(24));
            left
        };
        let mut left: Vec<Duration> = (0..20).map(deadline).collect();
        left.sort();
        assert!(left[19] - left[0] > Duration::from_millis(1));
        timers.cancel(TIMER_ELECTION);
        assert_eq!(timers.next(), None);
    }
}
