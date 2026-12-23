//! NodeId, Term, Index, RequestId, Timestamp(u64 ns), IoId, TimerId.
//!
//! Spec: `docs/02-architecture.md` § Time, entropy, identity.
//! `IoId.local` resets on Recover. `IoId.incarnation` never goes backward.

use std::fmt;

/// Virtual time in nanoseconds, origin 0. Never a wall clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp(pub u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct NodeId(pub u8);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Term(pub u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Index(pub u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientId(pub u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct RequestId(pub u64);

/// Log index of the entry that opened the session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct SessionId(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    Get {
        key: Vec<u8>,
    },
    /// Answered with `ClientResp::Session`. A retry may leave a spare session, which is harmless.
    OpenSession,
    /// The request id is the number of this `Put` in its session. It starts at 1. Gaps and any
    /// arrival order are fine, but a number more than 63 below the highest is `Expired`.
    Put {
        session: SessionId,
        key: Vec<u8>,
        value: Vec<u8>,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimerId(pub u64);

/// Assigned by the harness at enqueue, not on `Effect::Send`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct MsgId(pub u64);

/// SHA-256 of some bytes, used as their name.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Hash(pub [u8; 32]);

impl fmt::Debug for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

/// Names one base: the state after `index`, whose entry had `term`. `root` is the SHA-256 of the
/// head of its file, and the head names every block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BaseRef {
    pub index: Index,
    pub term: Term,
    pub root: Hash,
}

/// Identifies in-flight I/O. Completions with a stale incarnation are ignored.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct IoId {
    pub incarnation: u64,
    pub local: u64,
}

#[cfg(test)]
mod tests {
    use super::IoId;

    #[test]
    fn io_id_is_eq_and_ord() {
        fn assert_eq_ord<T: Eq + Ord>() {}
        assert_eq_ord::<IoId>();

        let a = IoId {
            incarnation: 1,
            local: 0,
        };
        let b = IoId {
            incarnation: 1,
            local: 1,
        };
        let c = IoId {
            incarnation: 2,
            local: 0,
        };
        assert!(a < b);
        assert!(b < c);
        assert_eq!(a, a);
    }
}
