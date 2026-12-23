//! Effects a node asks of the world.
//!
//! Spec: `docs/02-architecture.md` § Effects.
//! Timers are `ArmTimer { kind }`, not absolute deadlines. No `Apply`.

use std::sync::Arc;

use crate::base::{BaseOp, Rows};
use crate::event::Message;
use crate::types::{ClientId, Hash, IoId, NodeId, RequestId, SessionId, TimerId};
use crate::wal::record::{LogEntry, NewWal};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerKind {
    Election,
    Heartbeat,
    /// Time to try a failed base build again. Seconds, not milliseconds.
    BaseRetry,
    /// Time to apply more of what is committed. Soon, but not before the node has had a chance to
    /// send heartbeats and to read messages.
    Apply,
}

/// Contract for whoever performs these: apply them in submission order, and after the first
/// failure fail every later one without applying it. Completions may arrive in any order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IoOp {
    Append {
        bytes: Vec<u8>,
    },
    Fsync,
    /// Replaces the whole WAL, atomically: after a crash the file is the old one or this one.
    /// Durable when it completes. Later operations apply to the new file.
    Replace {
        wal: NewWal,
    },
}

/// Where to look for the bytes of a block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockSource {
    /// Anything that may know the bytes of a name. It may be wrong, late or silent, and it costs
    /// nothing but time. The leader asks `Disk` at its next heartbeat if there is no answer.
    Hint,
    /// The base file. If it does not have the right bytes, nothing does.
    Disk,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientError {
    NotFound,
    Io,
    Invalid,
    /// Not executed: this node does not lead.
    NotLeader,
    /// Not executed: too many requests are waiting. Safe to retry.
    Busy,
    /// Outcome unknown: the session is gone, or the number is too old for it. This attempt did
    /// not run, but an earlier one may have.
    Expired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientResp {
    Ok { value: Vec<u8> },
    Session { id: SessionId },
    Err(ClientError),
}

/// Memory that the node has no more use for. It is so many small pieces that freeing it takes long:
/// 0.2 s for 620,000 entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Discarded {
    pub entries: Vec<Arc<LogEntry>>,
    pub rows: Vec<Arc<Rows>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    Send {
        to: NodeId,
        msg: Message,
    },
    IoSubmit {
        id: IoId,
        op: IoOp,
    },
    /// Work on base files. Perform these one at a time, in submission order. A failed one does not
    /// stop the next. Answered by `Event::BaseDone`.
    BaseSubmit {
        id: IoId,
        op: BaseOp,
    },
    /// Fetches one block of the base `root` for a client's read. Answered by `Event::BlockRead`.
    /// The node checks the bytes against `name`.
    ReadBlock {
        read: IoId,
        root: Hash,
        name: Hash,
        offset: u64,
        len: u32,
        source: BlockSource,
    },
    /// The bytes of a block that was just read from disk and checked, for the hint to keep or not.
    /// Not answered.
    OfferHint {
        name: Hash,
        bytes: Vec<u8>,
    },
    /// Deletes every base file except `keep`, unfinished ones included. Not answered. A failure is
    /// harmless: the next one tries again.
    DropBases {
        keep: Option<Hash>,
    },
    /// Nothing depends on when or where this is dropped, so it need not hold the node up.
    Discard(Discarded),
    ArmTimer {
        id: TimerId,
        kind: TimerKind,
    },
    CancelTimer {
        id: TimerId,
    },
    Reply {
        to: ClientId,
        request: RequestId,
        resp: ClientResp,
    },
    /// The disk failed, so nothing this node believes about its disk can be trusted. Always the
    /// last effect of a batch. The interpreter must drop outstanding I/O and restart the node
    /// with `Event::Recover` from what is really on disk. Until then `step` ignores every event.
    Halt,
}
