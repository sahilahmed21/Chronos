//! Effects a node asks of the world.
//!
//! Spec: `docs/02-architecture.md` § Effects.
//! Timers are `ArmTimer { kind }`, not absolute deadlines. No `Apply`.

use crate::event::Message;
use crate::types::{ClientId, IoId, NodeId, RequestId, TimerId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerKind {
    Election,
    Heartbeat,
}

/// Contract for whoever performs these: apply them in submission order, and after the first
/// failure fail every later one without applying it. Completions may arrive in any order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IoOp {
    Append { bytes: Vec<u8> },
    Fsync,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientError {
    NotFound,
    Io,
    Invalid,
    NotLeader,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientResp {
    Ok { value: Vec<u8> },
    Err(ClientError),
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
