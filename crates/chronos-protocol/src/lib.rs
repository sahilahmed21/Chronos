//! Chronos protocol: `(State, Event) -> (State, Vec<Effect>)`.
//!
//! No I/O, no clock, no RNG. Interpreters live in `chronos-sim` and `chronos-node`.
//! Spec: `docs/02-architecture.md`.

pub mod base;
pub mod codec;
pub mod effect;
pub mod event;
pub mod kv;
pub mod raft;
pub mod recording;
pub mod sha256;
pub mod types;
pub mod wal;

pub use base::{Base, BaseError, BaseFiles, BaseOp, BaseOut};
pub use effect::{BlockSource, ClientError, ClientResp, Discarded, Effect, IoOp, TimerKind};
pub use event::{ClientReq, Event, IoError, Message};
pub use kv::machine::{Session, Sessions};
pub use raft::log::Log;
pub use raft::state::{
    Counters, Limits, Mutant, Node, PersistCookie, Role, TIMER_APPLY, TIMER_BASE_RETRY,
    TIMER_ELECTION, TIMER_HEARTBEAT,
};
pub use raft::step::step;
pub use types::{
    BaseRef, ClientId, Cmd, Hash, Index, IoId, MsgId, NodeId, RequestId, SessionId, Term, TimerId,
    Timestamp,
};
pub use wal::record::{
    decode_record, encode_record, scan, CodecError, LogEntry, LogPayload, NewWal, WalRecord,
};
