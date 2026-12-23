//! Structured `TraceRecord`s. Hash is SHA-256 of little-endian encodings. No host fields.
//!
//! Spec: `docs/02-architecture.md` D13. Do not use `std::hash::Hasher`.

use chronos_protocol::codec::put_u64_le;
use chronos_protocol::sha256::sha256;
use chronos_protocol::Timestamp;

use crate::scheduler::WorldEvent;

pub struct Trace {
    records: Vec<Vec<u8>>,
}

impl Trace {
    pub fn new() -> Self {
        Self {
            records: Vec::new(),
        }
    }

    pub fn record(&mut self, time: Timestamp, seq: u64, event: &WorldEvent) {
        self.records.push(encode_world(time, seq, event));
    }

    pub fn digest(&self) -> [u8; 32] {
        sha256(&self.concat())
    }

    pub fn concat(&self) -> Vec<u8> {
        let mut all = Vec::new();
        for rec in &self.records {
            all.extend_from_slice(rec);
        }
        all
    }
}

impl Default for Trace {
    fn default() -> Self {
        Self::new()
    }
}

pub fn digest_hex(digest: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for b in digest {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn encode_world(time: Timestamp, seq: u64, event: &WorldEvent) -> Vec<u8> {
    let mut buf = Vec::new();
    put_u64_le(&mut buf, time.0);
    put_u64_le(&mut buf, seq);
    match event {
        WorldEvent::TimerFired {
            node,
            timer,
            generation,
        } => {
            buf.push(0);
            buf.push(node.0);
            put_u64_le(&mut buf, timer.0);
            put_u64_le(&mut buf, *generation);
        }
        WorldEvent::MessageDeliver {
            from,
            to,
            msg_id,
            msg: _,
        } => {
            buf.push(1);
            buf.push(from.0);
            buf.push(to.0);
            put_u64_le(&mut buf, msg_id.0);
        }
        WorldEvent::IoComplete {
            node,
            id,
            result,
            sync: _,
            life,
        } => {
            buf.push(2);
            buf.push(node.0);
            put_u64_le(&mut buf, id.incarnation);
            put_u64_le(&mut buf, id.local);
            buf.push(u8::from(result.is_ok()));
            put_u64_le(&mut buf, *life);
        }
        WorldEvent::BaseDone {
            node,
            id,
            result,
            life,
            synced: _,
        } => {
            buf.push(11);
            buf.push(node.0);
            put_u64_le(&mut buf, id.incarnation);
            put_u64_le(&mut buf, id.local);
            buf.push(u8::from(result.is_ok()));
            put_u64_le(&mut buf, *life);
        }
        WorldEvent::BlockRead {
            node,
            read,
            result,
            life,
        } => {
            buf.push(12);
            buf.push(node.0);
            put_u64_le(&mut buf, read.incarnation);
            put_u64_le(&mut buf, read.local);
            buf.push(u8::from(result.is_ok()));
            put_u64_le(&mut buf, *life);
        }
        WorldEvent::BaseFault { node, fault } => {
            buf.push(13);
            buf.push(node.0);
            buf.push(*fault as u8);
        }
        WorldEvent::Crash { node, torn_extra } => {
            buf.push(3);
            buf.push(node.0);
            put_u64_le(&mut buf, torn_extra.unwrap_or(u64::MAX));
        }
        WorldEvent::Partition {
            from,
            to,
            connected,
            asymmetric,
        } => {
            buf.push(4);
            buf.push(from.0);
            buf.push(to.0);
            buf.push(u8::from(*connected));
            buf.push(u8::from(*asymmetric));
        }
        WorldEvent::ClientInject { node, req } => {
            buf.push(5);
            buf.push(node.0);
            put_u64_le(&mut buf, req.client.0);
            put_u64_le(&mut buf, req.request.0);
        }
        // Resolved before it is traced; encoded only for direct callers.
        WorldEvent::ClientToLeader { fallback, req } => {
            buf.push(10);
            buf.push(fallback.0);
            put_u64_le(&mut buf, req.client.0);
            put_u64_le(&mut buf, req.request.0);
        }
        WorldEvent::Recover { node } => {
            buf.push(6);
            buf.push(node.0);
        }
        WorldEvent::Dropped {
            from,
            to,
            msg_id,
            reason,
        } => {
            buf.push(7);
            buf.push(from.0);
            buf.push(to.0);
            put_u64_le(&mut buf, msg_id.0);
            buf.push(match reason {
                crate::scheduler::DropReason::Loss => 0,
                crate::scheduler::DropReason::Partition => 1,
            });
        }
        WorldEvent::FailNextFsync { node } => {
            buf.push(8);
            buf.push(node.0);
        }
        WorldEvent::FailNextAppend { node } => {
            buf.push(9);
            buf.push(node.0);
        }
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::Trace;
    use crate::scheduler::WorldEvent;
    use chronos_protocol::{NodeId, Timestamp};

    #[test]
    fn same_records_same_digest() {
        let mut a = Trace::new();
        let mut b = Trace::new();
        let ev = WorldEvent::Crash {
            node: NodeId(0),
            torn_extra: Some(0),
        };
        a.record(Timestamp(1), 0, &ev);
        b.record(Timestamp(1), 0, &ev);
        assert_eq!(a.digest(), b.digest());
    }
}
