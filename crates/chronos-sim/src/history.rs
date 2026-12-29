//! Client invoke/ok/fail history for linearizability (Porcupine-style).
//!
//! Ops are keyed by `(client, request)`. Retries are the same op. Incomplete
//! ops (no Reply) are allowed. Happens-before is `(time, seq)`.
//! Spec: `docs/02-architecture.md` § Black-box (KV).

use std::collections::{BTreeMap, BTreeSet};

use chronos_protocol::{ClientError, ClientId, ClientReq, ClientResp, Cmd, RequestId, Timestamp};

use crate::check::{CheckFail, CheckName};

/// Width of the bit mask in `search`.
const MAX_OPS: usize = 64;

type Stamp = (Timestamp, u64);
/// The value of the one key being checked.
type LinState = Option<Vec<u8>>;
type LinCache = BTreeSet<(u64, LinState)>;

#[derive(Clone, Debug)]
struct HistoryOp {
    cmd: Cmd,
    invoke: Stamp,
    complete: Option<Stamp>,
    result: Option<ClientResp>,
    /// Attempts sent but not answered yet. Any of them may still be applied.
    open: u32,
    /// Some attempt was answered `Io` or `Expired`, so it may still be applied.
    maybe: bool,
}

impl HistoryOp {
    fn key(&self) -> Option<&[u8]> {
        match &self.cmd {
            Cmd::Get { key } | Cmd::Put { key, .. } => Some(key),
            Cmd::OpenSession => None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct History {
    ops: BTreeMap<(ClientId, RequestId), HistoryOp>,
    order: Vec<(ClientId, RequestId)>,
}

impl History {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one attempt. Attempts with the same `(client, request)` are one operation that
    /// starts at the first attempt.
    pub fn invoke(&mut self, at: Timestamp, seq: u64, req: &ClientReq) {
        let key = (req.client, req.request);
        if let Some(op) = self.ops.get_mut(&key) {
            op.open = op.open.saturating_add(1);
            if op.result.as_ref().is_some_and(is_definite_fail) {
                op.complete = None;
                op.result = None;
            }
            return;
        }
        self.order.push(key);
        self.ops.insert(
            key,
            HistoryOp {
                cmd: req.cmd.clone(),
                invoke: (at, seq),
                complete: None,
                result: None,
                open: 1,
                maybe: false,
            },
        );
    }

    /// Record a reply to one attempt. The first success completes the operation. A definite
    /// failure completes it only when no other attempt can still be applied. `Io` and `Expired`
    /// mean "unknown", so they leave the operation incomplete. Unmatched Reply is a recorder error.
    pub fn complete(
        &mut self,
        at: Timestamp,
        seq: u64,
        client: ClientId,
        request: RequestId,
        resp: ClientResp,
    ) -> Result<(), CheckFail> {
        let key = (client, request);
        let Some(op) = self.ops.get_mut(&key) else {
            return Err(CheckFail::new(
                CheckName::UnmatchedReply,
                format!("Reply for {client:?} {request:?} with no invoke"),
            ));
        };
        op.open = op.open.saturating_sub(1);
        if op.complete.is_some() {
            return Ok(());
        }
        if is_unknown(&resp) {
            op.maybe = true;
            return Ok(());
        }
        if is_definite_fail(&resp) && (op.open > 0 || op.maybe) {
            return Ok(());
        }
        op.complete = Some((at, seq));
        op.result = Some(resp);
        Ok(())
    }

    /// Every key any operation touched, in order.
    pub fn keys(&self) -> BTreeSet<Vec<u8>> {
        self.ops
            .values()
            .filter_map(|op| op.key().map(<[u8]>::to_vec))
            .collect()
    }

    /// Whether the operation was executed and got its answer.
    pub fn answered(&self, client: ClientId, request: RequestId) -> bool {
        self.ops
            .get(&(client, request))
            .and_then(|op| op.result.as_ref())
            .is_some_and(|resp| !is_definite_fail(resp))
    }

    /// The place of an operation in `ops`.
    pub fn position(&self, client: ClientId, request: RequestId) -> usize {
        let key = (client, request);
        self.order.iter().position(|k| *k == key).unwrap_or(0)
    }

    /// Every operation in the order of its first attempt: who asked what and when, and the final
    /// answer if there is one.
    pub fn ops(
        &self,
    ) -> impl Iterator<Item = (ClientId, &Cmd, Timestamp, Option<(Timestamp, &ClientResp)>)> + '_
    {
        self.order.iter().map(|key| {
            let op = &self.ops[key];
            let answer = op.complete.map(|c| c.0).zip(op.result.as_ref());
            (key.0, &op.cmd, op.invoke.0, answer)
        })
    }

    /// The place in `ops` of the first answer that no order of the operations can explain. Before
    /// it the history had an order, and nothing that comes later can give it one again.
    pub fn first_impossible_answer(&self) -> Option<usize> {
        let mut answers: Vec<_> = self
            .ops
            .iter()
            .filter_map(|(key, op)| Some((op.complete?, *key)))
            .collect();
        answers.sort_unstable();
        let (_, key) = answers.into_iter().find(|last| {
            let mut then = self.clone();
            then.order.retain(|k| then.ops[k].invoke <= last.0);
            for (key, op) in &mut then.ops {
                if op.complete.is_some_and(|c| (c, *key) > *last) {
                    op.complete = None;
                    op.result = None;
                }
            }
            then.linearizable().is_err()
        })?;
        Some(self.position(key.0, key.1))
    }

    pub fn linearizable(&self) -> Result<(), CheckFail> {
        if self.ops.len() > MAX_OPS {
            return Err(CheckFail::new(
                CheckName::CheckerCapacity,
                format!("history has {} ops, cap {MAX_OPS}", self.ops.len()),
            ));
        }
        // A history is linearizable exactly when the history of every single key is.
        for key in self.keys() {
            let ops: Vec<&HistoryOp> = self
                .order
                .iter()
                .filter_map(|k| self.ops.get(k))
                .filter(|op| op.key() == Some(key.as_slice()))
                .collect();
            if !key_is_linearizable(&ops) {
                return Err(CheckFail::new(
                    CheckName::Linearizability,
                    format!(
                        "no linearization of the client history of key {:?}",
                        String::from_utf8_lossy(&key)
                    ),
                ));
            }
        }
        Ok(())
    }
}

/// Searches for an order of `ops`, which all use one key.
///
/// Operations that cannot change the verdict are left out, because the search is exponential in
/// concurrent ones: definite failures, unanswered reads, and unanswered writes whose value no
/// read returned. Such a write either never ran or was overwritten before anybody looked.
fn key_is_linearizable(ops: &[&HistoryOp]) -> bool {
    let seen = |value: &[u8]| {
        ops.iter().any(|op| {
            matches!(op.cmd, Cmd::Get { .. })
                && matches!(&op.result, Some(ClientResp::Ok { value: v }) if v == value)
        })
    };
    let ops: Vec<&HistoryOp> = ops
        .iter()
        .copied()
        .filter(|op| match (&op.result, &op.cmd) {
            (Some(resp), _) => !is_definite_fail(resp),
            (None, Cmd::Put { value, .. }) => seen(value),
            (None, _) => false,
        })
        .collect();
    let n = ops.len();
    let mut preds = vec![0u64; n];
    for i in 0..n {
        for j in 0..n {
            if ops[i].complete.is_some_and(|done| done < ops[j].invoke) {
                preds[j] |= 1u64 << i;
            }
        }
    }
    let remaining = if n == 64 { u64::MAX } else { (1u64 << n) - 1 };
    search(&None, remaining, &ops, &preds, &mut LinCache::new())
}

fn spec_apply(state: &mut LinState, cmd: &Cmd) -> ClientResp {
    match cmd {
        Cmd::Get { .. } => match state {
            Some(value) => ClientResp::Ok {
                value: value.clone(),
            },
            None => ClientResp::Err(ClientError::NotFound),
        },
        Cmd::Put { value, .. } => {
            *state = Some(value.clone());
            ClientResp::Ok {
                value: value.clone(),
            }
        }
        // Has no key, so it is never part of a search.
        Cmd::OpenSession => ClientResp::Err(ClientError::Invalid),
    }
}

fn is_definite_fail(resp: &ClientResp) -> bool {
    matches!(
        resp,
        ClientResp::Err(ClientError::Invalid | ClientError::NotLeader | ClientError::Busy)
    )
}

/// `Io` may have been applied (fsync failed after append/replicate). `Expired` says that an earlier
/// attempt may have been. Spec: unknown/timeout-after-possible-apply stays incomplete, not a
/// definite miss.
fn is_unknown(resp: &ClientResp) -> bool {
    matches!(
        resp,
        ClientResp::Err(ClientError::Io | ClientError::Expired)
    )
}

fn search(
    state: &LinState,
    remaining: u64,
    ops: &[&HistoryOp],
    preds: &[u64],
    cache: &mut LinCache,
) -> bool {
    if remaining == 0 {
        return true;
    }
    if !cache.insert((remaining, state.clone())) {
        return false;
    }
    let n = ops.len();
    for i in 0..n {
        let bit = 1u64 << i;
        if remaining & bit == 0 {
            continue;
        }
        if preds[i] & remaining != 0 {
            continue;
        }
        let rest = remaining ^ bit;
        match ops[i].result.as_ref() {
            Some(resp) => {
                let mut next = state.clone();
                let got = spec_apply(&mut next, &ops[i].cmd);
                if &got == resp && search(&next, rest, ops, preds, cache) {
                    return true;
                }
            }
            None => {
                if search(state, rest, ops, preds, cache) {
                    return true;
                }
                let mut next = state.clone();
                spec_apply(&mut next, &ops[i].cmd);
                if search(&next, rest, ops, preds, cache) {
                    return true;
                }
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::{ClientId, RequestId, SessionId};

    fn put_req(request: u64, value: &[u8]) -> ClientReq {
        ClientReq {
            client: ClientId(1),
            request: RequestId(request),
            cmd: Cmd::Put {
                session: SessionId(1),
                key: b"k".to_vec(),
                value: value.to_vec(),
            },
        }
    }

    fn get_req(client: u64, request: u64) -> ClientReq {
        ClientReq {
            client: ClientId(client),
            request: RequestId(request),
            cmd: Cmd::Get { key: b"k".to_vec() },
        }
    }

    fn ok(value: &[u8]) -> ClientResp {
        ClientResp::Ok {
            value: value.to_vec(),
        }
    }

    #[test]
    fn put_then_get_is_linearizable() {
        let mut h = History::new();
        h.invoke(Timestamp(1), 0, &put_req(1, b"v"));
        h.complete(Timestamp(2), 0, ClientId(1), RequestId(1), ok(b"v"))
            .unwrap();
        h.invoke(Timestamp(3), 0, &get_req(1, 2));
        h.complete(Timestamp(4), 0, ClientId(1), RequestId(2), ok(b"v"))
            .unwrap();
        assert!(h.linearizable().is_ok());
    }

    #[test]
    fn get_before_put_in_real_time_is_not_linearizable() {
        let mut h = History::new();
        h.invoke(Timestamp(1), 0, &get_req(1, 1));
        h.complete(Timestamp(2), 0, ClientId(1), RequestId(1), ok(b"v"))
            .unwrap();
        h.invoke(Timestamp(3), 0, &put_req(2, b"v"));
        h.complete(Timestamp(4), 0, ClientId(1), RequestId(2), ok(b"v"))
            .unwrap();
        assert!(h.linearizable().is_err());
    }

    #[test]
    fn io_put_then_get_same_value_is_linearizable() {
        let mut h = History::new();
        h.invoke(Timestamp(1), 0, &put_req(1, b"a"));
        h.complete(
            Timestamp(2),
            0,
            ClientId(1),
            RequestId(1),
            ClientResp::Err(ClientError::Io),
        )
        .unwrap();
        h.invoke(Timestamp(3), 0, &get_req(2, 2));
        h.complete(Timestamp(4), 0, ClientId(2), RequestId(2), ok(b"a"))
            .unwrap();
        assert!(
            h.linearizable().is_ok(),
            "Io is unknown, not a definite miss; Get may observe the Put"
        );
    }

    #[test]
    fn incomplete_ops_do_not_crash_the_checker() {
        let mut h = History::new();
        h.invoke(Timestamp(1), 0, &put_req(1, b"v"));
        assert!(h.linearizable().is_ok());
    }

    #[test]
    fn retry_same_ids_is_one_op() {
        let mut h = History::new();
        let req = put_req(1, b"v");
        h.invoke(Timestamp(1), 0, &req);
        h.invoke(Timestamp(2), 0, &req);
        h.complete(Timestamp(3), 0, ClientId(1), RequestId(1), ok(b"v"))
            .unwrap();
        assert_eq!(h.ops.len(), 1);
        assert!(h.linearizable().is_ok());
    }

    #[test]
    fn not_leader_does_not_close_an_earlier_in_flight_op() {
        let mut h = History::new();
        h.invoke(Timestamp(1), 1, &put_req(1, b"a"));
        h.invoke(Timestamp(1), 2, &put_req(2, b"b"));
        h.complete(
            Timestamp(1),
            2,
            ClientId(1),
            RequestId(2),
            ClientResp::Err(ClientError::NotLeader),
        )
        .unwrap();
        assert!(h.ops[&(ClientId(1), RequestId(1))].complete.is_none());
        assert!(h.ops[&(ClientId(1), RequestId(2))].complete.is_some());
    }

    /// Replays `(request, is_put, reply)` steps in order; `None` is an attempt.
    fn check_steps(steps: &[(u64, bool, Option<ClientResp>)]) -> Result<(), CheckFail> {
        let mut h = History::new();
        for (i, (r, put, reply)) in steps.iter().enumerate() {
            let t = i as u64;
            match reply {
                None if *put => h.invoke(Timestamp(t), t, &put_req(*r, b"a")),
                None => h.invoke(Timestamp(t), t, &get_req(1, *r)),
                Some(resp) => {
                    h.complete(Timestamp(t), t, ClientId(1), RequestId(*r), resp.clone())?
                }
            }
        }
        h.linearizable()
    }

    fn err(e: ClientError) -> Option<ClientResp> {
        Some(ClientResp::Err(e))
    }

    #[test]
    fn not_leader_then_successful_retry_is_one_successful_put() {
        check_steps(&[
            (1, true, None),
            (1, true, err(ClientError::NotLeader)),
            (1, true, None),
            (1, true, Some(ok(b"a"))),
            (2, false, None),
            (2, false, Some(ok(b"a"))),
        ])
        .unwrap();
    }

    #[test]
    fn io_then_retry_may_take_effect_late() {
        for unknown in [ClientError::Io, ClientError::Expired] {
            check_steps(&[
                (1, true, None),
                (1, true, err(unknown)),
                (2, false, None),
                (2, false, err(ClientError::NotFound)),
                (1, true, None),
                (1, true, Some(ok(b"a"))),
                (3, false, None),
                (3, false, Some(ok(b"a"))),
            ])
            .unwrap();
        }
    }

    /// The fix must not hide real losses: an acknowledged Put may not disappear.
    #[test]
    fn lost_write_after_a_successful_retry_is_still_caught() {
        let e = check_steps(&[
            (1, true, None),
            (1, true, err(ClientError::NotLeader)),
            (1, true, None),
            (1, true, Some(ok(b"a"))),
            (2, false, None),
            (2, false, err(ClientError::NotFound)),
        ])
        .unwrap_err();
        assert_eq!(e.check, CheckName::Linearizability);
    }

    /// Every attempt definitely failed, so the value must never be seen.
    #[test]
    fn value_from_a_put_that_only_failed_is_caught() {
        for refusal in [ClientError::NotLeader, ClientError::Busy] {
            let e = check_steps(&[
                (1, true, None),
                (1, true, err(refusal)),
                (2, false, None),
                (2, false, Some(ok(b"a"))),
            ])
            .unwrap_err();
            assert_eq!(e.check, CheckName::Linearizability);
        }
    }

    /// A write may be left out of the search only if nobody read its value.
    #[test]
    fn an_unanswered_put_counts_once_a_read_returns_its_value() {
        check_steps(&[
            (1, true, None),
            (2, false, None),
            (2, false, Some(ok(b"a"))),
        ])
        .unwrap();
        let e = check_steps(&[
            (1, true, None),
            (2, false, None),
            (2, false, Some(ok(b"a"))),
            (3, false, None),
            (3, false, err(ClientError::NotFound)),
        ])
        .unwrap_err();
        assert_eq!(e.check, CheckName::Linearizability);
    }

    #[test]
    fn one_bad_key_among_good_ones_is_caught() {
        let mut h = History::new();
        for (r, key) in [b"a", b"b", b"c"].iter().enumerate() {
            let (r, t) = (r as u64, 10 * r as u64);
            let mut put = put_req(2 * r, b"v");
            put.cmd = Cmd::Put {
                session: SessionId(1),
                key: key.to_vec(),
                value: b"v".to_vec(),
            };
            h.invoke(Timestamp(t), 0, &put);
            h.complete(Timestamp(t + 1), 0, put.client, put.request, ok(b"v"))
                .unwrap();
            let mut get = get_req(1, 2 * r + 1);
            get.cmd = Cmd::Get { key: key.to_vec() };
            h.invoke(Timestamp(t + 2), 0, &get);
            let seen = if *key == b"b" {
                ClientResp::Err(ClientError::NotFound)
            } else {
                ok(b"v")
            };
            h.complete(Timestamp(t + 3), 0, get.client, get.request, seen)
                .unwrap();
        }
        let e = h.linearizable().unwrap_err();
        assert!(e.detail.contains("\"b\""), "{}", e.detail);
    }

    #[test]
    fn the_first_impossible_answer_is_the_stale_read_and_not_a_later_one() {
        let mut h = History::new();
        let mut at = 0;
        // Puts of a and b, then reads of b, a (stale) and b again.
        for (i, value) in [b"a", b"b", b"b", b"a", b"b"].iter().enumerate() {
            let i = i as u64;
            let req = if i < 2 {
                put_req(i, *value)
            } else {
                get_req(2, i)
            };
            h.invoke(Timestamp(at), at, &req);
            h.complete(
                Timestamp(at + 1),
                at + 1,
                req.client,
                req.request,
                ok(*value),
            )
            .unwrap();
            at += 2;
            let stale_seen = i >= 3;
            assert_eq!(h.first_impossible_answer(), stale_seen.then_some(3));
        }
    }

    #[test]
    fn unmatched_reply_is_a_recorder_error() {
        let mut h = History::new();
        let err = h
            .complete(Timestamp(1), 0, ClientId(1), RequestId(9), ok(b"v"))
            .unwrap_err();
        assert_eq!(err.check, CheckName::UnmatchedReply);
    }

    #[test]
    fn extra_reply_for_the_same_request_is_ignored() {
        let mut h = History::new();
        h.invoke(Timestamp(1), 0, &put_req(1, b"v"));
        h.complete(Timestamp(2), 0, ClientId(1), RequestId(1), ok(b"v"))
            .unwrap();
        h.complete(Timestamp(3), 0, ClientId(1), RequestId(1), ok(b"v"))
            .unwrap();
        assert_eq!(
            h.ops[&(ClientId(1), RequestId(1))].complete,
            Some((Timestamp(2), 0))
        );
    }

    #[test]
    fn same_timestamp_seq_orders_happens_before() {
        let mut h = History::new();
        h.invoke(Timestamp(10), 0, &put_req(1, b"v"));
        h.complete(Timestamp(10), 1, ClientId(1), RequestId(1), ok(b"v"))
            .unwrap();
        h.invoke(Timestamp(10), 2, &get_req(1, 2));
        h.complete(
            Timestamp(10),
            3,
            ClientId(1),
            RequestId(2),
            ClientResp::Err(ClientError::NotFound),
        )
        .unwrap();
        assert!(h.linearizable().is_err());
    }

    #[test]
    fn over_capacity_is_not_named_linearizability() {
        let mut h = History::new();
        for i in 0..=MAX_OPS as u64 {
            h.invoke(Timestamp(i), i, &put_req(i, b"v"));
        }
        let err = h.linearizable().unwrap_err();
        assert_eq!(err.check, CheckName::CheckerCapacity);
    }
}
