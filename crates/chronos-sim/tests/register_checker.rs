//! The end-to-end test of `chronos-node` checks millions of operations, which the search in
//! `history.rs` cannot. This compares its checker with that search on small random histories. The
//! two crates must not depend on each other, so the file is included.

#[path = "../../chronos-node/tests/support/register.rs"]
mod register;

use chronos_protocol::{
    ClientError, ClientId, ClientReq, ClientResp, Cmd, RequestId, SessionId, Timestamp,
};
use chronos_sim::history::History;
use chronos_sim::rng::Rng;
use register::{check, Op, What, NEVER};

fn bytes(value: u64) -> Vec<u8> {
    vec![value as u8]
}

fn reference(ops: &[Op]) -> bool {
    let mut history = History::new();
    let client = ClientId(1);
    for (i, op) in ops.iter().enumerate() {
        let request = RequestId(i as u64 + 1);
        let key = b"k".to_vec();
        let (cmd, resp) = match op.what {
            What::Write(v) => (
                Cmd::Put {
                    session: SessionId(1),
                    key,
                    value: bytes(v),
                },
                ClientResp::Ok { value: bytes(v) },
            ),
            What::Read(Some(v)) => (Cmd::Get { key }, ClientResp::Ok { value: bytes(v) }),
            What::Read(None) => (Cmd::Get { key }, ClientResp::Err(ClientError::NotFound)),
        };
        let req = ClientReq {
            client,
            request,
            cmd,
        };
        history.invoke(Timestamp(op.start), 0, &req);
        if op.end != NEVER {
            let end = Timestamp(op.end);
            history.complete(end, 0, client, request, resp).unwrap();
        }
    }
    history.linearizable().is_ok()
}

#[test]
fn the_fast_checker_agrees_with_the_search() {
    let mut rng = Rng::new(1);
    let mut below = |n: u64| rng.u64() % n;
    let mut verdicts = [0u32; 2];
    for round in 0..200_000 {
        let writes = 1 + below(4);
        let mut ops = Vec::new();
        for value in 1..=writes {
            let start = 1 + below(20);
            let end = match below(4) {
                0 => NEVER,
                _ => start + below(8),
            };
            let what = What::Write(value);
            ops.push(Op { what, start, end });
        }
        for _ in 0..below(6) {
            // Once in a while a value that nobody writes.
            let unknown = u64::from(below(20) == 0);
            let value = below(writes + 1 + unknown);
            let start = 1 + below(25);
            ops.push(Op {
                what: What::Read((value > 0).then_some(value)),
                start,
                end: start + below(8),
            });
        }
        let verdict = check(&ops);
        assert_eq!(
            verdict.is_ok(),
            reference(&ops),
            "{round}: {ops:?} {verdict:?}"
        );
        verdicts[usize::from(verdict.is_ok())] += 1;
    }
    assert!(verdicts.iter().all(|n| *n > 20_000), "{verdicts:?}");
}
