//! ADR-0005 sections 4 to 7 on whole clusters: a crash at every step, damaged bases, and a long run
//! in steady memory. Every run is judged by the checker as well.

use chronos_protocol::{
    ClientError, ClientId, ClientReq, ClientResp, Cmd, Limits, NodeId, RequestId, Role, SessionId,
    Timestamp,
};
use chronos_sim::{
    run_seed, swarm_plan, BaseFault, Cluster, HintFault, SimConfig, WorldEvent, HINT_FAULTS,
};

fn cfg() -> SimConfig {
    SimConfig {
        io_delay_max_ns: 2_000_000,
        net_delay_max_ns: 2_000_000,
        limits: Limits {
            build_bytes: 200,
            block_bytes: 40,
            install_bytes: 100,
            ..Limits::default()
        },
        ..SimConfig::default()
    }
}

fn request(request: u64, cmd: Cmd) -> ClientReq {
    ClientReq {
        client: ClientId(1),
        request: RequestId(request),
        cmd,
    }
}

fn put(n: u64, keys: u64, value: Vec<u8>) -> ClientReq {
    let key = format!("key{:04}", n % keys).into_bytes();
    let session = SessionId(0);
    request(
        n,
        Cmd::Put {
            session,
            key,
            value,
        },
    )
}

fn leader_of(cluster: &Cluster) -> Option<NodeId> {
    let leads = |id: &NodeId| {
        let node = cluster.node(*id).filter(|_| cluster.alive(*id));
        node.is_some_and(|n| n.role() == Role::Leader)
    };
    (0..cluster.node_count()).map(NodeId).find(leads)
}

fn assert_ok(cluster: &Cluster, what: &str) {
    let fail = cluster.check_fail();
    assert!(fail.is_none(), "{what}: {}", fail.unwrap());
}

fn step_until(cluster: &mut Cluster, what: &str, done: impl Fn(&Cluster) -> bool) {
    for _ in 0..2_000_000 {
        if done(cluster) {
            return;
        }
        let stepped = cluster.step_once();
        assert_ok(cluster, what);
        assert!(stepped, "{what}: ran out of time");
    }
    panic!("{what}: never");
}

/// Up, with a leader and a session.
fn started(seed: u64, cfg: SimConfig) -> Cluster {
    let mut cluster = Cluster::new(seed, cfg);
    for i in 0..cluster.node_count() {
        cluster.inject_recover(NodeId(i));
    }
    step_until(&mut cluster, "a leader", |c| leader_of(c).is_some());
    let leader = leader_of(&cluster).unwrap();
    cluster.inject_client(leader, request(0, Cmd::OpenSession));
    step_until(&mut cluster, "a session", |c| !c.replies().is_empty());
    cluster
}

fn write(cluster: &mut Cluster, puts: std::ops::RangeInclusive<u64>) {
    for n in puts {
        let leader = leader_of(cluster).unwrap();
        let replies = cluster.replies().len();
        cluster.inject_client(leader, put(n, 5, n.to_string().into_bytes()));
        step_until(cluster, "a write", |c| c.replies().len() > replies);
    }
}

fn has_base(cluster: &Cluster, node: u8) -> bool {
    let node = cluster.node(NodeId(node));
    node.is_some_and(|n| n.base_ref().is_some())
}

/// Crashes one node after every single event of a stretch that builds, checks, names and switches
/// bases, and lets it come back. The quiet period then reads every key.
#[test]
fn a_crash_after_any_event_of_a_build_recovers() {
    let cfg = SimConfig {
        max_ns: 5_000_000_000,
        io_delay_min_ns: 3_000_000,
        io_delay_max_ns: 9_000_000,
        quiet_ns: 3_000_000_000,
        ..cfg()
    };
    let mut from_old_wal = 0;
    let mut from_new_wal = 0;
    for run in 0..9 {
        let victim = run % 3;
        for events in 0..250 {
            let mut cluster = started(u64::from(run), cfg.clone());
            let base = cluster.node(NodeId(victim)).unwrap().base_ref();
            assert_eq!(base, None);
            write(&mut cluster, 1..=5);
            let leader = leader_of(&cluster).unwrap();
            for n in 6..=12 {
                cluster.inject_client(leader, put(n, 5, n.to_string().into_bytes()));
            }
            for _ in 0..events {
                cluster.step_once();
            }
            let using = cluster.node(NodeId(victim)).unwrap().base_ref();
            cluster.inject_crash(NodeId(victim));
            let up = Timestamp(cluster.now().0 + 50_000_000);
            let node = NodeId(victim);
            cluster.inject_at(up, WorldEvent::Recover { node });
            step_until(&mut cluster, "the crash", |c| !c.alive(node));
            step_until(&mut cluster, "the restart", |c| c.alive(node));
            // The old WAL came back, or the new one did although the node did not know yet.
            match (using, cluster.node(node).unwrap().base_ref()) {
                (None, Some(_)) => from_new_wal += 1,
                (None, None) => from_old_wal += 1,
                (Some(_), found) => assert!(found.is_some()),
            }
            cluster.drain_horizon();
            assert_ok(&cluster, &format!("run {run} after {events} events"));
        }
    }
    assert!(from_old_wal > 100, "{from_old_wal}");
    assert!(from_new_wal > 10, "{from_new_wal}");
}

/// Breaks the bases of `nodes` while they are down.
fn damage(cluster: &mut Cluster, nodes: &[u8], fault: BaseFault) {
    let now = cluster.now().0;
    for node in nodes.iter().copied().map(NodeId) {
        let crash = WorldEvent::Crash {
            node,
            torn_extra: None,
        };
        let steps = [
            crash,
            WorldEvent::BaseFault { node, fault },
            WorldEvent::Recover { node },
        ];
        for (k, event) in steps.into_iter().enumerate() {
            cluster.inject_at(Timestamp(now + 1 + k as u64), event);
        }
    }
    for _ in 0..3 * nodes.len() {
        cluster.step_once();
    }
}

fn needs_base(cluster: &Cluster, node: u8) -> bool {
    cluster.node(NodeId(node)).unwrap().counters().disk_misses > 0
}

/// Any two of three damaged: the third leads, because it has everything, and heals both.
#[test]
fn one_good_base_is_enough_to_heal_two() {
    for fault in [BaseFault::DamageHead, BaseFault::Missing] {
        for good in 0..3u8 {
            let mut cluster = started(u64::from(good), cfg());
            write(&mut cluster, 1..=12);
            let everywhere = |c: &Cluster| (0..3).all(|i| has_base(c, i));
            step_until(&mut cluster, "bases", everywhere);
            let same = |c: &Cluster| {
                let last = |i| c.node(NodeId(i)).unwrap().last_log_index();
                last(0) == last(1) && last(1) == last(2)
            };
            step_until(&mut cluster, "equal logs", same);
            let bad: Vec<u8> = (0..3).filter(|i| *i != good).collect();
            damage(&mut cluster, &bad, fault);
            let noticed = |c: &Cluster| bad.iter().all(|i| needs_base(c, *i));
            step_until(&mut cluster, "the damage", noticed);
            let healed = |c: &Cluster| {
                let received = |i: &u8| c.node(NodeId(*i)).unwrap().counters().bases_received;
                bad.iter().all(|i| received(i) > 0) && leader_of(c) == Some(NodeId(good))
            };
            step_until(&mut cluster, "healing", healed);
            write(&mut cluster, 13..=14);
        }
    }
}

/// With no good base left there is no leader and no answer, and that is all that happens.
#[test]
fn no_good_base_means_no_answers() {
    let mut cluster = started(3, cfg());
    write(&mut cluster, 1..=12);
    let everywhere = |c: &Cluster| (0..3).all(|i| has_base(c, i));
    step_until(&mut cluster, "bases", everywhere);
    damage(&mut cluster, &[0, 1, 2], BaseFault::DamageHead);
    let noticed = |c: &Cluster| (0..3).all(|i| needs_base(c, i));
    step_until(&mut cluster, "the damage", noticed);
    let replies = cluster.replies().len();
    for n in 0..300 {
        let at = Timestamp(cluster.now().0 + n * 10_000_000);
        let node = NodeId((n % 3) as u8);
        let key = b"key0001".to_vec();
        let req = request(100 + n % 9, Cmd::Get { key });
        cluster.inject_at(at, WorldEvent::ClientInject { node, req });
    }
    while cluster.step_once() {
        assert_eq!(leader_of(&cluster), None);
    }
    assert_ok(&cluster, "unavailable");
    let refused = ClientResp::Err(ClientError::NotLeader);
    assert!(cluster.replies()[replies..].iter().all(|r| r.1 == refused));
}

/// The swarm damages a minority, because it also checks progress. Here most nodes lose their base,
/// some more than once, and only safety counts.
#[test]
fn a_damaged_majority_never_gives_a_wrong_answer() {
    let mut damaged = 0;
    for seed in 0..1_500 {
        let mut plan = swarm_plan(seed);
        if plan.cfg.limits.build_bytes > 1_000 {
            continue;
        }
        plan.cfg.quiet_ns = 0;
        let mut cluster = Cluster::new(seed, plan.cfg.clone());
        for i in 0..plan.cfg.n {
            let node = NodeId(i);
            cluster.inject_recover(node);
            for k in 0..3 {
                let at = plan.cfg.max_ns / 10 * (3 + 2 * k + (seed + u64::from(i)) % 3);
                let fault = BaseFault::DAMAGE[((seed + k) % 3) as usize];
                cluster.inject_at(Timestamp(at), WorldEvent::BaseFault { node, fault });
            }
        }
        for (at, event) in plan.extras {
            cluster.inject_at(at, event);
        }
        cluster.drain_horizon();
        assert_ok(&cluster, &format!("seed {seed}"));
        damaged += u32::from(cluster.base_counters().disk_misses >= 2);
    }
    assert!(damaged > 200, "only {damaged} runs lost two bases");
}

/// A swarm in which no log is ever cut proves nothing about cutting logs.
#[test]
fn the_swarm_builds_receives_spoils_and_damages_bases() {
    let (mut built, mut received, mut failed, mut missed) = (0, 0, 0, 0);
    for seed in 0..400 {
        let report = run_seed(seed);
        assert_eq!(report.check, None, "seed {seed}");
        let bases = report.counters.bases;
        built += bases.bases_built;
        received += bases.bases_received;
        failed += bases.base_failures;
        missed += bases.disk_misses;
    }
    let seen = format!("built {built} received {received} failed {failed} missed {missed}");
    assert!(
        built > 500 && received > 30 && failed > 100 && missed > 10,
        "{seen}"
    );
}

/// 100,000 writes. No node ever holds more than a few thresholds of log, WAL or tail.
#[test]
fn a_long_run_holds_steady_memory() {
    const WRITES: u64 = 100_000;
    const BATCH: u64 = 100;
    const BUILD_BYTES: usize = 15_000;
    let cfg = SimConfig {
        max_ns: u64::MAX,
        net_delay_max_ns: 200_000,
        io_delay_max_ns: 200_000,
        limits: Limits {
            build_bytes: BUILD_BYTES,
            block_bytes: 4096,
            ..Limits::default()
        },
        ..SimConfig::default()
    };
    let mut cluster = started(1, cfg);
    let (mut max_log, mut max_wal) = (0, 0);
    for first in (1..WRITES).step_by(BATCH as usize) {
        let leader = leader_of(&cluster).unwrap();
        let replies = cluster.replies().len();
        for n in first..first + BATCH {
            cluster.inject_client(leader, put(n, 1_000, vec![(n % 251) as u8; 40]));
        }
        let want = replies + BATCH as usize;
        step_until(&mut cluster, "a batch", |c| c.replies().len() >= want);
        let done = |r: &(ClientId, ClientResp)| matches!(r.1, ClientResp::Ok { .. });
        assert!(cluster.replies()[replies..].iter().all(done));
        for i in (0..3).map(NodeId) {
            let node = cluster.node(i).unwrap();
            max_log = max_log.max((node.log().last_index().0 - node.log().start().0) as usize);
            max_wal = max_wal.max(cluster.disk_bytes(i).unwrap().len());
            assert!(cluster.base_files(i) <= 2);
        }
    }
    let counters = cluster.base_counters();
    println!("most log entries {max_log}, largest WAL {max_wal} bytes, {counters:?}");
    assert!(cluster.node(NodeId(0)).unwrap().last_log_index().0 > WRITES);
    // One entry is 80 bytes and its WAL record 89.
    assert!(max_log < 3 * BUILD_BYTES / 80, "{max_log}");
    assert!(max_wal < 4 * BUILD_BYTES, "{max_wal}");
    assert!(counters.bases_built > 300, "{counters:?}");
}

/// Every hint of the cluster lies in every way there is. Each read is still answered, by the same
/// leader, and no later than the heartbeat after the hint fell silent.
#[test]
fn lying_hints_everywhere_cost_time_but_no_answer() {
    let cfg = SimConfig {
        max_ns: u64::MAX,
        hint_liars: 0b111,
        hint_faults: (1 << HINT_FAULTS) - 1,
        ..cfg()
    };
    let heartbeat = cfg.heartbeat_ns;
    let mut lies = [0; HINT_FAULTS];
    let mut reads = 0;
    for seed in 0..40 {
        let mut cluster = started(seed, cfg.clone());
        write(&mut cluster, 1..=30);
        let leader = leader_of(&cluster).unwrap();
        for n in 0..20 {
            let from = cluster.now().0;
            let replies = cluster.replies().len();
            let key = format!("key{:04}", n % 5).into_bytes();
            cluster.inject_client(leader, request(100 + n % 9, Cmd::Get { key }));
            step_until(&mut cluster, "a read", |c| c.replies().len() > replies);
            let resp = &cluster.replies()[replies].1;
            assert!(matches!(resp, ClientResp::Ok { .. }), "{resp:?}");
            // A round, a disk read and an answer from the hint on top.
            let took = cluster.now().0 - from;
            assert!(took < heartbeat + 20_000_000, "{took} ns");
            assert_eq!(leader_of(&cluster), Some(leader));
        }
        let counters = cluster.base_counters();
        assert_eq!((counters.disk_misses, counters.base_failures), (0, 0));
        reads += counters.disk_reads + counters.hint_reads;
        for (sum, n) in lies.iter_mut().zip(cluster.hint_lies()) {
            *sum += n;
        }
    }
    println!("{reads} reads from blocks, lies {lies:?}");
    assert!(lies.iter().all(|n| *n > 3), "{lies:?}");
}

/// A swarm with honest or idle hints proves nothing about checking them.
#[test]
fn the_swarm_asks_hints_that_lie_and_refuses_them() {
    let mut lies = [0; HINT_FAULTS];
    let (mut all_lie, mut refused, mut absent, mut from_hint) = (0, 0, 0, 0);
    for seed in 0..1_500 {
        let report = run_seed(seed);
        assert_eq!(report.check, None, "seed {seed}");
        let counters = report.counters;
        all_lie += u32::from(counters.hints_all_lie);
        refused += counters.bases.hint_refused;
        absent += counters.bases.hint_absent;
        from_hint += counters.bases.hint_reads;
        for (sum, n) in lies.iter_mut().zip(counters.hint_lies) {
            *sum += n;
        }
    }
    let names = HintFault::ALL.map(HintFault::name);
    println!("{names:?} {lies:?}, refused {refused}, absent {absent}, used {from_hint}");
    assert!(lies.iter().all(|n| *n > 3), "{lies:?}");
    assert!(all_lie > 300 && refused > 150 && absent > 200 && from_hint > 100);
}
