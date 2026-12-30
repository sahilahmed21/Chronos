//! A cluster of real processes with real files and sockets, clients that check every answer, and
//! faults: `kill -9`, cut and stalled links, lost and spoiled base files, and files that cannot
//! grow, as on a full disk (ADR-0005, phase 6).
//!
//! `CHRONOS_E2E_SECS` sets how long the faults go on (default 50), `CHRONOS_E2E_SEED` their order.
//! What this cannot show: `kill -9` loses nothing that was written, synced or not. Only the
//! simulator loses unsynced bytes.
#![cfg(target_os = "linux")]

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/register.rs"]
mod register;
#[path = "support/workload.rs"]
mod workload;

use std::collections::BTreeMap;
use std::io::Write;
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chronos_node::client::{Client, Error};
use chronos_sim::rewind::{self, bundle, Outcome, Recording};

use cluster::{number, Cluster, Options, CUT, NODES, OPEN, STALL};
use workload::{Random, Report, Workload};

fn options(mutant: Option<String>) -> Options {
    Options {
        build_bytes: 150_000,
        // A fraction of the data, so that reads need the hint, the disk and the check of both.
        cache_bytes: 100_000,
        election_ms: 300,
        mutant,
        small_disk: None,
        record: true,
    }
}

/// Less than a base takes and more than the WAL does right after a build, so that a node first
/// fails to build and then fails to write its log.
const FULL_DISK: u64 = 256 << 10;

#[derive(Clone, Copy, Debug)]
enum Fault {
    KillLeader,
    KillFollower,
    KillAll,
    CutLeaderOff,
    StallLeader,
    CutOneWay,
    WipeBase,
    SpoilBase,
    FullDisk,
}

const FAULTS: [Fault; 9] = [
    Fault::KillLeader,
    Fault::KillFollower,
    Fault::KillAll,
    Fault::CutLeaderOff,
    Fault::StallLeader,
    Fault::CutOneWay,
    Fault::WipeBase,
    Fault::SpoilBase,
    Fault::FullDisk,
];

fn setting(name: &str) -> Option<u64> {
    let text = std::env::var(name).ok()?;
    Some(text.parse().unwrap_or_else(|_| panic!("{name}={text}")))
}

fn count(cluster: &Cluster, event: &str) -> usize {
    cluster.events().get(event).copied().unwrap_or(0)
}

fn pause(random: &mut Random, from_ms: u64, to_ms: u64) {
    let ms = from_ms + random.below(to_ms - from_ms);
    thread::sleep(Duration::from_millis(ms));
}

fn cause(fault: Fault, cluster: &mut Cluster, random: &mut Random) {
    let leader = cluster.wait_for_leader();
    let follower = (leader + 1 + random.below(2) as usize) % NODES;
    let either = [leader, follower][random.below(2) as usize];
    match fault {
        Fault::KillLeader | Fault::KillFollower => {
            let leads = matches!(fault, Fault::KillLeader);
            let node = if leads { leader } else { follower };
            cluster.kill(node);
            pause(random, 1, 2_000);
            cluster.run(node, None);
        }
        Fault::KillAll => {
            (0..NODES).for_each(|node| cluster.kill(node));
            (0..NODES).for_each(|node| cluster.run(node, None));
        }
        Fault::CutLeaderOff | Fault::StallLeader => {
            let cut = matches!(fault, Fault::CutLeaderOff);
            cluster.set_links_of(leader, if cut { CUT } else { STALL });
            pause(random, 1_000, 3_000);
            cluster.set_links_of(leader, OPEN);
        }
        Fault::CutOneWay => {
            let (from, to) = [(leader, follower), (follower, leader)][random.below(2) as usize];
            cluster.set_link(from, to, CUT);
            pause(random, 500, 2_000);
            cluster.set_link(from, to, OPEN);
        }
        Fault::WipeBase => {
            let until = Instant::now() + Duration::from_secs(20);
            cluster.kill(either);
            while !cluster.wipe_base(either) {
                assert!(Instant::now() < until, "node {either} never had a base");
                cluster.run(either, None);
                pause(random, 500, 1_000);
                cluster.kill(either);
            }
            cluster.run(either, None);
        }
        Fault::SpoilBase => {
            let before = count(cluster, "base_damaged");
            let until = Instant::now() + Duration::from_secs(20);
            // A build may replace the spoiled file before anybody reads it.
            while count(cluster, "base_damaged") == before {
                assert!(Instant::now() < until, "nobody noticed a spoiled base");
                cluster.spoil_base(either);
                pause(random, 100, 200);
            }
        }
        Fault::FullDisk => {
            // Filled while the node runs and is up to date, so that its log grows until it halts.
            cluster.limit_files(either, FULL_DISK);
            let status = cluster.wait_for_exit(either, Duration::from_secs(30));
            let halted = status.is_some_and(|s| s.code() == Some(1));
            assert!(halted, "{status:?}: {}", cluster.describe());
            // Started on the full disk it may fail at once. Or it fell behind and needs a base, for
            // which there is no room. That fails again and again and hurts nobody.
            cluster.run(either, Some(FULL_DISK));
            let status = cluster.wait_for_exit(either, Duration::from_secs(2));
            assert!(status.is_none_or(|s| s.code() == Some(1)), "{status:?}");
            cluster.kill(either);
            cluster.run(either, None);
        }
    }
}

/// Every key, twice over: from the nodes as they are, and after all of them were killed.
fn read_everything(cluster: &mut Cluster, workload: &Workload) {
    workload.read_every_key();
    (0..NODES).for_each(|node| cluster.kill(node));
    (0..NODES).for_each(|node| cluster.run(node, None));
    workload.read_every_key();
    let leader = cluster.wait_for_leader();
    cluster.kill(leader);
    workload.read_every_key();
    cluster.run(leader, None);
    cluster.wait_until_whole();
}

/// Kills all nodes and runs what they recorded again.
fn run_again(cluster: &mut Cluster, fix: bool) -> Outcome {
    (0..NODES).for_each(|node| cluster.kill(node));
    let processes = cluster.recording();
    let bytes: usize = processes.iter().map(Vec::len).sum();
    if let Ok(file) = std::env::var("CHRONOS_E2E_KEEP") {
        std::fs::write(file, bundle(&processes)).unwrap();
    }
    let started = Instant::now();
    let processes: Vec<&[u8]> = processes.iter().map(Vec::as_slice).collect();
    let recording = Recording::read(&processes).unwrap();
    assert_eq!(recording.gap, None);
    let options = rewind::Options {
        fix,
        ..rewind::Options::default()
    };
    let outcome = rewind::rewind(&recording, &options).unwrap();
    println!(
        "recorded {} processes, {:.1} s, {:.2} MB. {} of {} steps are the same again, {} wrong \
         answers, in {:?}",
        recording.processes(),
        recording.end() as f64 / 1e6,
        bytes as f64 / 1e6,
        outcome.same,
        recording.len(),
        outcome.wrong.len(),
        started.elapsed(),
    );
    if let Some(told) = &outcome.changed {
        println!("the first that differs: {told}");
    } else {
        assert_eq!(outcome.same, recording.len());
    }
    outcome
}

/// Runs clients through faults of these kinds and returns what they saw, and how often each event
/// was logged. What the nodes recorded must give the same steps again.
fn run(
    mut cluster: Cluster,
    kinds: &[Fault],
    length: Duration,
    seed: u64,
) -> (Report, BTreeMap<String, usize>, Cluster) {
    println!("seed {seed}, {length:?} of faults");
    let mut random = Random::new(seed);
    cluster.wait_until_whole();
    let workload = Workload::start(cluster.clients(), seed);
    let started = Instant::now();
    let mut caused = vec![0; kinds.len()];
    // Every kind once, however long that takes.
    while started.elapsed() < length || caused.contains(&0) {
        let rarest = *caused.iter().min().unwrap();
        let rarest: Vec<usize> = (0..kinds.len()).filter(|k| caused[*k] == rarest).collect();
        let kind = rarest[random.below(rarest.len() as u64) as usize];
        cause(kinds[kind], &mut cluster, &mut random);
        caused[kind] += 1;
        cluster.wait_until_whole();
        let memory = (0..NODES).filter_map(|node| cluster.memory(node));
        println!(
            "{:6.1}s {:?}: {} operations, memory {:?} KiB",
            started.elapsed().as_secs_f64(),
            kinds[kind],
            workload.done.load(Ordering::Relaxed),
            memory.collect::<Vec<_>>(),
        );
        pause(&mut random, 200, 1_500);
    }
    workload.stop();
    cluster.wait_until_whole();
    read_everything(&mut cluster, &workload);
    let (report, events) = (workload.finish(), cluster.events());
    let caused: Vec<_> = kinds.iter().zip(caused).collect();
    println!("faults: {caused:?}\nevents: {events:?}\nanswers: {report:?}");
    (report, events, cluster)
}

#[test]
fn no_client_sees_a_wrong_answer_through_faults() {
    let length = Duration::from_secs(setting("CHRONOS_E2E_SECS").unwrap_or(50));
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let seed = setting("CHRONOS_E2E_SEED").unwrap_or(now.as_nanos() as u64);
    let mutant = std::env::var("CHRONOS_E2E_MUTANT").ok();
    let cluster = Cluster::start(0, options(mutant));
    let (report, events, mut cluster) = run(cluster, &FAULTS, length, seed);
    report.check().unwrap();
    let again = run_again(&mut cluster, false);
    assert_eq!(again.changed, None);
    assert_eq!(again.wrong, []);
    for event in [
        "base_built",
        "base_installed",
        "base_failed",
        "base_damaged",
        "halt",
    ] {
        assert!(events.contains_key(event), "{event} never happened");
    }
    // Would it have been noticed? The same history with one answer that is out of date.
    let error = report.with_a_stale_read().check().unwrap_err();
    println!("with one stale read planted: {error}");
}

/// A leader that answers reads from memory without asking whether it still leads must be noticed.
/// The same faults without that bug must not.
#[cfg(feature = "mutants")]
#[test]
fn a_planted_bug_in_the_nodes_is_noticed() {
    let kinds = [Fault::StallLeader, Fault::CutLeaderOff];
    let check = |number, mutant: Option<&str>| {
        let cluster = Cluster::start(number, options(mutant.map(str::to_owned)));
        let (report, _, cluster) = run(cluster, &kinds, Duration::from_secs(10), 1);
        (report.check(), cluster)
    };
    check(1, None).0.unwrap();
    let (report, mut cluster) = check(6, Some("get-from-memory"));
    println!("noticed: {}", report.unwrap_err());

    // The recording shows the same wrong answers, and none once the bug is gone.
    let again = run_again(&mut cluster, false);
    assert_eq!(again.changed, None);
    assert!(!again.wrong.is_empty());
    let fixed = run_again(&mut cluster, true);
    let changed = fixed.changed.unwrap();
    assert!(changed.got.starts_with("is asked for "), "{changed}");
    assert_eq!(fixed.wrong, []);
}

/// Makes the recording that the page `web/rewind.html` opens with: a shop sells seats, and a leader
/// that was cut off goes on telling how many are left. Needed again whenever the nodes act
/// differently or the format changes:
///
/// ```text
/// CHRONOS_E2E_KEEP=$PWD/web/demo.chronos cargo test --release -p chronos-node --features mutants \
///     --test cluster -- --ignored record_the_demo
/// ```
#[cfg(feature = "mutants")]
#[test]
#[ignore = "makes a file, and is not a test"]
fn record_the_demo() {
    let mut cluster = Cluster::start(7, options(Some("get-from-memory".into())));
    cluster.wait_until_whole();
    let leader = cluster.wait_for_leader();
    let (all, end) = (cluster.clients(), Instant::now() + Duration::from_secs(5));
    let seller = all.clone();
    let sell = thread::spawn(move || {
        let mut client = Client::new(seller, Duration::from_secs(3));
        for seats in (0..60).rev() {
            if Instant::now() < end {
                client.put(b"seats", seats.to_string().as_bytes()).unwrap();
                thread::sleep(Duration::from_millis(60));
            }
        }
    });
    let ask = |nodes: Vec<_>| {
        thread::spawn(move || {
            let mut client = Client::new(nodes, Duration::from_millis(200));
            while Instant::now() < end {
                let _ = client.get(b"seats");
                thread::sleep(Duration::from_millis(35));
            }
        })
    };
    let asking = [ask(all.clone()), ask(vec![all[leader]])];
    thread::sleep(Duration::from_millis(1_500));
    cluster.set_links_of(leader, CUT);
    thread::sleep(Duration::from_millis(2_000));
    cluster.set_links_of(leader, OPEN);
    sell.join().unwrap();
    asking.into_iter().for_each(|a| a.join().unwrap());
    let again = run_again(&mut cluster, false);
    assert_eq!(again.changed, None);
    assert!(!again.wrong.is_empty());
}

/// What anybody who reaches the ports can do to a node: nothing.
#[test]
fn strangers_garbage_and_a_second_process_change_nothing() {
    let mut cluster = Cluster::start(2, options(None));
    cluster.wait_until_whole();
    let term = cluster.stats(0).unwrap()["term"].clone();
    let mut client = Client::new(cluster.clients(), Duration::from_secs(10));
    let large = vec![7; (1 << 20) - 100];
    client.put(b"large", &large).unwrap();

    let mut random = Random::new(1);
    for round in 0..300 {
        let node = random.below(NODES as u64) as usize;
        let port = [7100, 7400][round % 2];
        let mut stream = TcpStream::connect(cluster.addr(node, port)).unwrap();
        let mut bytes: Vec<u8> = (0..random.below(2_000))
            .map(|_| random.below(256) as u8)
            .collect();
        if round % 3 == 0 {
            // A frame that is far too long, and one that never ends.
            let len = [u32::MAX, 1 << 20][round % 2];
            bytes.splice(..0, len.to_le_bytes());
        }
        // The node may close the connection before it has read everything.
        let _ = stream.write_all(&bytes);
    }
    let too_large = vec![7; 1 << 20];
    assert_eq!(client.put(b"large", &too_large), Err(Error::Invalid));

    let second = Command::new(env!("CARGO_BIN_EXE_chronos-node"))
        .args(["serve", "--id", "0", "--data"])
        .arg(cluster.data(0))
        .output()
        .unwrap();
    assert_eq!(second.status.code(), Some(1), "{second:?}");
    let why = String::from_utf8_lossy(&second.stderr);
    assert!(why.contains("another process"), "{why}");

    assert_eq!(client.get(b"large").unwrap(), Some(large));
    cluster.wait_until_whole();
    assert_eq!(cluster.stats(0).unwrap()["term"], term);

    // Its own data, started as another node or without the others, which would let it lead alone.
    cluster.kill(0);
    let peers = ["1=127.0.0.1:1", "2=127.0.0.1:1"].map(|peer| ["--peer", peer]);
    for (id, peers) in [("1", [&peers[1][..], &[]].concat()), ("0", vec![])] {
        let mut wrong = Command::new(env!("CARGO_BIN_EXE_chronos-node"))
            .args([
                "serve",
                "--listen",
                "127.0.0.1:0",
                "--clients",
                "127.0.0.1:0",
            ])
            .args(["--id", id, "--data"])
            .arg(cluster.data(0))
            .args(peers)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        thread::sleep(Duration::from_millis(500));
        let _ = wrong.kill();
        let wrong = wrong.wait_with_output().unwrap();
        let why = String::from_utf8_lossy(&wrong.stderr);
        assert_eq!(wrong.status.code(), Some(1), "{why}");
        assert!(why.contains("belongs to node 0 of [0, 1, 2]"), "{why}");
    }
    cluster.run(0, None);
    cluster.wait_until_whole();
}

/// Like `Fault::FullDisk`, but the disk really has no room left: `ENOSPC` from a small `tmpfs`.
///
/// `CHRONOS_E2E_IMAGE` can be any image, even an empty one, because `/usr` of this machine is
/// mounted into it:
///
/// ```text
/// mkdir -p root/usr && ln -s usr/bin usr/lib usr/lib64 root/
/// tar -C root -c . | docker import - chronos-empty
/// ```
#[test]
#[ignore = "needs docker"]
fn no_client_sees_a_wrong_answer_while_a_disk_fills_up() {
    let mut options = options(None);
    options.small_disk = Some((2, 2_000_000));
    options.record = false;
    let mut cluster = Cluster::start(5, options);
    cluster.wait_until_whole();
    let workload = Workload::start(cluster.clients(), 1);
    let length = setting("CHRONOS_E2E_SECS").unwrap_or(50);
    thread::sleep(Duration::from_secs(length));
    workload.stop();
    cluster.wait_until_whole();
    workload.read_every_key();
    let (report, events) = (workload.finish(), cluster.events());
    println!("events: {events:?}\nanswers: {report:?}");
    report.check().unwrap();
    assert!(events["halt"] > 1 && events["exit"] > 1);
    let log = cluster.log.lock().unwrap();
    let no_room = log.iter().filter(|(_, l)| l.contains("No space left"));
    println!("starts refused for want of space: {}", no_room.count());
}

/// `clients` at once for `length`, each with one request at a time. Prints what they got done.
fn measure(
    cluster: &Cluster,
    what: &str,
    clients: u64,
    length: Duration,
    writes_in_100: u64,
) -> f64 {
    let syncs = |node: Option<usize>| {
        let stats = node.and_then(|node| cluster.stats(node));
        stats.map_or(0, |stats| number(&stats, "wal_syncs"))
    };
    let leader = cluster.leader();
    let (syncs_before, started) = (syncs(leader), Instant::now());
    let work = |number: u64| {
        let nodes = cluster.clients();
        move || {
            let mut random = Random::new(number + 1);
            let mut client = Client::new(nodes, Duration::from_secs(30));
            let mut took = Vec::new();
            while started.elapsed() < length {
                let key = format!("key-{:06}", random.below(MEASURED_KEYS));
                let begin = Instant::now();
                if random.below(100) < writes_in_100 {
                    client.put(key.as_bytes(), &[number as u8; 1_000]).unwrap();
                } else {
                    client.get(key.as_bytes()).unwrap();
                }
                took.push(begin.elapsed());
            }
            took
        }
    };
    let threads: Vec<_> = (0..clients).map(|n| thread::spawn(work(n))).collect();
    let took = threads.into_iter().flat_map(|t| t.join().unwrap());
    let mut took: Vec<Duration> = took.collect();
    let per_second = took.len() as f64 / started.elapsed().as_secs_f64();
    let syncs = syncs(leader) - syncs_before;
    took.sort();
    let at = |part: f64| took[((took.len() - 1) as f64 * part) as usize];
    let memory: Vec<_> = (0..NODES).filter_map(|n| cluster.memory(n)).collect();
    println!(
        "{what}, {clients} clients: {per_second:.0}/s, p50 {:?}, p99 {:?}, max {:?}, \
         {syncs} syncs of the leader, memory {memory:?} KiB",
        at(0.5),
        at(0.99),
        at(1.0),
    );
    per_second
}

const MEASURED_KEYS: u64 = 200_000;

/// The same work with and without `--record`. A disk is not equally fast all the time, so both
/// clusters are up at once and take turns, one short burst each. Not a test: run it alone, with
/// `--ignored --nocapture measure_the_cost`.
#[test]
#[ignore = "a measurement, not a test"]
fn measure_the_cost_of_recording() {
    let clusters = [false, true].map(|record| {
        let mut settings = options(None);
        settings.build_bytes = 64 << 20;
        settings.cache_bytes = 64 << 20;
        settings.election_ms = 1_000;
        settings.record = record;
        let mut cluster = Cluster::start(u8::from(record), settings);
        cluster.wait_until_whole();
        cluster
    });
    for (what, writes, length) in [("writes", 100, 1_000), ("reads", 0, 300)] {
        let mut ratios = Vec::new();
        for turn in 0..20 {
            let mut rates = [0.0; 2];
            for which in [turn % 2, 1 - turn % 2] {
                let what = format!("{} {what}", ["plain   ", "recorded"][which]);
                let length = Duration::from_millis(length);
                rates[which] = measure(&clusters[which], &what, 16, length, writes);
            }
            ratios.push(rates[1] / rates[0]);
        }
        ratios.sort_by(f64::total_cmp);
        println!(
            "{what}: recorded / plain is {:.3} (median of 20 pairs, half of them from {:.3} to {:.3})",
            (ratios[9] + ratios[10]) / 2.0,
            ratios[5],
            ratios[14],
        );
    }
}

/// 200,000 keys of 1,000 bytes and the settings a node has by default. Not a test: run it alone,
/// with `--ignored --nocapture measure_a_cluster`. `CHRONOS_MEASURE_SECS` is the length of the
/// last part, in which memory should stop growing.
#[test]
#[ignore = "a measurement, not a test"]
fn measure_a_cluster_without_faults() {
    let part = Duration::from_secs(10);
    let steady = setting("CHRONOS_MEASURE_SECS").unwrap_or(60);
    for (number, cache_bytes) in [(3, 64 << 20), (4, 0)] {
        println!("cache of {cache_bytes} bytes");
        let mut cluster = Cluster::start(
            number,
            Options {
                build_bytes: 64 << 20,
                cache_bytes,
                election_ms: 1_000,
                mutant: None,
                small_disk: None,
                record: false,
            },
        );
        cluster.wait_until_whole();
        let filled = Instant::now();
        thread::scope(|scope| {
            for part in 0..64 {
                let nodes = cluster.clients();
                scope.spawn(move || {
                    let mut client = Client::new(nodes, Duration::from_secs(30));
                    for key in (part..MEASURED_KEYS).step_by(64) {
                        let key = format!("key-{key:06}");
                        client.put(key.as_bytes(), &[1; 1_000]).unwrap();
                    }
                });
            }
        });
        println!("filled in {:?}", filled.elapsed());
        for clients in [1, 16, 64] {
            measure(&cluster, "writes", clients, part, 100);
        }
        for clients in [1, 16, 64] {
            measure(&cluster, "reads", clients, part, 0);
        }
        for _ in 0..steady / 10 {
            measure(&cluster, "half writes", 16, part, 50);
        }
        println!("{}", cluster.describe());
    }
}
