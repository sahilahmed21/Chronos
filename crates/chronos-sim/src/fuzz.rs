//! Swarm: seed → planned extras + SimConfig → Cluster drain.
//!
//! Two `Rng::new(seed)` streams: planner vs world. `run()` stays the G3 oracle.
//! Spec: `docs/02-architecture.md` § Fuzzing and minimization.

use std::collections::BTreeMap;

use chronos_protocol::codec::{put_u32_le, put_u64_le};
use chronos_protocol::{
    ClientId, ClientReq, Cmd, Counters, Limits, Mutant, NodeId, RequestId, SessionId, Timestamp,
};

use crate::bases::BaseFault;
use crate::check::{CheckFail, CheckName};
use crate::cluster::{Cluster, SimConfig};
use crate::hints::{HintFault, HINT_FAULTS};
use crate::rng::Rng;
use crate::scheduler::WorldEvent;
use crate::timeline::{answer, cmd_fields, quote};
use crate::trace::digest_hex;

const MAX_CLIENT_OPS: usize = 40;
/// Room for every client op, one retry each, the sessions and the faults.
const MAX_EXTRAS: usize = 150;
const ELECTION_MIN_NS: u64 = 150_000_000;
const ELECTION_MAX_NS: u64 = 300_000_000;
const HEARTBEAT_NS: u64 = 50_000_000;
const SLOW_FSYNC_EXTRA_NS: u64 = 50_000_000;
/// `T_ns` of the liveness property in `docs/02-architecture.md`.
const QUIET_NS: u64 = 10 * ELECTION_MAX_NS;
/// Share of client requests sent to the current leader. The rest go to a random node, which
/// keeps `NotLeader` replies and deposed leaders covered.
const TO_LEADER_PPM: u32 = 750_000;
/// Share of client requests sent a second time with the same request id.
const RETRY_PPM: u32 = 250_000;
const RETRY_MAX_NS: u64 = 1_000_000_000;
/// Share of brutal runs that cut one node off from all others. A deposed leader hears of its
/// successor through any other link, so single cuts rarely leave one believing it still leads.
const ISOLATE_PPM: u32 = 500_000;
/// First request id of the `OpenSession`s, far from the numbers of the puts.
const OPEN_REQUEST: u64 = 1 << 32;
const OPEN_ATTEMPTS: u64 = 6;
/// Chance per request that a client with low limits skips numbers. An earlier request that arrives
/// after the skip is `Expired`.
const SKIP_PPM: u32 = 30_000;
const SKIP: u64 = 64;
/// Share of runs with limits low enough to reach: two small entries per message, few waiting
/// requests and few sessions. Clients of these runs also open more sessions and skip numbers.
const LOW_LIMITS_PPM: u32 = 250_000;
const LOW_SESSIONS: usize = 3;
/// Share of runs that build bases, because a few writes are enough to start one. The others never
/// cut a log.
const BUILD_PPM: u32 = 600_000;
/// Share of the building runs where a build takes about as long as an election.
const SLOW_BUILD_PPM: u32 = 300_000;
const SLOW_BUILD_NS: u64 = 200_000_000;
/// Share of the building runs where the bases of a minority of nodes are damaged.
const DAMAGE_PPM: u32 = 500_000;
const MAX_SPOILED: u64 = 4;
/// Share of the building runs where every hint lies, and of the rest where some do.
const ALL_LIE_PPM: u32 = 500_000;
const SOME_LIE_PPM: u32 = 500_000;
/// Share of the lying runs that use every hint fault. The others use a random choice of them.
const ALL_HINT_FAULTS_PPM: u32 = 500_000;

/// Fault knobs for a run. Default is P3-safe: lie off, ppm 0, buggify off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FaultConfig {
    pub drop_ppm: u32,
    pub dup_ppm: u32,
    pub torn_suffix: bool,
    pub fsync_ok_but_not_durable: bool,
    pub buggify_slow_fsync: bool,
    pub buggify_fsync_extra_ns: u64,
    pub buggify_election_edge_max: bool,
    pub buggify_reject_ok_ae: u8,
}

impl Default for FaultConfig {
    /// Provides default fault knobs configured for P3-safe testing (no faults injected).
    fn default() -> Self {
        Self {
            drop_ppm: 0,
            dup_ppm: 0,
            torn_suffix: true,
            fsync_ok_but_not_durable: false,
            buggify_slow_fsync: false,
            buggify_fsync_extra_ns: 0,
            buggify_election_edge_max: false,
            buggify_reject_ok_ae: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    Calm,
    Brutal,
}

impl Profile {
    /// Returns the string representation of the selected fuzz profile.
    pub fn as_str(self) -> &'static str {
        match self {
            Profile::Calm => "calm",
            Profile::Brutal => "brutal",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwarmPlan {
    pub profile: Profile,
    pub cfg: SimConfig,
    pub extras: Vec<(Timestamp, WorldEvent)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Coverage {
    pub n: u8,
    pub brutal: bool,
    pub crash: bool,
    pub partition: bool,
    pub fsync_err: bool,
    pub append_err: bool,
    pub drop: bool,
    pub dup: bool,
    pub buggify: bool,
    pub torn: bool,
    pub bases: Counters,
    pub hint_lies: [u64; HINT_FAULTS],
    /// Every hint of the run lied.
    pub hints_all_lie: bool,
}

/// Batch fold of per-run [`Coverage`].
/// Profile knobs (n / brutal / buggify) are separate from observed fault fires.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CoverageSummary {
    pub runs: u64,
    pub profile: BTreeMap<&'static str, u64>,
    pub observed: BTreeMap<&'static str, u64>,
    pub pairs: BTreeMap<(&'static str, &'static str), u64>,
    /// Sums over all runs.
    pub bases: BTreeMap<&'static str, u64>,
}

const COVERAGE_TOP_PAIRS: usize = 16;

/// Run profile / config knobs (not proof the weird path executed).
pub fn coverage_profile_flags(c: &Coverage) -> Vec<&'static str> {
    let mut flags = Vec::new();
    match c.n {
        3 => flags.push("n3"),
        5 => flags.push("n5"),
        _ => flags.push("n_other"),
    }
    if c.brutal {
        flags.push("brutal");
    }
    if c.buggify {
        flags.push("buggify");
    }
    if c.hints_all_lie {
        flags.push("hints_all_lie");
    }
    flags
}

/// Faults that actually showed up on the run (extras applied or cluster-observed).
pub fn coverage_observed_flags(c: &Coverage) -> Vec<&'static str> {
    let mut flags = Vec::new();
    if c.crash {
        flags.push("crash");
    }
    if c.partition {
        flags.push("partition");
    }
    if c.fsync_err {
        flags.push("fsync_err");
    }
    if c.append_err {
        flags.push("append_err");
    }
    if c.drop {
        flags.push("drop");
    }
    if c.dup {
        flags.push("dup");
    }
    if c.torn {
        flags.push("torn");
    }
    flags.extend(base_counts(c).into_iter().filter(|b| b.1 > 0).map(|b| b.0));
    flags
}

/// Each built or received base cut one log.
fn base_counts(c: &Coverage) -> Vec<(&'static str, u64)> {
    let bases = &c.bases;
    let mut counts = vec![
        ("base_built", bases.bases_built),
        ("base_received", bases.bases_received),
        ("base_failed", bases.base_failures),
        ("base_damaged", bases.disk_misses),
        ("read_from_hint", bases.hint_reads),
        ("read_from_disk", bases.disk_reads),
        ("hint_absent", bases.hint_absent),
        ("hint_refused", bases.hint_refused),
    ];
    counts.extend(
        HintFault::ALL
            .into_iter()
            .map(|f| f.name())
            .zip(c.hint_lies),
    );
    counts
}

/// All flags for one run (profile then observed). Prefer the split helpers for new code.
pub fn coverage_flags(c: &Coverage) -> Vec<&'static str> {
    let mut flags = coverage_profile_flags(c);
    flags.extend(coverage_observed_flags(c));
    flags
}

/// Aggregates multiple run coverage reports into a single summary.
pub fn aggregate_coverage<'a, I>(reports: I) -> CoverageSummary
where
    I: IntoIterator<Item = &'a Coverage>,
{
    let mut summary = CoverageSummary::default();
    for c in reports {
        summary.runs = summary.runs.saturating_add(1);
        for &f in &coverage_profile_flags(c) {
            let e = summary.profile.entry(f).or_insert(0);
            *e = e.saturating_add(1);
        }
        for (what, count) in base_counts(c) {
            let e = summary.bases.entry(what).or_insert(0);
            *e = e.saturating_add(count);
        }
        let observed = coverage_observed_flags(c);
        for &f in &observed {
            let e = summary.observed.entry(f).or_insert(0);
            *e = e.saturating_add(1);
        }
        for i in 0..observed.len() {
            for j in (i + 1)..observed.len() {
                let a = observed[i];
                let b = observed[j];
                let key = if a <= b { (a, b) } else { (b, a) };
                let e = summary.pairs.entry(key).or_insert(0);
                *e = e.saturating_add(1);
            }
        }
    }
    summary
}

/// Formats an aggregated coverage summary into a human-readable text table.
pub fn format_coverage_table(summary: &CoverageSummary) -> String {
    let mut s = format!(
        "# coverage runs={}\n# claim: profile=run knobs; observed=faults that fired; not all combinations\n",
        summary.runs
    );
    s.push_str("# profile\n");
    if summary.profile.is_empty() {
        s.push_str("(none)\n");
    } else {
        for (flag, count) in &summary.profile {
            s.push_str(&format!("{flag} {count}\n"));
        }
    }
    s.push_str("# observed\n");
    if summary.observed.is_empty() {
        s.push_str("(none)\n");
    } else {
        for (flag, count) in &summary.observed {
            s.push_str(&format!("{flag} {count}\n"));
        }
    }
    s.push_str("# bases (all runs together; each one built or received cut one log; hint_* are what hints did)\n");
    for (what, count) in &summary.bases {
        s.push_str(&format!("total_{what} {count}\n"));
    }
    s.push_str("# top pairs (observed same-run co-occurrence; not causal nesting)\n");
    let mut pairs: Vec<_> = summary.pairs.iter().collect();
    pairs.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    if pairs.is_empty() {
        s.push_str("(none)\n");
    } else {
        for ((a, b), count) in pairs.into_iter().take(COVERAGE_TOP_PAIRS) {
            s.push_str(&format!("{a}+{b} {count}\n"));
        }
    }
    s
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunReport {
    pub seed: u64,
    pub profile: Profile,
    pub cfg: SimConfig,
    pub extras: Vec<(Timestamp, WorldEvent)>,
    pub digest: [u8; 32],
    pub check: Option<CheckFail>,
    pub encoded_trace: Vec<u8>,
    pub counters: Coverage,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailFileHeader {
    pub seed: u64,
    pub digest: [u8; 32],
    pub check: Option<CheckName>,
    pub config: Vec<u8>,
    pub extras: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayVerdict {
    Reproduced,
    Clean,
    DidNotReproduce,
    DigestMismatch,
    CheckMismatch,
    ConfigMismatch,
    ExtrasMismatch,
}

impl ReplayVerdict {
    /// Maps a replay verdict to a corresponding standard process exit code.
    pub fn exit_code(self) -> u8 {
        match self {
            Self::Clean | Self::DidNotReproduce => 0,
            Self::Reproduced => 1,
            Self::DigestMismatch
            | Self::CheckMismatch
            | Self::ConfigMismatch
            | Self::ExtrasMismatch => 2,
        }
    }
}

/// Serializes a `SimConfig` into a compact byte format for reproducible crash headers.
pub fn encode_config(cfg: &SimConfig) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(cfg.n);
    put_u64_le(&mut buf, cfg.election_min_ns);
    put_u64_le(&mut buf, cfg.election_max_ns);
    put_u64_le(&mut buf, cfg.heartbeat_ns);
    put_u64_le(&mut buf, cfg.io_delay_min_ns);
    put_u64_le(&mut buf, cfg.io_delay_max_ns);
    put_u64_le(&mut buf, cfg.net_delay_min_ns);
    put_u64_le(&mut buf, cfg.net_delay_max_ns);
    put_u64_le(&mut buf, cfg.jitter_max_ns);
    put_u64_le(&mut buf, cfg.max_ns);
    put_u32_le(&mut buf, cfg.drop_ppm);
    put_u32_le(&mut buf, cfg.dup_ppm);
    buf.push(u8::from(cfg.torn_suffix));
    buf.push(u8::from(cfg.fsync_ok_but_not_durable));
    buf.push(u8::from(cfg.buggify_slow_fsync));
    put_u64_le(&mut buf, cfg.buggify_fsync_extra_ns);
    buf.push(u8::from(cfg.buggify_election_edge_max));
    buf.push(cfg.buggify_reject_ok_ae);
    put_u64_le(&mut buf, cfg.limits.max_batch_bytes as u64);
    put_u64_le(&mut buf, cfg.limits.max_waiting as u64);
    put_u64_le(&mut buf, cfg.limits.max_sessions as u64);
    put_u64_le(&mut buf, cfg.limits.build_bytes as u64);
    put_u64_le(&mut buf, cfg.limits.block_bytes as u64);
    put_u64_le(&mut buf, cfg.limits.install_bytes as u64);
    put_u64_le(&mut buf, cfg.slow_build_ns);
    buf.push(cfg.hint_liars);
    put_u32_le(&mut buf, u32::from(cfg.hint_faults));
    buf.push(u8::from(cfg.record_roles));
    buf.push(u8::from(cfg.check_safety));
    buf.push(u8::from(cfg.check_engineering));
    buf.push(u8::from(cfg.check_liveness));
    put_u64_le(&mut buf, cfg.quiet_ns);
    buf
}

/// Workload overrides for detection-power experiments. `Default` changes nothing: the
/// RNG stream and every digest match `swarm_plan`. `ops` stays <= `MAX_CLIENT_OPS`
/// (the 64-op linearizability cap would otherwise abort the run and look like a detection).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Workload {
    /// Exact client ops per run (replaces the 8..16 / 16..32 draw).
    pub ops: Option<usize>,
    /// Distinct keys. 0 keeps the default two-key coin flip. Max 8.
    pub keys: usize,
    /// Virtual horizon in ns for every profile.
    pub horizon_ns: Option<u64>,
}

const KEY_NAMES: [&[u8]; 8] = [b"k", b"m", b"n", b"p", b"q", b"r", b"s", b"t"];

/// Generates a randomized fuzzing plan (configuration and events) from a given seed.
pub fn swarm_plan(seed: u64) -> SwarmPlan {
    swarm_plan_with(seed, &Workload::default())
}

/// `swarm_plan` with workload overrides.
pub fn swarm_plan_with(seed: u64, w: &Workload) -> SwarmPlan {
    let mut rng = Rng::new(seed);
    let profile = if rng.bool(500_000) {
        Profile::Brutal
    } else {
        Profile::Calm
    };
    let n = if rng.bool(500_000) { 5 } else { 3 };
    let (io_max, net_max, jitter_max, max_ns, drop_lo, drop_hi, dup_hi) = match profile {
        Profile::Calm => (5_000_000, 5_000_000, 1_000_000, 2_000_000_000, 0, 1_000, 0),
        Profile::Brutal => (
            50_000_000,
            80_000_000,
            5_000_000,
            5_000_000_000,
            1_000,
            50_000,
            10_000,
        ),
    };
    let drop_ppm = rng.delay_ns(drop_lo, drop_hi) as u32;
    let dup_ppm = rng.delay_ns(0, dup_hi) as u32;
    let slow = profile == Profile::Brutal && rng.bool(500_000);
    let edge = profile == Profile::Brutal && rng.bool(500_000);
    let reject = if profile == Profile::Brutal && rng.bool(250_000) {
        // A minority, so the cluster must make progress without these nodes.
        let first = pick_idx(&mut rng, usize::from(n));
        let count = usize::from(n - 1) / 2;
        (0..count).fold(0u8, |mask, k| mask | 1 << ((first + k) % usize::from(n)))
    } else {
        0
    };
    let limits = if rng.bool(LOW_LIMITS_PPM) {
        Limits {
            max_batch_bytes: 80,
            max_waiting: 2,
            max_sessions: LOW_SESSIONS,
            ..Limits::default()
        }
    } else {
        Limits::default()
    };
    let mut cfg = SimConfig {
        n,
        election_min_ns: ELECTION_MIN_NS,
        election_max_ns: ELECTION_MAX_NS,
        heartbeat_ns: HEARTBEAT_NS,
        io_delay_min_ns: 0,
        io_delay_max_ns: io_max,
        net_delay_min_ns: 0,
        net_delay_max_ns: net_max,
        jitter_max_ns: jitter_max,
        max_ns: w.horizon_ns.unwrap_or(max_ns),
        drop_ppm,
        dup_ppm,
        torn_suffix: true,
        fsync_ok_but_not_durable: false,
        buggify_slow_fsync: slow,
        buggify_fsync_extra_ns: if slow { SLOW_FSYNC_EXTRA_NS } else { 0 },
        buggify_election_edge_max: edge,
        buggify_reject_ok_ae: reject,
        limits,
        slow_build_ns: 0,
        hint_liars: 0,
        hint_faults: 0,
        record_roles: false,
        check_safety: true,
        check_engineering: true,
        check_liveness: false,
        quiet_ns: QUIET_NS,
    };
    let mut extras = plan_extras(&mut rng, profile, &cfg, w);
    plan_bases(seed, &mut cfg, &mut extras);
    plan_hints(seed, &mut cfg);
    SwarmPlan {
        profile,
        cfg,
        extras,
    }
}

/// Generates and executes a full simulated fuzz run derived directly from a single random seed.
pub fn run_seed(seed: u64) -> RunReport {
    let plan = swarm_plan(seed);
    run_plan(seed, plan.profile, plan.cfg, plan.extras)
}

/// Drain `extras` under the swarm (probabilistic) policy. Same body as `run_seed`
/// after `swarm_plan`.
pub fn run_plan(
    seed: u64,
    profile: Profile,
    cfg: SimConfig,
    extras: Vec<(Timestamp, WorldEvent)>,
) -> RunReport {
    let cluster = drain_plan(seed, &cfg, &extras, &[]);
    finish_report(seed, profile, cfg, extras, &cluster)
}

/// Same as `run_seed` with `mutant` active on every node (ADR-0002). Needs the
/// `mutants` feature; panics otherwise.
pub fn run_seed_mutant(seed: u64, mutant: Mutant) -> RunReport {
    run_seed_mutant_with(seed, mutant, &Workload::default())
}

/// `run_seed_mutant` with workload overrides.
pub fn run_seed_mutant_with(seed: u64, mutant: Mutant, w: &Workload) -> RunReport {
    let plan = swarm_plan_with(seed, w);
    let cluster = drain_plan_with(seed, &plan.cfg, &plan.extras, &[], Some(mutant));
    finish_report(seed, plan.profile, plan.cfg, plan.extras, &cluster)
}

pub(crate) fn drain_plan(
    seed: u64,
    cfg: &SimConfig,
    extras: &[(Timestamp, WorldEvent)],
    skip_vote_persist: &[(NodeId, bool)],
) -> Cluster {
    drain_plan_with(seed, cfg, extras, skip_vote_persist, None)
}

fn drain_plan_with(
    seed: u64,
    cfg: &SimConfig,
    extras: &[(Timestamp, WorldEvent)],
    skip_vote_persist: &[(NodeId, bool)],
    all_nodes: Option<Mutant>,
) -> Cluster {
    let mut cluster = plan_cluster(seed, cfg, extras, skip_vote_persist, all_nodes);
    cluster.drain_horizon();
    cluster
}

/// Runs `seed` like `run_seed` or `run_seed_mutant`, and returns whether every check passed and
/// what happened, as JSON for the page in `web/`.
pub fn show_seed(seed: u64, mutant: Option<Mutant>) -> (bool, String) {
    let plan = swarm_plan(seed);
    let mut cluster = plan_cluster(seed, &plan.cfg, &plan.extras, &[], mutant);
    cluster.record_timeline();
    cluster.drain_horizon();
    let history = cluster.history();
    let ops: Vec<String> = history
        .ops()
        .map(|(client, cmd, start, end)| {
            let end = end.map_or_else(String::new, |(at, resp)| {
                format!(r#","end":{},"said":{}"#, at.0, answer(resp))
            });
            let (client, cmd) = (client.0, cmd_fields(cmd));
            format!(r#"{{"client":{client},{cmd},"start":{}{end}}}"#, start.0)
        })
        .collect();
    let fail = cluster.check_fail().map_or_else(
        || "null".to_string(),
        |fail| {
            let op = match fail.check {
                CheckName::Linearizability => history.first_impossible_answer(),
                _ => None,
            };
            let op = op.map_or_else(|| "null".to_string(), |op| op.to_string());
            let (check, detail) = (fail.check.as_label(), quote(&fail.detail));
            format!(r#"{{"check":"{check}","detail":{detail},"op":{op}}}"#)
        },
    );
    // The seed is a string because a number in JavaScript cannot hold every u64.
    let json = format!(
        r#"{{"seed":"{seed}","bug":{},"nodes":{},"digest":"{}","calm":{},"end":{},"fail":{fail},
"ops":[{}],
"events":[{}]}}"#,
        mutant.map_or_else(|| "null".to_string(), |m| quote(m.name())),
        plan.cfg.n,
        digest_hex(&cluster.digest()),
        plan.cfg.max_ns,
        cluster.now().0,
        ops.join(",\n"),
        cluster.timeline().unwrap_or_default().events(),
    );
    (cluster.check_fail().is_none(), json)
}

fn plan_cluster(
    seed: u64,
    cfg: &SimConfig,
    extras: &[(Timestamp, WorldEvent)],
    skip_vote_persist: &[(NodeId, bool)],
    all_nodes: Option<Mutant>,
) -> Cluster {
    let mut cluster = Cluster::new(seed, cfg.clone());
    for (id, yes) in skip_vote_persist {
        cluster.set_skip_vote_persist(*id, *yes);
    }
    if let Some(m) = all_nodes {
        for i in 0..cfg.n {
            cluster.set_mutant(NodeId(i), Some(m));
        }
    }
    for i in 0..cfg.n {
        cluster.inject_recover(NodeId(i));
    }
    for (at, event) in extras {
        cluster.inject_at(*at, event.clone());
    }
    cluster
}

pub(crate) fn finish_report(
    seed: u64,
    profile: Profile,
    cfg: SimConfig,
    extras: Vec<(Timestamp, WorldEvent)>,
    cluster: &Cluster,
) -> RunReport {
    let counters = Coverage {
        n: cfg.n,
        brutal: profile == Profile::Brutal,
        crash: extras
            .iter()
            .any(|(_, e)| matches!(e, WorldEvent::Crash { .. })),
        partition: extras.iter().any(|(_, e)| {
            matches!(
                e,
                WorldEvent::Partition {
                    connected: false,
                    ..
                }
            )
        }),
        fsync_err: extras
            .iter()
            .any(|(_, e)| matches!(e, WorldEvent::FailNextFsync { .. })),
        append_err: extras
            .iter()
            .any(|(_, e)| matches!(e, WorldEvent::FailNextAppend { .. })),
        drop: cluster
            .dropped()
            .iter()
            .any(|d| d.3 == crate::scheduler::DropReason::Loss),
        dup: cluster.dup_sends() > 0,
        buggify: cfg.buggify_slow_fsync
            || cfg.buggify_election_edge_max
            || cfg.buggify_reject_ok_ae != 0,
        torn: cluster.torn_applied(),
        bases: cluster.base_counters(),
        hint_lies: cluster.hint_lies(),
        hints_all_lie: cfg.hint_liars == all_nodes(cfg.n),
    };
    RunReport {
        seed,
        profile,
        cfg,
        extras,
        digest: cluster.digest(),
        check: cluster.check_fail().cloned(),
        encoded_trace: cluster.encoded_trace(),
        counters,
    }
}

/// Serializes a full run report (including trace) into a crash file format for offline replay.
pub fn format_fail_file(report: &RunReport) -> Vec<u8> {
    let check = check_label(report);
    let detail = report
        .check
        .as_ref()
        .map(|f| f.detail.replace(['\n', '\r'], " "))
        .unwrap_or_default();
    let header = format!(
        "chronos-fail 1\nseed {}\nprofile {}\ndigest {}\ncheck {}\ndetail {}\nconfig {}\nextras {}\n--\n",
        report.seed,
        report.profile.as_str(),
        digest_hex(&report.digest),
        check,
        detail,
        hex_encode(&encode_config(&report.cfg)),
        hex_encode(&encode_extras(&report.extras)),
    );
    let mut out = header.into_bytes();
    out.extend_from_slice(&report.encoded_trace);
    out
}

/// Extracts just the random seed from a formatted crash failure file payload.
pub fn seed_from_fail_file(bytes: &[u8]) -> Option<u64> {
    fail_file_header(bytes).map(|h| h.seed)
}

/// Parses the header of a crash fail file, returning its deserialized metadata.
pub fn fail_file_header(bytes: &[u8]) -> Option<FailFileHeader> {
    let header = fail_header_text(bytes)?;
    let mut seed = None;
    let mut digest = None;
    let mut check = None;
    let mut check_seen = false;
    let mut config = None;
    let mut extras = None;
    for line in header.lines() {
        if let Some(rest) = line.strip_prefix("seed ") {
            seed = Some(rest.parse().ok()?);
        } else if let Some(rest) = line.strip_prefix("digest ") {
            digest = Some(parse_digest_hex(rest.trim())?);
        } else if let Some(rest) = line.strip_prefix("check ") {
            let label = rest.trim();
            check_seen = true;
            check = if label == "none" {
                None
            } else {
                Some(CheckName::from_label(label)?)
            };
        } else if let Some(rest) = line.strip_prefix("config ") {
            config = Some(parse_hex(rest.trim())?);
        } else if let Some(rest) = line.strip_prefix("extras ") {
            extras = Some(parse_hex(rest.trim())?);
        }
    }
    if !check_seen {
        return None;
    }
    Some(FailFileHeader {
        seed: seed?,
        digest: digest?,
        check,
        config: config?,
        extras: extras?,
    })
}

/// Validates that a replayed simulation exactly matches the trace recorded in the original failure file.
pub fn verify_replay(header: &FailFileHeader, report: &RunReport) -> ReplayVerdict {
    if report.check.is_none() {
        return if header.check.is_none() {
            ReplayVerdict::Clean
        } else {
            ReplayVerdict::DidNotReproduce
        };
    }
    if report.digest != header.digest {
        return ReplayVerdict::DigestMismatch;
    }
    if report.check.as_ref().map(|f| f.check) != header.check {
        return ReplayVerdict::CheckMismatch;
    }
    if encode_config(&report.cfg) != header.config {
        return ReplayVerdict::ConfigMismatch;
    }
    if encode_extras(&report.extras) != header.extras {
        return ReplayVerdict::ExtrasMismatch;
    }
    ReplayVerdict::Reproduced
}

/// Formats a single line text summary of a replay verdict.
pub fn format_replay_line(
    verdict: ReplayVerdict,
    header: &FailFileHeader,
    report: &RunReport,
) -> String {
    let got_digest = digest_hex(&report.digest);
    let header_digest = digest_hex(&header.digest);
    let header_check = check_label_of(header.check);
    let got_check = check_label(report);
    match verdict {
        ReplayVerdict::Reproduced => format!(
            "REPRODUCED seed={} digest={got_digest} check={got_check}",
            report.seed
        ),
        ReplayVerdict::Clean => {
            format!("CLEAN seed={} digest={got_digest}", report.seed)
        }
        ReplayVerdict::DidNotReproduce => format!(
            "DID_NOT_REPRODUCE seed={} header_check={header_check} digest={got_digest}",
            report.seed
        ),
        ReplayVerdict::DigestMismatch => {
            format!("MISMATCH digest header={header_digest} got={got_digest}")
        }
        ReplayVerdict::CheckMismatch => {
            format!("MISMATCH check header={header_check} got={got_check}")
        }
        ReplayVerdict::ConfigMismatch => "MISMATCH config".into(),
        ReplayVerdict::ExtrasMismatch => "MISMATCH extras".into(),
    }
}

/// Formats a sequence of planned `WorldEvent`s into a readable text list.
pub fn format_planned_schedule(extras: &[(Timestamp, WorldEvent)]) -> String {
    let mut s = String::new();
    for (t, ev) in extras {
        s.push_str(&format!("t={} {:?}\n", t.0, ev));
    }
    s
}

/// Extracts and formats the check failure label from a run report.
fn check_label(report: &RunReport) -> String {
    check_label_of(report.check.as_ref().map(|f| f.check))
}

/// Formats a `CheckName` as its string label.
fn check_label_of(check: Option<CheckName>) -> String {
    check.map(CheckName::as_label).unwrap_or("none").to_string()
}

/// Extracts just the header text section from raw fail file bytes.
fn fail_header_text(bytes: &[u8]) -> Option<String> {
    let mut i = 0;
    while i < bytes.len() {
        let rel = bytes[i..].iter().position(|&b| b == b'\n' || b == b'\r')?;
        let eol = i + rel;
        let next = if bytes[eol] == b'\r' && eol + 1 < bytes.len() && bytes[eol + 1] == b'\n' {
            eol + 2
        } else {
            eol + 1
        };
        if &bytes[i..eol] == b"--" {
            let header = std::str::from_utf8(&bytes[..i]).ok()?;
            return Some(header.replace("\r\n", "\n").replace('\r', "\n"));
        }
        i = next;
    }
    None
}

/// Parses a hex string into a fixed 32-byte digest array.
fn parse_digest_hex(s: &str) -> Option<[u8; 32]> {
    let bytes = parse_hex(s)?;
    bytes.try_into().ok()
}

/// Decodes an arbitrary hex string into bytes.
fn parse_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for chunk in s.as_bytes().as_chunks::<2>().0 {
        let byte = std::str::from_utf8(chunk).ok()?;
        out.push(u8::from_str_radix(byte, 16).ok()?);
    }
    Some(out)
}

/// Low limits for bases and faults around them. Has its own stream, so that the rest of the plan does
/// not depend on it.
fn plan_bases(seed: u64, cfg: &mut SimConfig, extras: &mut Vec<(Timestamp, WorldEvent)>) {
    let mut rng = Rng::new(seed ^ 0xBA5E_BA5E_BA5E_BA5E);
    if !rng.bool(BUILD_PPM) {
        return;
    }
    // A small put is 38 bytes in the log. Its row is 13 bytes in a block.
    cfg.limits.build_bytes = rng.delay_ns(50, 400) as usize;
    cfg.limits.block_bytes = rng.delay_ns(1, 60) as usize;
    cfg.limits.install_bytes = rng.delay_ns(20, 300) as usize;
    if rng.bool(SLOW_BUILD_PPM) {
        cfg.slow_build_ns = SLOW_BUILD_NS;
    }
    for _ in 0..rng.delay_ns(0, MAX_SPOILED) {
        let Some(at) = pick_time(&mut rng, cfg.max_ns) else {
            return;
        };
        let node = NodeId(pick_idx(&mut rng, usize::from(cfg.n)) as u8);
        let fault = BaseFault::SPOIL[pick_idx(&mut rng, BaseFault::SPOIL.len())];
        extras.push((at, WorldEvent::BaseFault { node, fault }));
    }
    if !rng.bool(DAMAGE_PPM) {
        return;
    }
    // A minority, or the cluster may never be able to go on.
    let first = pick_idx(&mut rng, usize::from(cfg.n));
    for k in 0..rng.delay_ns(1, u64::from(cfg.n - 1) / 2) {
        let node = NodeId(((first as u64 + k) % u64::from(cfg.n)) as u8);
        let fault = BaseFault::DAMAGE[pick_idx(&mut rng, BaseFault::DAMAGE.len())];
        let crash = extras.iter().find_map(|(t, e)| match e {
            WorldEvent::Crash { node: n, .. } if *n == node => Some(Timestamp(t.0 + 1)),
            _ => None,
        });
        // Half of the time while the node is down, so that it finds the damage at its start.
        let at = match crash.filter(|_| rng.bool(500_000)) {
            Some(at) => at,
            // Later, when there is a base to damage.
            None => match pick_time_from(&mut rng, cfg.max_ns / 2, cfg.max_ns) {
                Some(at) => at,
                None => return,
            },
        };
        extras.push((at, WorldEvent::BaseFault { node, fault }));
    }
}

fn all_nodes(n: u8) -> u8 {
    (1u8 << n) - 1
}

/// Which hints lie and how. A run without bases never asks one.
fn plan_hints(seed: u64, cfg: &mut SimConfig) {
    let mut rng = Rng::new(seed ^ 0x4117_4117_4117_4117);
    if cfg.limits.build_bytes == Limits::default().build_bytes {
        return;
    }
    let all = u64::from(all_nodes(cfg.n));
    cfg.hint_liars = if rng.bool(ALL_LIE_PPM) {
        all as u8
    } else if rng.bool(SOME_LIE_PPM) {
        rng.delay_ns(1, all) as u8
    } else {
        return;
    };
    let every_fault = (1u64 << HINT_FAULTS) - 1;
    cfg.hint_faults = if rng.bool(ALL_HINT_FAULTS_PPM) {
        every_fault as u16
    } else {
        rng.delay_ns(1, every_fault) as u16
    };
}

/// Stochastically plans the extra injected faults (crashes, partitions, clients) for a fuzz run.
fn plan_extras(
    rng: &mut Rng,
    profile: Profile,
    cfg: &SimConfig,
    w: &Workload,
) -> Vec<(Timestamp, WorldEvent)> {
    let mut extras = Vec::new();
    let mut downs: Vec<(NodeId, u64, u64)> = Vec::new();
    let n_crash = match profile {
        Profile::Calm => rng.delay_ns(0, 1),
        Profile::Brutal => rng.delay_ns(1, 3),
    };
    for _ in 0..n_crash {
        if extras.len() + 2 > MAX_EXTRAS {
            break;
        }
        let delay = rng.delay_ns(cfg.election_max_ns, cfg.election_max_ns.saturating_mul(2));
        let Some(at) = pick_time_from(rng, 1, cfg.max_ns.saturating_sub(delay).saturating_add(1))
        else {
            continue;
        };
        let recover_at = Timestamp(at.0.saturating_add(delay));
        let Some(node) = pick_free_window(rng, cfg.n, &downs, at.0, recover_at.0) else {
            continue;
        };
        downs.push((node, at.0, recover_at.0.max(at.0.saturating_add(1))));
        extras.push((
            at,
            WorldEvent::Crash {
                node,
                torn_extra: None,
            },
        ));
        extras.push((recover_at, WorldEvent::Recover { node }));
    }

    let n_part = match profile {
        Profile::Calm => rng.delay_ns(0, 1),
        Profile::Brutal => rng.delay_ns(1, 2),
    };
    for _ in 0..n_part {
        if extras.len() + 2 > MAX_EXTRAS {
            break;
        }
        if cfg.n < 2 {
            break;
        }
        let hold = match profile {
            Profile::Calm => cfg.election_max_ns,
            Profile::Brutal => cfg.election_max_ns.saturating_mul(rng.delay_ns(3, 8)),
        };
        let Some(at) = pick_time_from(rng, 1, cfg.max_ns.saturating_sub(hold).saturating_add(1))
        else {
            continue;
        };
        let heal_at = Timestamp(at.0.saturating_add(hold));
        let from = NodeId(pick_idx(rng, usize::from(cfg.n)) as u8);
        let mut to = NodeId(pick_idx(rng, usize::from(cfg.n)) as u8);
        if to == from {
            to = NodeId((from.0 + 1) % cfg.n);
        }
        let asymmetric = profile == Profile::Brutal && rng.bool(200_000);
        push_cut(&mut extras, (from, to), asymmetric, at, heal_at);
    }
    if profile == Profile::Brutal && rng.bool(ISOLATE_PPM) {
        let hold = cfg.election_max_ns.saturating_mul(rng.delay_ns(3, 8));
        let node = NodeId(pick_idx(rng, usize::from(cfg.n)) as u8);
        if let Some(at) = pick_time_from(rng, 1, cfg.max_ns.saturating_sub(hold).saturating_add(1))
        {
            let heal_at = Timestamp(at.0.saturating_add(hold));
            for peer in (0..cfg.n).map(NodeId).filter(|p| *p != node) {
                push_cut(&mut extras, (node, peer), false, at, heal_at);
            }
        }
    }

    let n_fsync = match profile {
        Profile::Calm => 0,
        Profile::Brutal => rng.delay_ns(0, 2),
    };
    for _ in 0..n_fsync {
        if extras.len() + 1 > MAX_EXTRAS {
            break;
        }
        let Some(at) = pick_time(rng, cfg.max_ns) else {
            break;
        };
        let Some(node) = pick_live(rng, cfg.n, &downs, at) else {
            continue;
        };
        extras.push((at, WorldEvent::FailNextFsync { node }));
    }

    let n_append = match profile {
        Profile::Calm => 0,
        Profile::Brutal => rng.delay_ns(0, 2),
    };
    for _ in 0..n_append {
        let Some(at) = pick_time(rng, cfg.max_ns) else {
            break;
        };
        let Some(node) = pick_live(rng, cfg.n, &downs, at) else {
            continue;
        };
        extras.push((at, WorldEvent::FailNextAppend { node }));
    }

    let sessions = plan_sessions(rng, cfg, &mut extras);

    let n_ops = match (w.ops, profile) {
        (Some(n), _) => n,
        (None, Profile::Calm) => rng.delay_ns(8, 16) as usize,
        (None, Profile::Brutal) => rng.delay_ns(16, 32) as usize,
    };
    let n_ops = n_ops.min(MAX_CLIENT_OPS);
    let mut next_req = [0u64, 1, 1];
    for _ in 0..n_ops {
        if extras.len() + 1 > MAX_EXTRAS {
            break;
        }
        let Some(at) = pick_time(rng, cfg.max_ns) else {
            break;
        };
        let Some(node) = pick_live(rng, cfg.n, &downs, at) else {
            continue;
        };
        let client_i = if rng.bool(500_000) { 2 } else { 1 };
        if cfg.limits.max_sessions == LOW_SESSIONS && rng.bool(SKIP_PPM) {
            next_req[client_i] = next_req[client_i].saturating_add(SKIP);
        }
        let request = next_req[client_i];
        next_req[client_i] = request.saturating_add(1);
        let key = if w.keys == 0 || w.keys == 2 {
            if rng.bool(500_000) {
                b"k".to_vec()
            } else {
                b"m".to_vec()
            }
        } else {
            let k = w.keys.min(KEY_NAMES.len());
            KEY_NAMES[rng.delay_ns(0, k as u64 - 1) as usize].to_vec()
        };
        // The latest one opened by then. The first is opened at time 1, before any request.
        let opened = &sessions[client_i];
        let session = opened[opened.partition_point(|(from, _)| *from <= at) - 1].1;
        let cmd = if rng.bool(250_000) {
            Cmd::Get { key }
        } else {
            Cmd::Put {
                session,
                key,
                // Unique, so a read of an old value can never pass for a read of a newer one.
                value: format!("{client_i}-{request}").into_bytes(),
            }
        };
        let req = ClientReq {
            client: ClientId(client_i as u64),
            request: RequestId(request),
            cmd,
        };
        extras.push((at, client_event(rng, node, req.clone())));
        if rng.bool(RETRY_PPM) && extras.len() < MAX_EXTRAS {
            let latest = cfg.max_ns.min(at.0.saturating_add(RETRY_MAX_NS));
            let Some(again) = pick_time_from(rng, at.0.saturating_add(1), latest) else {
                continue;
            };
            let Some(node) = pick_live(rng, cfg.n, &downs, again) else {
                continue;
            };
            extras.push((again, client_event(rng, node, req)));
        }
    }
    debug_assert!(timestamps_within(&extras, cfg.max_ns));
    debug_assert!(crash_windows_disjoint(&extras));
    extras
}

/// Sessions of clients 1 and 2 as `(time of the first attempt, id for `Cmd::Put`)`. Index 0 is
/// unused. Every `OpenSession` is sent again until it is answered.
fn plan_sessions(
    rng: &mut Rng,
    cfg: &SimConfig,
    extras: &mut Vec<(Timestamp, WorldEvent)>,
) -> [Vec<(Timestamp, SessionId)>; 3] {
    let mut sessions = [Vec::new(), Vec::new(), Vec::new()];
    for (client, opened) in sessions.iter_mut().enumerate().skip(1) {
        let extra = if cfg.limits.max_sessions == LOW_SESSIONS {
            rng.delay_ns(1, 2)
        } else {
            0
        };
        let mut starts = vec![1];
        starts.extend((0..extra).map(|_| rng.delay_ns(1, cfg.max_ns / 2)));
        starts.sort_unstable();
        for (k, start) in starts.into_iter().enumerate() {
            let request = OPEN_REQUEST.saturating_add(k as u64);
            for attempt in 0..OPEN_ATTEMPTS {
                let base = start.saturating_add(cfg.election_max_ns.saturating_mul(attempt));
                let Some(at) = pick_time_from(
                    rng,
                    base,
                    cfg.max_ns.min(base.saturating_add(cfg.election_max_ns)),
                ) else {
                    break;
                };
                let node = NodeId(pick_idx(rng, usize::from(cfg.n)) as u8);
                let req = ClientReq {
                    client: ClientId(client as u64),
                    request: RequestId(request),
                    cmd: Cmd::OpenSession,
                };
                extras.push((at, client_event(rng, node, req)));
            }
            opened.push((Timestamp(start), SessionId(request)));
        }
    }
    sessions
}

/// Cuts one link at `at` and heals it at `heal_at`.
fn push_cut(
    extras: &mut Vec<(Timestamp, WorldEvent)>,
    (from, to): (NodeId, NodeId),
    asymmetric: bool,
    at: Timestamp,
    heal_at: Timestamp,
) {
    for (t, connected) in [(at, false), (heal_at, true)] {
        extras.push((
            t,
            WorldEvent::Partition {
                from,
                to,
                connected,
                asymmetric,
            },
        ));
    }
}

/// One client attempt, aimed at the leader or at `node`.
fn client_event(rng: &mut Rng, node: NodeId, req: ClientReq) -> WorldEvent {
    if rng.bool(TO_LEADER_PPM) {
        WorldEvent::ClientToLeader {
            fallback: node,
            req,
        }
    } else {
        WorldEvent::ClientInject { node, req }
    }
}

/// Picks a random timestamp between 1 and `max_ns`.
fn pick_time(rng: &mut Rng, max_ns: u64) -> Option<Timestamp> {
    pick_time_from(rng, 1, max_ns)
}

/// Picks a random timestamp inside the given half-open window `[min_ns, max_ns)`.
fn pick_time_from(rng: &mut Rng, min_ns: u64, max_ns: u64) -> Option<Timestamp> {
    let hi = max_ns.saturating_sub(1);
    if min_ns > hi {
        return None;
    }
    Some(Timestamp(rng.delay_ns(min_ns, hi)))
}

/// Selects a random index in the range `[0, n)`.
fn pick_idx(rng: &mut Rng, n: usize) -> usize {
    if n == 0 {
        return 0;
    }
    rng.delay_ns(0, (n as u64).saturating_sub(1)) as usize
}

/// Verifies that all timestamps in the extra event list fall within the expected `max_ns` boundary.
fn timestamps_within(extras: &[(Timestamp, WorldEvent)], max_ns: u64) -> bool {
    extras.iter().all(|(t, _)| t.0 <= max_ns)
}

/// Validates that planned crash/recover windows for any individual node never overlap.
fn crash_windows_disjoint(extras: &[(Timestamp, WorldEvent)]) -> bool {
    let mut crashes = Vec::new();
    let mut recovers = Vec::new();
    for (t, ev) in extras {
        match ev {
            WorldEvent::Crash { node, .. } => crashes.push((*node, t.0)),
            WorldEvent::Recover { node } => recovers.push((*node, t.0)),
            _ => {}
        }
    }
    let mut used = vec![false; recovers.len()];
    let mut intervals = Vec::new();
    for (node, at) in &crashes {
        let mut best = None;
        for (i, (rn, rt)) in recovers.iter().enumerate() {
            if used[i] || *rn != *node || *rt <= *at {
                continue;
            }
            if best.is_none_or(|b: usize| recovers[b].1 > *rt) {
                best = Some(i);
            }
        }
        let Some(i) = best else {
            return false;
        };
        used[i] = true;
        intervals.push((*node, *at, recovers[i].1));
    }
    if used.iter().any(|u| !*u) {
        return false;
    }
    for i in 0..intervals.len() {
        for j in (i + 1)..intervals.len() {
            if intervals[i].0 != intervals[j].0 {
                continue;
            }
            let (a0, a1) = (intervals[i].1, intervals[i].2);
            let (b0, b1) = (intervals[j].1, intervals[j].2);
            if a0 < b1 && b0 < a1 {
                return false;
            }
        }
    }
    true
}

/// Checks if a node is currently down (crashed) at the given timestamp.
fn is_down(downs: &[(NodeId, u64, u64)], id: NodeId, at: Timestamp) -> bool {
    downs
        .iter()
        .any(|(n, from, until)| *n == id && at.0 >= *from && at.0 < *until)
}

/// Checks if a node has any scheduled downtime within the specified time window.
fn window_busy(downs: &[(NodeId, u64, u64)], id: NodeId, from: u64, until: u64) -> bool {
    downs
        .iter()
        .any(|(n, a, b)| *n == id && from < *b && *a < until)
}

/// Picks a random node that is currently alive at the given timestamp.
fn pick_live(rng: &mut Rng, n: u8, downs: &[(NodeId, u64, u64)], at: Timestamp) -> Option<NodeId> {
    let live: Vec<NodeId> = (0..n)
        .map(NodeId)
        .filter(|id| !is_down(downs, *id, at))
        .collect();
    if live.is_empty() {
        return None;
    }
    Some(live[pick_idx(rng, live.len())])
}

/// Picks a random node that is completely free of crashes during the specified time window.
fn pick_free_window(
    rng: &mut Rng,
    n: u8,
    downs: &[(NodeId, u64, u64)],
    from: u64,
    until: u64,
) -> Option<NodeId> {
    let free: Vec<NodeId> = (0..n)
        .map(NodeId)
        .filter(|id| !window_busy(downs, *id, from, until))
        .collect();
    if free.is_empty() {
        return None;
    }
    Some(free[pick_idx(rng, free.len())])
}

/// Encodes the sequence of planned extra events into a compact byte array.
fn encode_extras(extras: &[(Timestamp, WorldEvent)]) -> Vec<u8> {
    let mut body = Vec::new();
    let mut n = 0u32;
    for (at, ev) in extras {
        let mut one = Vec::new();
        put_u64_le(&mut one, at.0);
        if encode_extra(&mut one, ev) {
            body.extend_from_slice(&one);
            n = n.saturating_add(1);
        }
    }
    let mut buf = Vec::new();
    put_u32_le(&mut buf, n);
    buf.extend_from_slice(&body);
    buf
}

/// Encodes a single `WorldEvent` into a byte buffer, returning true if successful.
fn encode_extra(buf: &mut Vec<u8>, ev: &WorldEvent) -> bool {
    match ev {
        WorldEvent::Crash { node, torn_extra } => {
            buf.push(0);
            buf.push(node.0);
            put_u64_le(buf, torn_extra.unwrap_or(u64::MAX));
            true
        }
        WorldEvent::Partition {
            from,
            to,
            connected,
            asymmetric,
        } => {
            buf.push(1);
            buf.push(from.0);
            buf.push(to.0);
            buf.push(u8::from(*connected));
            buf.push(u8::from(*asymmetric));
            true
        }
        WorldEvent::ClientInject { node, req } => {
            buf.push(2);
            encode_client(buf, *node, req);
            true
        }
        WorldEvent::ClientToLeader { fallback, req } => {
            buf.push(6);
            encode_client(buf, *fallback, req);
            true
        }
        WorldEvent::Recover { node } => {
            buf.push(3);
            buf.push(node.0);
            true
        }
        WorldEvent::FailNextFsync { node } => {
            buf.push(4);
            buf.push(node.0);
            true
        }
        WorldEvent::FailNextAppend { node } => {
            buf.push(5);
            buf.push(node.0);
            true
        }
        WorldEvent::BaseFault { node, fault } => {
            buf.push(7);
            buf.push(node.0);
            buf.push(*fault as u8);
            true
        }
        _ => false,
    }
}

fn encode_client(buf: &mut Vec<u8>, node: NodeId, req: &ClientReq) {
    buf.push(node.0);
    put_u64_le(buf, req.client.0);
    put_u64_le(buf, req.request.0);
    match &req.cmd {
        Cmd::Get { key } => {
            buf.push(0);
            put_u32_le(buf, key.len() as u32);
            buf.extend_from_slice(key);
        }
        Cmd::OpenSession => buf.push(2),
        Cmd::Put {
            session,
            key,
            value,
        } => {
            buf.push(1);
            put_u64_le(buf, session.0);
            put_u32_le(buf, key.len() as u32);
            buf.extend_from_slice(key);
            put_u32_le(buf, value.len() as u32);
            buf.extend_from_slice(value);
        }
    }
}

/// Encodes a byte array into a lowercase hex string.
fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len().saturating_mul(2));
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::{ClientError, ClientResp};

    fn is_planned_kind(ev: &WorldEvent) -> bool {
        matches!(
            ev,
            WorldEvent::Crash { .. }
                | WorldEvent::Partition { .. }
                | WorldEvent::ClientInject { .. }
                | WorldEvent::Recover { .. }
                | WorldEvent::ClientToLeader { .. }
                | WorldEvent::FailNextFsync { .. }
                | WorldEvent::FailNextAppend { .. }
                | WorldEvent::BaseFault { .. }
        )
    }

    /// Distinct gets and puts. A retry is the same operation.
    fn client_op_count(extras: &[(Timestamp, WorldEvent)]) -> usize {
        extras
            .iter()
            .filter_map(|(_, e)| match e {
                WorldEvent::ClientInject { req, .. } | WorldEvent::ClientToLeader { req, .. }
                    if req.cmd != Cmd::OpenSession =>
                {
                    Some((req.client, req.request))
                }
                _ => None,
            })
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    }

    #[test]
    fn default_workload_is_the_same_plan_and_overrides_apply() {
        for seed in 0..50 {
            assert_eq!(
                swarm_plan(seed),
                swarm_plan_with(seed, &Workload::default())
            );
        }
        let w = Workload {
            ops: Some(30),
            keys: 4,
            horizon_ns: Some(1_000_000_000),
        };
        let plan = swarm_plan_with(3, &w);
        assert_eq!(plan.cfg.max_ns, 1_000_000_000);
        assert!(client_op_count(&plan.extras) >= 30);
        assert!(client_op_count(&plan.extras) <= MAX_CLIENT_OPS);
        assert!(timestamps_within(&plan.extras, plan.cfg.max_ns));
    }

    #[test]
    fn seed_7_plan_is_deterministic() {
        let a = swarm_plan(7);
        let b = swarm_plan(7);
        assert_eq!(encode_config(&a.cfg), encode_config(&b.cfg));
        assert_eq!(a.profile, b.profile);
        assert_eq!(encode_extras(&a.extras), encode_extras(&b.extras));
        assert_eq!(a.extras, b.extras);
    }

    #[test]
    fn swarm_plans_stay_within_the_fault_model() {
        for seed in 0..64 {
            let plan = swarm_plan(seed);
            assert!(
                !plan.cfg.fsync_ok_but_not_durable,
                "seed {seed} enabled fsync-lie"
            );
            assert!(plan.cfg.quiet_ns > 0, "seed {seed} never checks progress");
            let nacking = plan.cfg.buggify_reject_ok_ae.count_ones();
            assert!(
                nacking * 2 < u32::from(plan.cfg.n),
                "seed {seed} cannot commit"
            );
            assert!(plan.cfg.check_safety);
            assert!(plan.cfg.check_engineering);
            assert!(plan.cfg.n == 3 || plan.cfg.n == 5);
            assert!(plan.cfg.torn_suffix);
            assert!(plan.cfg.drop_ppm <= 50_000);
            assert!(client_op_count(&plan.extras) <= MAX_CLIENT_OPS);
            let mut damaged = std::collections::BTreeSet::new();
            let mut base_faults = 0;
            for (_, event) in &plan.extras {
                if let WorldEvent::BaseFault { node, fault } = event {
                    base_faults += 1;
                    if BaseFault::DAMAGE.contains(fault) {
                        damaged.insert(*node);
                    }
                }
            }
            assert!(damaged.len() * 2 < usize::from(plan.cfg.n), "seed {seed}");
            assert!(plan.extras.len() - base_faults <= MAX_EXTRAS);
            assert!(plan.extras.iter().all(|(_, e)| is_planned_kind(e)));
            assert!(plan.extras.iter().all(|(t, _)| t.0 >= 1));
            let cuts = plan
                .extras
                .iter()
                .filter(|(_, e)| {
                    matches!(
                        e,
                        WorldEvent::Partition {
                            connected: false,
                            ..
                        }
                    )
                })
                .count();
            let heals = plan
                .extras
                .iter()
                .filter(|(_, e)| {
                    matches!(
                        e,
                        WorldEvent::Partition {
                            connected: true,
                            ..
                        }
                    )
                })
                .count();
            assert_eq!(cuts, heals, "seed {seed} partition without heal");
            assert!(
                timestamps_within(&plan.extras, plan.cfg.max_ns),
                "seed {seed} extra past max_ns"
            );
            assert!(
                crash_windows_disjoint(&plan.extras),
                "seed {seed} overlapping crash windows"
            );
        }
    }

    #[test]
    fn heal_past_horizon_is_rejected_by_the_invariant() {
        let extras = vec![
            (
                Timestamp(4_000_000_000),
                WorldEvent::Partition {
                    from: NodeId(0),
                    to: NodeId(1),
                    connected: false,
                    asymmetric: false,
                },
            ),
            (
                Timestamp(7_000_000_000),
                WorldEvent::Partition {
                    from: NodeId(0),
                    to: NodeId(1),
                    connected: true,
                    asymmetric: false,
                },
            ),
        ];
        assert!(!timestamps_within(&extras, 5_000_000_000));
    }

    #[test]
    fn overlapping_crash_windows_are_rejected_by_the_invariant() {
        let extras = vec![
            (
                Timestamp(50),
                WorldEvent::Crash {
                    node: NodeId(0),
                    torn_extra: None,
                },
            ),
            (Timestamp(400), WorldEvent::Recover { node: NodeId(0) }),
            (
                Timestamp(100),
                WorldEvent::Crash {
                    node: NodeId(0),
                    torn_extra: None,
                },
            ),
            (Timestamp(350), WorldEvent::Recover { node: NodeId(0) }),
        ];
        assert!(!crash_windows_disjoint(&extras));
    }

    #[test]
    fn extras_do_not_include_bootstrap_recover_at_t0() {
        let plan = swarm_plan(7);
        assert!(plan.extras.iter().all(|(t, _)| t.0 >= 1));
    }

    #[test]
    fn run_seed_7_is_deterministic() {
        let a = run_seed(7);
        let b = run_seed(7);
        assert_eq!(a.digest, b.digest);
        assert_eq!(a.profile, b.profile);
        assert_eq!(encode_config(&a.cfg), encode_config(&b.cfg));
    }

    #[test]
    fn run_plan_matches_run_seed() {
        let plan = swarm_plan(7);
        let via_plan = run_plan(7, plan.profile, plan.cfg.clone(), plan.extras.clone());
        let via_seed = run_seed(7);
        assert_eq!(via_plan.digest, via_seed.digest);
        assert_eq!(via_plan.check, via_seed.check);
        assert_eq!(via_plan.extras, via_seed.extras);
    }

    #[test]
    fn fail_file_roundtrip_seed() {
        let report = run_seed(7);
        let bytes = format_fail_file(&report);
        assert_eq!(seed_from_fail_file(&bytes), Some(7));
        let pos = bytes.windows(4).position(|w| w == b"\n--\n").unwrap();
        let header = std::str::from_utf8(&bytes[..pos]).unwrap();
        assert!(header.contains("chronos-fail 1"));
        assert!(header.contains(&digest_hex(&report.digest)));
    }

    #[test]
    fn seed_from_fail_file_rejects_garbage() {
        assert_eq!(seed_from_fail_file(b"not a fail file"), None);
        assert_eq!(fail_file_header(b"not a fail file"), None);
        assert_eq!(seed_from_fail_file(b"seed 7\n"), None);
    }

    #[test]
    fn fail_file_header_rejects_unknown_check_label() {
        let digest = "ab".repeat(32);
        let text = format!(
            "chronos-fail 1\nseed 1\ndigest {digest}\ncheck NotACheck\nconfig 00\nextras 00\n--\n"
        );
        assert!(fail_file_header(text.as_bytes()).is_none());
    }

    fn stub_report(digest: [u8; 32], check: Option<CheckFail>) -> RunReport {
        RunReport {
            seed: 7,
            profile: Profile::Calm,
            cfg: SimConfig::default(),
            extras: Vec::new(),
            digest,
            check,
            encoded_trace: b"trace".to_vec(),
            counters: Coverage {
                n: 3,
                brutal: false,
                crash: false,
                partition: false,
                fsync_err: false,
                append_err: false,
                drop: false,
                dup: false,
                buggify: false,
                torn: false,
                bases: Counters::default(),
                hint_lies: [0; HINT_FAULTS],
                hints_all_lie: false,
            },
        }
    }

    #[test]
    fn fail_file_header_parses_seed_digest_and_check() {
        let digest = [0xab; 32];
        let report = stub_report(
            digest,
            Some(CheckFail::new(CheckName::ElectionSafety, "two leaders")),
        );
        let bytes = format_fail_file(&report);
        let header = fail_file_header(&bytes).expect("header");
        assert_eq!(header.seed, 7);
        assert_eq!(header.digest, digest);
        assert_eq!(header.check, Some(CheckName::ElectionSafety));
        assert_eq!(seed_from_fail_file(&bytes), Some(7));
    }

    #[test]
    fn fail_file_header_accepts_crlf() {
        let report = stub_report(
            [0xcd; 32],
            Some(CheckFail::new(CheckName::LogMatching, "x")),
        );
        let lf = format_fail_file(&report);
        let crlf: Vec<u8> = String::from_utf8(lf)
            .unwrap()
            .replace('\n', "\r\n")
            .into_bytes();
        let header = fail_file_header(&crlf).expect("crlf header");
        assert_eq!(header.check, Some(CheckName::LogMatching));
        assert_eq!(header.digest, [0xcd; 32]);
    }

    #[test]
    fn fail_file_header_survives_non_utf8_trace() {
        let mut report = stub_report(
            [0x11; 32],
            Some(CheckFail::new(CheckName::LogMatching, "x")),
        );
        report.encoded_trace = vec![0xff, 0xfe, b'\n', b'-', b'-', b'\n', 0x80];
        let header = fail_file_header(&format_fail_file(&report)).expect("binary trace");
        assert_eq!(header.seed, 7);
        assert_eq!(header.check, Some(CheckName::LogMatching));
        assert_eq!(header.digest, [0x11; 32]);
    }

    #[test]
    fn verify_replay_reproduces_matching_fail() {
        let digest = [1u8; 32];
        let check = Some(CheckFail::new(CheckName::LogMatching, "prefix"));
        let report = stub_report(digest, check.clone());
        let header = fail_file_header(&format_fail_file(&report)).unwrap();
        assert_eq!(verify_replay(&header, &report), ReplayVerdict::Reproduced);
        assert_eq!(ReplayVerdict::Reproduced.exit_code(), 1);
        assert_eq!(ReplayVerdict::Clean.exit_code(), 0);
        assert_eq!(ReplayVerdict::DidNotReproduce.exit_code(), 0);
        assert_eq!(ReplayVerdict::DigestMismatch.exit_code(), 2);
        assert_eq!(ReplayVerdict::CheckMismatch.exit_code(), 2);
        assert_eq!(ReplayVerdict::ConfigMismatch.exit_code(), 2);
        assert_eq!(ReplayVerdict::ExtrasMismatch.exit_code(), 2);
    }

    #[test]
    fn verify_replay_header_fail_and_live_clean_did_not_reproduce() {
        let original = stub_report(
            [1u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "was")),
        );
        let header = fail_file_header(&format_fail_file(&original)).unwrap();
        let fixed = stub_report([2u8; 32], None);
        assert_eq!(
            verify_replay(&header, &fixed),
            ReplayVerdict::DidNotReproduce
        );
    }

    #[test]
    fn verify_replay_both_clean_is_clean() {
        let original = stub_report([1u8; 32], None);
        let header = fail_file_header(&format_fail_file(&original)).unwrap();
        let again = stub_report([1u8; 32], None);
        assert_eq!(verify_replay(&header, &again), ReplayVerdict::Clean);
    }

    #[test]
    fn verify_replay_digest_mismatch_while_still_failing() {
        let original = stub_report(
            [1u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "a")),
        );
        let header = fail_file_header(&format_fail_file(&original)).unwrap();
        let dirty = stub_report(
            [2u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "a")),
        );
        assert_eq!(
            verify_replay(&header, &dirty),
            ReplayVerdict::DigestMismatch
        );
    }

    #[test]
    fn verify_replay_check_mismatch_same_digest() {
        let original = stub_report(
            [1u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "a")),
        );
        let header = fail_file_header(&format_fail_file(&original)).unwrap();
        let other = stub_report([1u8; 32], Some(CheckFail::new(CheckName::LogMatching, "b")));
        assert_eq!(verify_replay(&header, &other), ReplayVerdict::CheckMismatch);
    }

    #[test]
    fn verify_replay_config_mismatch_same_digest_and_check() {
        let original = stub_report(
            [1u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "a")),
        );
        let header = fail_file_header(&format_fail_file(&original)).unwrap();
        let mut tampered = original;
        tampered.cfg.n = 5;
        assert_eq!(
            verify_replay(&header, &tampered),
            ReplayVerdict::ConfigMismatch
        );
    }

    #[test]
    fn verify_replay_extras_mismatch_same_digest_and_check() {
        let original = stub_report(
            [1u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "a")),
        );
        let header = fail_file_header(&format_fail_file(&original)).unwrap();
        let mut tampered = original;
        tampered
            .extras
            .push((Timestamp(9), WorldEvent::Recover { node: NodeId(0) }));
        assert_eq!(
            verify_replay(&header, &tampered),
            ReplayVerdict::ExtrasMismatch
        );
    }

    #[test]
    fn format_replay_line_mismatch_is_not_fail() {
        let report = stub_report(
            [1u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "a")),
        );
        let header = fail_file_header(&format_fail_file(&report)).unwrap();
        let dirty = stub_report(
            [2u8; 32],
            Some(CheckFail::new(CheckName::ElectionSafety, "a")),
        );
        let line = format_replay_line(ReplayVerdict::DigestMismatch, &header, &dirty);
        assert!(line.starts_with("MISMATCH digest "));
        assert!(!line.starts_with("FAIL"));
        assert!(!line.starts_with("ABORT"));
    }

    #[test]
    fn run_seed_fail_file_roundtrip_verify() {
        let a = run_seed(7);
        let header = fail_file_header(&format_fail_file(&a)).unwrap();
        let b = run_seed(7);
        let verdict = verify_replay(&header, &b);
        assert_eq!(a.digest, b.digest);
        match (&a.check, verdict) {
            (None, ReplayVerdict::Clean) => {}
            (Some(_), ReplayVerdict::Reproduced) => {}
            other => panic!("unexpected roundtrip {other:?}"),
        }
        let line = format_replay_line(verdict, &header, &b);
        assert!(!line.starts_with("FAIL"));
        assert!(!line.starts_with("ok "));
    }

    #[test]
    fn format_planned_schedule_is_line_oriented() {
        let extras = vec![
            (
                Timestamp(50),
                WorldEvent::Crash {
                    node: NodeId(0),
                    torn_extra: None,
                },
            ),
            (Timestamp(100), WorldEvent::Recover { node: NodeId(0) }),
        ];
        let text = format_planned_schedule(&extras);
        assert!(text.contains("t=50 "));
        assert!(text.contains("t=100 "));
        assert!(text.contains("Crash"));
        assert!(text.contains("Recover"));
        assert_eq!(text.lines().count(), 2);
    }

    #[test]
    fn adjacent_crash_windows_are_disjoint() {
        let extras = vec![
            (
                Timestamp(50),
                WorldEvent::Crash {
                    node: NodeId(0),
                    torn_extra: None,
                },
            ),
            (Timestamp(100), WorldEvent::Recover { node: NodeId(0) }),
            (
                Timestamp(100),
                WorldEvent::Crash {
                    node: NodeId(0),
                    torn_extra: None,
                },
            ),
            (Timestamp(150), WorldEvent::Recover { node: NodeId(0) }),
        ];
        assert!(crash_windows_disjoint(&extras));
    }

    #[test]
    fn encode_extras_skips_unplanned_kinds() {
        let extras = vec![(
            Timestamp(1),
            WorldEvent::Dropped {
                from: NodeId(0),
                to: NodeId(1),
                msg_id: chronos_protocol::MsgId(0),
                reason: crate::scheduler::DropReason::Loss,
            },
        )];
        let buf = encode_extras(&extras);
        assert_eq!(&buf[..4], &[0, 0, 0, 0]);
    }

    #[test]
    fn run_seed_7_is_clean() {
        let report = run_seed(7);
        assert!(report.check.is_none(), "seed 7 failed a checker");
        assert!(timestamps_within(&report.extras, report.cfg.max_ns));
        assert!(crash_windows_disjoint(&report.extras));
    }

    /// Low limits are worthless if no run reaches them.
    #[test]
    fn the_swarm_reaches_busy_expired_and_eviction() {
        let (mut busy, mut expired, mut evicted) = (0, 0, 0);
        for seed in 0..64 {
            let plan = swarm_plan(seed);
            let cluster = drain_plan(seed, &plan.cfg, &plan.extras, &[]);
            let count = |want: fn(&ClientResp) -> bool| {
                cluster.replies().iter().filter(|(_, r)| want(r)).count()
            };
            busy += count(|r| matches!(r, ClientResp::Err(ClientError::Busy)));
            expired += count(|r| matches!(r, ClientResp::Err(ClientError::Expired)));
            let opened = count(|r| matches!(r, ClientResp::Session { .. }));
            evicted += opened.saturating_sub(plan.cfg.limits.max_sessions);
        }
        assert!(
            busy > 0 && expired > 0 && evicted > 0,
            "busy={busy} expired={expired} evicted={evicted}"
        );
    }

    #[test]
    fn coverage_is_observed_not_configured() {
        for seed in 0..64 {
            let plan = swarm_plan(seed);
            let has_crash = plan
                .extras
                .iter()
                .any(|(_, e)| matches!(e, WorldEvent::Crash { .. }));
            if plan.cfg.dup_ppm == 0 {
                let report = run_seed(seed);
                assert!(!report.counters.dup, "seed {seed} dup without dup_ppm");
            }
            if !has_crash {
                let report = run_seed(seed);
                assert!(
                    !report.counters.torn,
                    "seed {seed} torn without a crash window"
                );
            }
        }
    }

    #[test]
    fn aggregate_coverage_counts_singles_and_pairs() {
        let a = Coverage {
            n: 3,
            brutal: false,
            crash: true,
            partition: true,
            fsync_err: false,
            append_err: false,
            drop: false,
            dup: false,
            buggify: false,
            torn: false,
            bases: Counters::default(),
            hint_lies: [0; HINT_FAULTS],
            hints_all_lie: false,
        };
        let b = Coverage {
            n: 5,
            brutal: true,
            crash: true,
            partition: false,
            fsync_err: false,
            append_err: false,
            drop: false,
            dup: false,
            buggify: false,
            torn: false,
            bases: Counters::default(),
            hint_lies: [0; HINT_FAULTS],
            hints_all_lie: false,
        };
        let summary = aggregate_coverage([&a, &b]);
        assert_eq!(summary.runs, 2);
        assert_eq!(summary.observed.get("crash"), Some(&2));
        assert_eq!(summary.observed.get("partition"), Some(&1));
        assert_eq!(summary.profile.get("n3"), Some(&1));
        assert_eq!(summary.profile.get("n5"), Some(&1));
        assert_eq!(summary.profile.get("brutal"), Some(&1));
        assert!(!summary.observed.contains_key("brutal"));
        assert_eq!(summary.pairs.get(&("crash", "partition")), Some(&1));
        assert!(!summary.pairs.contains_key(&("brutal", "crash")));
        assert!(!summary.pairs.contains_key(&("crash", "n3")));
    }

    #[test]
    fn coverage_flags_reports_n_other_when_not_3_or_5() {
        let c = Coverage {
            n: 7,
            brutal: false,
            crash: false,
            partition: false,
            fsync_err: false,
            append_err: false,
            drop: false,
            dup: false,
            buggify: false,
            torn: false,
            bases: Counters::default(),
            hint_lies: [0; HINT_FAULTS],
            hints_all_lie: false,
        };
        assert_eq!(coverage_profile_flags(&c), vec!["n_other"]);
        assert!(coverage_observed_flags(&c).is_empty());
        let summary = aggregate_coverage([&c]);
        assert_eq!(summary.profile.get("n_other"), Some(&1));
        assert!(!summary.profile.contains_key("n3"));
        assert!(!summary.profile.contains_key("n5"));
        assert!(summary.observed.is_empty());
    }

    #[test]
    fn format_coverage_separates_profile_knobs_from_observed_faults() {
        let c = Coverage {
            n: 3,
            brutal: true,
            crash: false,
            partition: false,
            fsync_err: false,
            append_err: false,
            drop: false,
            dup: false,
            buggify: true,
            torn: false,
            bases: Counters::default(),
            hint_lies: [0; HINT_FAULTS],
            hints_all_lie: false,
        };
        let text = format_coverage_table(&aggregate_coverage([&c]));
        assert!(text.contains("# profile"));
        assert!(text.contains("# observed"));
        assert!(text.contains("profile=run knobs"));
        assert!(text.contains("observed=faults that fired"));
        let profile_at = text.find("# profile\n").expect("profile section");
        let observed_at = text.find("# observed\n").expect("observed section");
        assert!(profile_at < observed_at);
        let profile = &text[profile_at..observed_at];
        let observed = &text[observed_at..];
        assert!(profile.contains("brutal 1"));
        assert!(profile.contains("buggify 1"));
        assert!(profile.contains("n3 1"));
        assert!(!observed.contains("brutal"));
        assert!(!observed.contains("buggify"));
        assert!(observed.contains("(none)") || !observed.contains("brutal 1"));
    }

    #[test]
    fn format_coverage_table_states_batch_claim() {
        let a = Coverage {
            n: 3,
            brutal: false,
            crash: true,
            partition: true,
            fsync_err: false,
            append_err: false,
            drop: false,
            dup: false,
            buggify: false,
            torn: false,
            bases: Counters::default(),
            hint_lies: [0; HINT_FAULTS],
            hints_all_lie: false,
        };
        let text = format_coverage_table(&aggregate_coverage([&a]));
        assert!(text.contains("# coverage runs=1"));
        assert!(text.contains("not all combinations"));
        assert!(text.contains("crash 1"));
        assert!(text.contains("crash+partition 1"));
        assert!(text.contains("observed same-run co-occurrence"));
    }
}
