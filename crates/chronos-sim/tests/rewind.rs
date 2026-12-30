//! Runs a recording of real nodes again: `web/demo.chronos`, in which a leader that was cut off
//! goes on answering from memory. If the nodes were changed on purpose, `record_the_demo` in
//! `chronos-node/tests/cluster.rs` makes a new one.
#![cfg(feature = "mutants")]

use chronos_sim::rewind::{bundle, rewind, unbundle, Options, Outcome, Recording, Told};

const DEMO: &[u8] = include_bytes!("../../../web/demo.chronos");
const ALL: Option<(u64, u64)> = Some((0, u64::MAX));
const LEADS: &str = "is leader in term";

fn demo() -> Recording {
    Recording::read(&unbundle(DEMO).unwrap()).unwrap()
}

fn run(recording: &Recording, fix: bool, late: Option<(usize, u64)>) -> Outcome {
    let window = ALL;
    rewind(recording, &Options { fix, late, window }).unwrap()
}

fn did(outcome: &Outcome, what: &str) -> usize {
    let all = outcome.told.iter().flat_map(|told| &told.did);
    all.filter(|did| did.contains(what)).count()
}

#[test]
fn a_live_cluster_runs_again_step_by_step() {
    let recording = demo();
    let again = run(&recording, false, None);
    assert_eq!(again.changed, None);
    assert_eq!(again.same, recording.len());
    assert_eq!(again.told.len(), recording.len());
    assert!(again.wrong.len() > 10, "{:?}", again.wrong);
    assert_eq!(recording.gap, None);
}

#[test]
fn without_the_bug_history_changes_at_the_first_read_and_no_answer_is_wrong() {
    let recording = demo();
    let (then, now) = (run(&recording, false, None), run(&recording, true, None));
    let changed = now.changed.clone().unwrap();
    assert_eq!(changed.step, now.same);
    assert!(changed.got.contains("is asked for \"seats\""), "{changed}");
    // The same step in both: the bug answers, the fix asks the others first.
    let was = &then.told[changed.step];
    assert_eq!(was.got, changed.got);
    assert!(was.did[0].starts_with("tells client"), "{was}");
    assert!(changed.did[0].starts_with("sends a heartbeat"), "{changed}");
    assert_eq!(now.wrong, []);
    // Still the same story, with as many leaders.
    assert_eq!(did(&now, LEADS), did(&then, LEADS));
}

/// Leaving the recording at a message that is not late at all must not change the story, or the
/// simulated part is no picture of the cluster that was recorded.
#[test]
fn a_run_that_leaves_the_recording_for_no_reason_goes_on_much_like_it() {
    let recording = demo();
    let then = run(&recording, false, None);
    let message = |told: &&Told| told.message && told.at > 1_000_000;
    let step = then.told.iter().find(message).unwrap().step;
    let now = run(&recording, false, Some((step, 0)));
    for what in [LEADS, "tells client"] {
        let (then, now) = (did(&then, what), did(&now, what));
        assert!(then.abs_diff(now) * 20 <= then, "{what}: {then}, {now}");
    }
}

#[test]
fn a_heartbeat_that_comes_late_costs_the_leader_its_office() {
    let recording = demo();
    let then = run(&recording, false, None);
    let heartbeat =
        |told: &&Told| told.message && told.at > 1_000_000 && told.got.contains("heartbeat");
    let step = then.told.iter().find(heartbeat).unwrap().step;
    let now = run(&recording, false, Some((step, 1_500_000)));
    assert_eq!(now.same, step);
    assert!(did(&now, LEADS) > did(&then, LEADS));
    let not_a_message = then.told.iter().find(|told| !told.message).unwrap().step;
    let refused = |fix, step| {
        let late = Some((step, 1));
        rewind(
            &recording,
            &Options {
                fix,
                late,
                window: None,
            },
        )
        .is_err()
    };
    // Not a message, no such step, and one that the fixed run never gets to as it was recorded.
    assert!(refused(false, not_a_message) && refused(false, usize::MAX) && refused(true, step));
}

#[test]
fn a_cut_or_missing_recording_is_told_and_not_guessed() {
    let processes = unbundle(DEMO).unwrap();
    // A process that was killed while it wrote.
    let mut cut = processes.clone();
    cut[0] = &cut[0][..cut[0].len() / 2];
    assert!(Recording::read(&cut).unwrap().gap.is_some());
    // A node that was not recorded at all.
    assert!(Recording::read(&processes[1..]).unwrap().gap.is_some());
    assert!(Recording::read(&[]).is_err());
    assert!(Recording::read(&[b"\x05hello"]).is_err());
}

/// Anybody can open any file in the page.
#[test]
fn no_file_makes_it_panic() {
    let mut state = 7u64;
    let mut random = move |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let processes = unbundle(DEMO).unwrap();
    let owned: Vec<_> = processes.iter().map(|p| p.to_vec()).collect();
    assert_eq!(bundle(&owned), DEMO);
    for _ in 0..1_500 {
        let mut bytes = DEMO.to_vec();
        for _ in 0..=random(4) {
            let near = [200, 2_000, bytes.len()][random(3)];
            bytes[random(near)] = random(256) as u8;
        }
        bytes.truncate(bytes.len() - random(2) * random(1_000));
        let Some(processes) = unbundle(&bytes) else {
            continue;
        };
        if let Ok(recording) = Recording::read(&processes) {
            let window = ALL;
            let _ = rewind(
                &recording,
                &Options {
                    fix: true,
                    late: None,
                    window,
                },
            );
        }
    }
}
