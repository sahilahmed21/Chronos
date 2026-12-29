//! ADR-0002: the default build is byte-identical to pre-feature behavior, and
//! (with `--features mutants`) each deliberate bug is caught by the checkers.

use chronos_sim::{digest_hex, run_seed, show_seed};

/// Seed 1 without the `mutants` feature. Changes whenever the swarm plan does (last: plan v6,
/// 2026-12-23, hints); it must be the same with and without the feature.
const SEED1_DIGEST: &str = "c1a6a214317edac53aa55f48fdfd9998bb14a94ef1e64a3b71566e57e955466b";

#[test]
fn seed_1_digest_is_unchanged_by_the_mutants_feature() {
    let r = run_seed(1);
    assert!(r.check.is_none());
    assert_eq!(digest_hex(&r.digest), SEED1_DIGEST);
}

#[test]
fn recording_a_timeline_changes_nothing() {
    for seed in 0..100 {
        let r = run_seed(seed);
        let (clean, json) = show_seed(seed, None);
        assert_eq!(clean, r.check.is_none());
        let digest = format!(r#""digest":"{}""#, digest_hex(&r.digest));
        assert!(json.contains(&digest), "seed {seed}");
    }
}

#[cfg(not(feature = "mutants"))]
#[test]
#[should_panic(expected = "mutants")]
fn selecting_a_mutant_without_the_feature_panics() {
    let mut n = chronos_protocol::Node::new(chronos_protocol::NodeId(0), Vec::new());
    n.set_mutant(Some(chronos_protocol::Mutant::CommitOldTerm));
}

#[cfg(feature = "mutants")]
mod with_mutants {
    use chronos_protocol::Mutant;
    use chronos_sim::{run_seed, run_seed_mutant, show_seed, CheckName};

    fn first_detection(m: Mutant, seeds: u64) -> Option<(u64, CheckName)> {
        (1..=seeds).find_map(|s| run_seed_mutant(s, m).check.map(|c| (s, c.check)))
    }

    #[test]
    fn clean_swarm_stays_clean_with_the_feature_compiled_in() {
        for s in 1..=300 {
            assert!(run_seed(s).check.is_none(), "seed {s}");
        }
    }

    #[test]
    fn mutant_names_round_trip() {
        for m in Mutant::ALL {
            assert_eq!(Mutant::from_name(m.name()), Some(m));
        }
    }

    #[test]
    fn ack_before_fsync_is_caught_as_persist_before_ack() {
        let (_, check) = first_detection(Mutant::AckBeforeFsync, 200).expect("undetected");
        assert_eq!(check, CheckName::PersistBeforeAck);
    }

    /// First detection seeds for each check, measured on 2026-12-23. See README.
    #[test]
    fn pinned_first_detection_seeds_still_fail_with_the_expected_check() {
        let pinned = [
            (Mutant::SkipVotePersist, 0, CheckName::PersistBeforeSend),
            (Mutant::CommitOldTerm, 23, CheckName::CurrentTermCommit),
            (Mutant::GetFromMemory, 136, CheckName::Linearizability),
            (Mutant::ReadWithoutRound, 881, CheckName::Linearizability),
            (Mutant::ReadBeforeNoop, 111, CheckName::Linearizability),
            // A base built from wrong sessions is caught earlier than a wrong answer.
            (Mutant::DropIdempotency, 1, CheckName::BaseMismatch),
            (Mutant::DropIdempotency, 13, CheckName::Linearizability),
            (Mutant::WindowLost, 1, CheckName::BaseMismatch),
            (Mutant::WindowLost, 13, CheckName::Linearizability),
            (Mutant::EvictedSessionIsNew, 29, CheckName::BaseMismatch),
            (
                Mutant::EvictedSessionIsNew,
                1510,
                CheckName::Linearizability,
            ),
            (Mutant::AckBeforeFsync, 0, CheckName::PersistBeforeAck),
            (Mutant::NoLeaderNoop, 14, CheckName::Linearizability),
            (Mutant::CutBeforeSync, 1, CheckName::BaseNotDurable),
            (Mutant::CutBeforeSync, 6, CheckName::BaseMismatch),
            (Mutant::AdoptUnchecked, 3, CheckName::BaseMismatch),
            (Mutant::CampaignWithoutBase, 6, CheckName::Liveness),
            (Mutant::TrustHint, 8, CheckName::Linearizability),
            (Mutant::StaleDurableIndex, 14, CheckName::PersistBeforeAck),
            (
                Mutant::StaleDurableIndex,
                37465,
                CheckName::CommitNotDurable,
            ),
            (Mutant::RestampOldAck, 9, CheckName::PersistBeforeAck),
            (Mutant::StaleWaiters, 3091, CheckName::Linearizability),
            (Mutant::StaleWaiters, 4423, CheckName::Liveness),
            (Mutant::AckUnsavedTerm, 6, CheckName::PersistBeforeAck),
            (Mutant::IgnoreIoError, 0, CheckName::PersistBeforeSend),
            (Mutant::IgnoreIoError, 1, CheckName::BaseNotDurable),
            (Mutant::IgnoreIoError, 11, CheckName::PersistBeforeAck),
            (Mutant::IgnoreIoError, 44, CheckName::CommitNotDurable),
        ];
        for m in Mutant::ALL {
            assert!(pinned.iter().any(|p| p.0 == m), "{} has no seed", m.name());
        }
        for (m, seed, want) in pinned {
            let got = run_seed_mutant(seed, m).check.map(|c| c.check);
            assert_eq!(got, Some(want), "{} seed {seed}", m.name());
            // The page can always point at the answer that was wrong.
            let (_, json) = show_seed(seed, Some(m));
            let blames = !json.contains(r#""op":null}"#);
            assert_eq!(blames, want == CheckName::Linearizability, "{}", m.name());
        }
    }
}
