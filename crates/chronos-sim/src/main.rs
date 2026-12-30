//! Headless swarm: `--seed`, `--seeds`, `--replay`, `--minify`. `run()` stays the G3 oracle.
//!
//! Fail files are written here, not inside the Cluster. `--replay` verifies
//! digest, check, config, and extras. `--minify` delta-debugs extras + delivery
//! tokens. `--coverage` folds observed fault flags after a batch.
//! Spec: `docs/roadmap/P07-bug.md`, `docs/roadmap/P08-minify.md`, `docs/roadmap/P09-product.md`.

use std::env;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use chronos_protocol::Mutant;

use chronos_sim::rewind::{bundle, rewind, unbundle, Options, Recording};
use chronos_sim::{
    aggregate_coverage, digest_hex, fail_file_header, format_coverage_table, format_fail_file,
    format_min_schedule, format_planned_schedule, format_replay_line, minify, run_seed,
    run_seed_mutant_with, show_seed, verify_replay, Coverage, MinResult, MinifyOutcome, RunReport,
    Workload,
};

/// Main entrypoint for the `chronos-sim` CLI harness.
fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let live = match args.first().map(String::as_str) {
        Some("--rewind") => Some(rewind_cmd(&args[1..])),
        Some("--pack") => Some(pack_cmd(&args[1..])),
        _ => None,
    };
    if let Some(result) = live {
        return result.unwrap_or_else(|e| {
            let _ = writeln!(io::stderr(), "{e}");
            ExitCode::from(2)
        });
    }
    match parse_args(args) {
        Ok(cmd) => run_cmd(cmd),
        Err(msg) => {
            let _ = writeln!(io::stderr(), "{msg}");
            let _ = writeln!(io::stderr(), "{USAGE}");
            ExitCode::from(2)
        }
    }
}

/// The recordings in `dir`, one for each process. A process may have written several files.
fn read_recordings(dir: &Path) -> io::Result<Vec<Vec<u8>>> {
    let mut paths = fs::read_dir(dir)?
        .map(|file| Ok(file?.path()))
        .collect::<io::Result<Vec<_>>>()?;
    // Not the file that `--pack` made, if it was put here.
    paths.retain(|path| {
        let name = path.file_name().and_then(|name| name.to_str());
        name.is_some_and(|name| name.starts_with("node"))
    });
    paths.sort();
    let mut processes: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    for path in paths {
        let bytes = fs::read(&path)?;
        let process = path.with_extension("");
        match processes.last_mut().filter(|(name, _)| *name == process) {
            Some((_, all)) => all.extend(bytes),
            None => processes.push((process, bytes)),
        }
    }
    Ok(processes.into_iter().map(|(_, bytes)| bytes).collect())
}

fn pack_cmd(args: &[String]) -> Result<ExitCode, String> {
    let [dir, file] = args else {
        return Err(USAGE.into());
    };
    let processes = read_recordings(Path::new(dir)).map_err(|e| format!("{dir}: {e}"))?;
    fs::write(file, bundle(&processes)).map_err(|e| format!("{file}: {e}"))?;
    Ok(ExitCode::SUCCESS)
}

/// Exit code 0: the code does what it did then. 1: it does something else, or an answer was wrong.
fn rewind_cmd(args: &[String]) -> Result<ExitCode, String> {
    let (path, args) = args.split_first().ok_or(USAGE)?;
    let mut options = Options::default();
    let (mut late, mut by, mut from, mut to, mut json) = (None, None, None, None, false);
    let mut args = args.iter().cloned();
    while let Some(arg) = args.next() {
        let slot = match arg.as_str() {
            "--fix" => {
                options.fix = true;
                continue;
            }
            "--json" => {
                json = true;
                continue;
            }
            "--late" => &mut late,
            "--by" => &mut by,
            "--from" => &mut from,
            "--to" => &mut to,
            _ => return Err(format!("unknown argument: {arg}\n{USAGE}")),
        };
        *slot = Some(parse_u64(&next(&mut args, &arg)?, &arg)?);
    }
    options.late = match (late, by) {
        (Some(step), Some(ms)) => Some((step as usize, ms.saturating_mul(1000))),
        (None, None) => None,
        _ => return Err("--late and --by belong together".into()),
    };
    if from.is_some() || to.is_some() {
        let us = |ms: Option<u64>, or: u64| ms.map_or(or, |ms| ms.saturating_mul(1000));
        options.window = Some((us(from, 0), us(to, u64::MAX)));
    }

    let failed = |e: io::Error| format!("{path}: {e}");
    let is_dir = Path::new(path).is_dir();
    let file = if path == "-" {
        let mut bytes = Vec::new();
        io::Read::read_to_end(&mut io::stdin(), &mut bytes).map_err(failed)?;
        bytes
    } else if is_dir {
        bundle(&read_recordings(Path::new(path)).map_err(failed)?)
    } else {
        fs::read(path).map_err(failed)?
    };
    let processes = unbundle(&file).ok_or("this is not a file made by --pack")?;
    let recording = Recording::read(&processes)?;
    if recording.bug().is_some() && !options.fix && !cfg!(feature = "mutants") {
        return Err("a bug was planted in this cluster: build with --features mutants".into());
    }
    let outcome = rewind(&recording, &options)?;
    if json {
        println!("{}", outcome.json(&recording, &options));
    } else {
        println!(
            "{} processes, {} steps, {:.1} s, {:.2} MB, bug: {}",
            recording.processes(),
            recording.len(),
            recording.end() as f64 / 1e6,
            file.len() as f64 / 1e6,
            recording.bug().unwrap_or("none"),
        );
        if let Some(gap) = &recording.gap {
            println!("cut short: {gap}");
        }
        outcome.told.iter().for_each(|told| println!("{told}"));
        println!("{} steps are the same as they were", outcome.same);
        if let Some(told) = &outcome.changed {
            println!("the first that differs:\n{told}");
        }
        if outcome.unjudged {
            println!("answers were not judged: the data is older than the recording");
        }
        println!("{} wrong answers", outcome.wrong.len());
        for (at, what) in outcome.wrong.iter().take(5) {
            println!("  at {:.3} ms: {what}", *at as f64 / 1e3);
        }
    }
    let as_it_was = outcome.changed.is_none() && outcome.wrong.is_empty();
    Ok(ExitCode::from(u8::from(!as_it_was)))
}

const USAGE: &str = "\
chronos-sim --seed <u64> [--out <dir>]
chronos-sim --seeds <n> [--start <u64>] [--out <dir>] [--coverage]
chronos-sim --mutant <name> --seeds <n> [--start <u64>] [--ops <n<=40>] [--keys <1..=8>] [--horizon-ms <n>]   (needs --features mutants)
chronos-sim --timeline --seed <u64> [--mutant <name>]   (JSON of one run, for the page in web/)
chronos-sim --rewind <dir|file|-> [--fix] [--late <step> --by <ms>] [--from <ms> --to <ms>] [--json]   (a recording of a live cluster)
chronos-sim --pack <dir> <file>   (one file of a directory of recordings, for the page in web/)
chronos-sim --replay <file>
chronos-sim --minify --seed <u64> [--out <dir>]

P7 replay prints REPRODUCED / CLEAN / DID_NOT_REPRODUCE / MISMATCH (exit 2 on mismatch).
P8 minify prints MINIFIED (exit 1, including capped) / MINIFY CLEAN (exit 0). MINIFY MISMATCH (exit 2) is only a full-schedule miss.
P9: any CheckFail (including abort) exits 1 on --seed/--seeds. PR swarm N=32 --start 1; nightly N=1000. 10k is a stretch goal.";

enum Cmd {
    One {
        seed: u64,
        out: PathBuf,
    },
    Batch {
        start: u64,
        count: u64,
        out: PathBuf,
        coverage: bool,
    },
    Mutant {
        mutant: Mutant,
        start: u64,
        count: u64,
        workload: Workload,
    },
    Timeline {
        seed: u64,
        mutant: Option<Mutant>,
    },
    Replay {
        path: PathBuf,
    },
    Minify {
        seed: u64,
        out: PathBuf,
    },
}

/// Parses command-line arguments into a structured `Cmd` configuration.
fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Cmd, String> {
    let mut seed = None;
    let mut seeds = None;
    let mut start = 0u64;
    let mut replay = None;
    let mut minify_mode = false;
    let mut coverage = false;
    let mut timeline = false;
    let mut mutant = None;
    let mut workload = Workload::default();
    let mut out = PathBuf::from(".");
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--seed" => {
                seed = Some(parse_u64(&next(&mut it, "--seed")?, "--seed")?);
            }
            "--seeds" => {
                seeds = Some(parse_u64(&next(&mut it, "--seeds")?, "--seeds")?);
            }
            "--start" => {
                start = parse_u64(&next(&mut it, "--start")?, "--start")?;
            }
            "--replay" => {
                replay = Some(PathBuf::from(next(&mut it, "--replay")?));
            }
            "--minify" => {
                minify_mode = true;
            }
            "--coverage" => {
                coverage = true;
            }
            "--timeline" => {
                timeline = true;
            }
            "--mutant" => {
                let name = next(&mut it, "--mutant")?;
                mutant = Some(Mutant::from_name(&name).ok_or_else(|| {
                    format!(
                        "unknown mutant {name}; one of {:?}",
                        Mutant::ALL.map(Mutant::name)
                    )
                })?);
            }
            "--ops" => {
                let n = parse_u64(&next(&mut it, "--ops")?, "--ops")?;
                if n == 0 || n > 40 {
                    return Err("--ops must be 1..=40 (64-op linearizability cap)".into());
                }
                workload.ops = Some(n as usize);
            }
            "--keys" => {
                let n = parse_u64(&next(&mut it, "--keys")?, "--keys")?;
                if n == 0 || n > 8 {
                    return Err("--keys must be 1..=8".into());
                }
                workload.keys = n as usize;
            }
            "--horizon-ms" => {
                let ms = parse_u64(&next(&mut it, "--horizon-ms")?, "--horizon-ms")?;
                if ms < 500 {
                    return Err("--horizon-ms must be >= 500".into());
                }
                workload.horizon_ns = Some(ms.saturating_mul(1_000_000));
            }
            "--out" => {
                out = PathBuf::from(next(&mut it, "--out")?);
            }
            "-h" | "--help" => return Err("usage".into()),
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if mutant.is_some() && !cfg!(feature = "mutants") {
        return Err("--mutant requires building with --features mutants".into());
    }
    if timeline {
        let extra = seeds.is_some() || replay.is_some() || coverage || minify_mode;
        return match seed {
            Some(seed) if !extra && workload == Workload::default() => {
                Ok(Cmd::Timeline { seed, mutant })
            }
            _ => Err("--timeline takes only --seed and --mutant".into()),
        };
    }
    if let Some(mutant) = mutant {
        let count = seeds.ok_or_else(|| "--mutant requires --seeds".to_string())?;
        if count == 0 || seed.is_some() || replay.is_some() || coverage || minify_mode {
            return Err("--mutant takes only --seeds (>0) and --start".into());
        }
        return Ok(Cmd::Mutant {
            mutant,
            start,
            count,
            workload,
        });
    }
    if workload != Workload::default() {
        return Err("--ops, --keys and --horizon-ms only apply with --mutant".into());
    }
    if coverage && seeds.is_none() {
        return Err("--coverage requires --seeds".into());
    }
    if minify_mode {
        if seeds.is_some() || replay.is_some() || coverage {
            return Err("--minify cannot be combined with --seeds, --replay, or --coverage".into());
        }
        let seed = seed.ok_or_else(|| "--minify requires --seed".to_string())?;
        return Ok(Cmd::Minify { seed, out });
    }
    let n_modes = u8::from(seed.is_some()) + u8::from(seeds.is_some()) + u8::from(replay.is_some());
    if n_modes != 1 {
        return Err("exactly one of --seed, --seeds, --replay is required".into());
    }
    if let Some(seed) = seed {
        return Ok(Cmd::One { seed, out });
    }
    if let Some(count) = seeds {
        if count == 0 {
            return Err("--seeds must be greater than 0".into());
        }
        if start.checked_add(count - 1).is_none() {
            return Err("--start + --seeds overflows u64".into());
        }
        return Ok(Cmd::Batch {
            start,
            count,
            out,
            coverage,
        });
    }
    Ok(Cmd::Replay {
        path: replay.ok_or_else(|| "replay path missing".to_string())?,
    })
}

/// Helper to extract the next argument value from the iterator, returning an error if missing.
fn next(it: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    it.next().ok_or_else(|| format!("{flag} requires a value"))
}

/// Parses a string into a `u64`, with context-aware error formatting.
fn parse_u64(s: &str, flag: &str) -> Result<u64, String> {
    s.parse()
        .map_err(|_| format!("{flag}: expected u64, got {s}"))
}

/// Executes the requested simulation command (One, Batch, Replay, or Minify).
fn run_cmd(cmd: Cmd) -> ExitCode {
    match cmd {
        Cmd::One { seed, out } => {
            let report = run_seed(seed);
            print_report(&report);
            if let Err(e) = maybe_dump(&out, &report) {
                let _ = writeln!(io::stderr(), "{e}");
                return ExitCode::from(2);
            }
            if report.check.is_some() {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            }
        }
        Cmd::Batch {
            start,
            count,
            out,
            coverage,
        } => {
            let mut failed = 0u64;
            let mut counters: Vec<Coverage> = Vec::new();
            for i in 0..count {
                let seed = start.saturating_add(i);
                let report = run_seed(seed);
                print_report(&report);
                if coverage {
                    counters.push(report.counters.clone());
                }
                if let Err(e) = maybe_dump(&out, &report) {
                    let _ = writeln!(io::stderr(), "{e}");
                    return ExitCode::from(2);
                }
                if report.check.is_some() {
                    failed = failed.saturating_add(1);
                }
            }
            if coverage {
                print!("{}", format_coverage_table(&aggregate_coverage(&counters)));
            }
            if failed > 0 {
                let _ = writeln!(io::stderr(), "{failed}/{count} seeds failed");
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            }
        }
        Cmd::Mutant {
            mutant,
            start,
            count,
            workload,
        } => {
            let mut detected = 0u64;
            let mut first = None;
            let mut checks: Vec<String> = Vec::new();
            for i in 0..count {
                let seed = start.saturating_add(i);
                if let Some(fail) = run_seed_mutant_with(seed, mutant, &workload).check {
                    detected += 1;
                    first.get_or_insert(seed);
                    let name = format!("{:?}", fail.check);
                    if !checks.contains(&name) {
                        checks.push(name);
                    }
                }
            }
            checks.sort();
            println!(
                "mutant={} ops={} keys={} horizon_ms={} seeds={count} start={start} detected={detected} first_seed={} checks={}",
                mutant.name(),
                workload.ops.map_or_else(|| "default".to_string(), |n| n.to_string()),
                if workload.keys == 0 { "default".to_string() } else { workload.keys.to_string() },
                workload.horizon_ns.map_or_else(|| "default".to_string(), |n| (n / 1_000_000).to_string()),
                first.map_or_else(|| "none".to_string(), |s| s.to_string()),
                checks.join("|"),
            );
            if detected > 0 {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Cmd::Timeline { seed, mutant } => {
            let (clean, json) = show_seed(seed, mutant);
            println!("{json}");
            ExitCode::from(u8::from(!clean))
        }
        Cmd::Replay { path } => {
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(e) => {
                    let _ = writeln!(io::stderr(), "read {}: {e}", path.display());
                    return ExitCode::from(2);
                }
            };
            let Some(header) = fail_file_header(&bytes) else {
                let _ = writeln!(io::stderr(), "not a chronos-fail file: {}", path.display());
                return ExitCode::from(2);
            };
            let report = run_seed(header.seed);
            let verdict = verify_replay(&header, &report);
            println!("{}", format_replay_line(verdict, &header, &report));
            ExitCode::from(verdict.exit_code())
        }
        Cmd::Minify { seed, out } => {
            let outcome = minify(seed);
            match &outcome {
                MinifyOutcome::Clean => {
                    println!("MINIFY CLEAN seed={seed}");
                    ExitCode::SUCCESS
                }
                MinifyOutcome::Abort { check } => {
                    let _ = writeln!(
                        io::stderr(),
                        "MINIFY ABORT seed={seed} check={}",
                        check.as_label()
                    );
                    ExitCode::from(2)
                }
                MinifyOutcome::HarnessMismatch => {
                    let _ = writeln!(
                        io::stderr(),
                        "MINIFY MISMATCH seed={seed} full schedule did not reproduce"
                    );
                    ExitCode::from(2)
                }
                MinifyOutcome::Minified(result) => {
                    println!(
                        "MINIFIED seed={} check={} atoms={}->{} extras={}->{} rounds={} capped={}",
                        result.seed,
                        result.check.as_label(),
                        result.atoms_before,
                        result.atoms_after,
                        result.extras_before,
                        result.extras_after,
                        result.rounds,
                        u8::from(result.capped)
                    );
                    if let Err(e) = write_min_schedule(&out, result) {
                        let _ = writeln!(io::stderr(), "{e}");
                        return ExitCode::from(2);
                    }
                    ExitCode::from(1)
                }
            }
        }
    }
}

/// Prints a concise, single-line summary of a run report to standard output.
fn print_report(report: &RunReport) {
    let digest = digest_hex(&report.digest);
    let c = &report.counters;
    match &report.check {
        Some(fail) => {
            let kind = if fail.check.is_abort() {
                "ABORT"
            } else {
                "FAIL"
            };
            println!(
                "{kind} seed={} digest={digest} check={} detail={} profile={} n={}",
                report.seed,
                fail.check.as_label(),
                fail.detail.replace(['\n', '\r'], " "),
                report.profile.as_str(),
                report.cfg.n
            );
        }
        None => {
            println!(
                "ok seed={} digest={digest} profile={} n={} crash={} partition={} fsync_err={} drop={} dup={} buggify={}",
                report.seed,
                report.profile.as_str(),
                c.n,
                u8::from(c.crash),
                u8::from(c.partition),
                u8::from(c.fsync_err),
                u8::from(c.drop),
                u8::from(c.dup),
                u8::from(c.buggify)
            );
        }
    }
}

/// Dumps the failure trace and planned schedule to disk if the run failed.
fn maybe_dump(out: &Path, report: &RunReport) -> io::Result<()> {
    if report.check.is_none() {
        return Ok(());
    }
    if !out.as_os_str().is_empty() && out != Path::new(".") && !out.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("--out {} does not exist", out.display()),
        ));
    }
    let path = out.join(format!("fail-{}.trace", report.seed));
    let planned = out.join(format!("fail-{}.planned", report.seed));
    let trace_bytes = format_fail_file(report);
    let planned_bytes = format_planned_schedule(&report.extras);
    fs::write(&path, &trace_bytes)?;
    if let Err(e) = fs::write(&planned, &planned_bytes) {
        let _ = fs::remove_file(&path);
        return Err(e);
    }
    println!("wrote {}", path.display());
    println!("wrote {}", planned.display());
    Ok(())
}

/// Writes the minimized schedule result to the output directory.
fn write_min_schedule(out: &Path, result: &MinResult) -> io::Result<()> {
    if !out.as_os_str().is_empty() && out != Path::new(".") && !out.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("--out {} does not exist", out.display()),
        ));
    }
    let path = out.join(format!("fail-{}.min", result.seed));
    fs::write(&path, format_min_schedule(result))?;
    println!("wrote {}", path.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_seed() {
        let cmd = parse_args(["--seed".into(), "42".into()]).unwrap();
        match cmd {
            Cmd::One { seed, out } => {
                assert_eq!(seed, 42);
                assert_eq!(out, PathBuf::from("."));
            }
            _ => panic!("expected One"),
        }
    }

    #[test]
    fn parse_seeds_start_out() {
        let cmd = parse_args([
            "--seeds".into(),
            "50".into(),
            "--start".into(),
            "10".into(),
            "--out".into(),
            "traces".into(),
        ])
        .unwrap();
        match cmd {
            Cmd::Batch {
                start,
                count,
                out,
                coverage,
            } => {
                assert_eq!(start, 10);
                assert_eq!(count, 50);
                assert_eq!(out, PathBuf::from("traces"));
                assert!(!coverage);
            }
            _ => panic!("expected Batch"),
        }
    }

    #[test]
    fn parse_seeds_coverage() {
        let cmd = parse_args([
            "--seeds".into(),
            "32".into(),
            "--start".into(),
            "1".into(),
            "--coverage".into(),
        ])
        .unwrap();
        match cmd {
            Cmd::Batch {
                start,
                count,
                coverage,
                ..
            } => {
                assert_eq!(start, 1);
                assert_eq!(count, 32);
                assert!(coverage);
            }
            _ => panic!("expected Batch"),
        }
    }

    #[test]
    fn parse_coverage_requires_seeds() {
        assert!(parse_args(["--coverage".into()]).is_err());
        assert!(parse_args(["--seed".into(), "1".into(), "--coverage".into()]).is_err());
    }

    #[test]
    fn parse_timeline_takes_only_a_seed_and_a_mutant() {
        let parse = |args: &str| parse_args(args.split(' ').map(String::from));
        assert!(matches!(
            parse("--timeline --seed 7"),
            Ok(Cmd::Timeline {
                seed: 7,
                mutant: None
            })
        ));
        let planted = parse("--timeline --seed 7 --mutant get-from-memory");
        assert_eq!(planted.is_ok(), cfg!(feature = "mutants"));
        assert!(parse("--timeline").is_err());
        assert!(parse("--timeline --seeds 7").is_err());
        assert!(parse("--timeline --seed 7 --coverage").is_err());
        assert!(parse("--timeline --seed 7 --ops 9").is_err());
    }

    #[test]
    fn parse_replay() {
        let cmd = parse_args(["--replay".into(), "fail-7.trace".into()]).unwrap();
        match cmd {
            Cmd::Replay { path, .. } => assert_eq!(path, PathBuf::from("fail-7.trace")),
            _ => panic!("expected Replay"),
        }
    }

    #[test]
    fn parse_rejects_two_modes() {
        assert!(parse_args(["--seed".into(), "1".into(), "--seeds".into(), "2".into()]).is_err());
    }

    #[test]
    fn parse_rejects_empty() {
        assert!(parse_args(Vec::<String>::new()).is_err());
    }

    #[test]
    fn parse_rejects_zero_seeds() {
        assert!(parse_args(["--seeds".into(), "0".into()]).is_err());
    }

    #[test]
    fn parse_rejects_seed_range_overflow() {
        assert!(parse_args([
            "--seeds".into(),
            "2".into(),
            "--start".into(),
            u64::MAX.to_string(),
        ])
        .is_err());
    }

    #[test]
    fn parse_minify_seed() {
        let cmd = parse_args(["--minify".into(), "--seed".into(), "7".into()]).unwrap();
        match cmd {
            Cmd::Minify { seed, out } => {
                assert_eq!(seed, 7);
                assert_eq!(out, PathBuf::from("."));
            }
            _ => panic!("expected Minify"),
        }
    }

    #[test]
    fn parse_minify_requires_seed() {
        assert!(parse_args(["--minify".into()]).is_err());
    }

    #[test]
    fn parse_rejects_minify_with_replay() {
        assert!(parse_args([
            "--minify".into(),
            "--seed".into(),
            "1".into(),
            "--replay".into(),
            "fail.trace".into(),
        ])
        .is_err());
    }

    #[test]
    fn parse_rejects_minify_with_coverage() {
        assert!(parse_args([
            "--minify".into(),
            "--seed".into(),
            "1".into(),
            "--coverage".into(),
        ])
        .is_err());
    }
}
