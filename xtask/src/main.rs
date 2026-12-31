//! `cargo xtask`: the single entry point for format, lint, test and policy
//! checks (task-01). CI runs the same commands; see `docs/build/ci.md`.
#![forbid(unsafe_code)]

mod deps;
mod tools;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "xtask",
    about = "TupleSky workspace automation",
    disable_help_subcommand = true
)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Format Rust (rustfmt) and Go (gofmt) sources; `--check` only verifies.
    Fmt {
        #[arg(long)]
        check: bool,
    },
    /// Clippy with warnings denied, plus `go vet`.
    Lint,
    /// Run the Rust test suites (nextest when installed) and Go tests; the
    /// two simulators and the capped-`Sync` progress test in the `checked` profile.
    Test {
        /// Also build release artifacts; used by scheduled/manual full runs.
        #[arg(long)]
        extended: bool,
    },
    /// Dependency policy: exact pins, roles, test-only isolation, sources, cargo-deny.
    CheckDeps {
        /// Skip `cargo deny check advisories` (needs network access).
        #[arg(long)]
        offline: bool,
    },
    /// Verify pinned tool versions from tools/manifest.toml; `--install` first installs them.
    CheckTools {
        #[arg(long)]
        install: bool,
        /// Ignore npm tools (mermaid-cli), which only the documentation job needs.
        #[arg(long)]
        skip_npm: bool,
        /// Check the model checkers (`group = "models"`, task-d134) instead
        /// of the other tools.
        #[arg(long, conflicts_with = "proofs")]
        models: bool,
        /// Check the proof tools (`group = "proofs"`, task-d137) instead
        /// of the other tools.
        #[arg(long)]
        proofs: bool,
        /// Check Kani (`group = "kani"`, task-d136) instead of the other
        /// tools.
        #[arg(long, conflicts_with_all = ["models", "proofs"])]
        kani: bool,
    },
    /// Markdown link, task-graph and Mermaid checks; `--render` renders every diagram.
    CheckDocs {
        #[arg(long)]
        render: bool,
    },
    /// Unit tests for the CI classifier, gate and documentation checker.
    CheckCi,
    /// `cargo check` the workspace with the declared minimum supported Rust version.
    Msrv,
    /// Run the loom model checks (`--cfg loom`) for local concurrency boundaries.
    Loom,
    /// Replay the committed fixture and the experiment workload on every
    /// state engine and compare the logical results (no cost is reported).
    StoreDifferential {
        /// Directory run roots are allocated under.
        #[arg(long, default_value = "target/experiments")]
        experiment_dir: String,
    },
    /// Measure one state engine under the experiment workload.
    StoreBench {
        /// Engine: model, redb or fjall.
        #[arg(long, default_value = "redb")]
        engine: String,
        /// Measured operations.
        #[arg(long, default_value_t = 2000)]
        measured_ops: u32,
        /// Scheduled inter-arrival time in nanoseconds; 0 is a closed loop.
        #[arg(long, default_value_t = 0)]
        arrival_ns: u64,
        /// Directory run roots are allocated under.
        #[arg(long, default_value = "target/experiments")]
        experiment_dir: String,
    },
    /// Paired, order-alternated comparison of state engines. Semantics are
    /// checked first; a difference disqualifies the cost figures.
    StoreCompare {
        /// Comma-separated engines.
        #[arg(long, default_value = "redb,fjall")]
        engines: String,
        /// Repetitions per engine.
        #[arg(long, default_value_t = 5)]
        repetitions: u32,
        /// Measured operations per trial.
        #[arg(long, default_value_t = 2000)]
        measured_ops: u32,
        /// Directory run roots are allocated under.
        #[arg(long, default_value = "target/experiments")]
        experiment_dir: String,
    },
    /// Everything a pull request runs: fmt --check, lint, check-deps, test, check-docs, check-ci.
    Ci,
}

fn main() {
    if let Err(err) = run_cli() {
        eprintln!("error: {err:#}");
        std::process::exit(1);
    }
}

fn run_cli() -> Result<()> {
    let cli = Cli::parse();
    let root = workspace_root()?;
    match cli.command {
        Cmd::Fmt { check } => fmt(&root, check),
        Cmd::Lint => lint(&root),
        Cmd::Test { extended } => test(&root, extended),
        Cmd::CheckDeps { offline } => deps::check(&root, offline),
        Cmd::CheckTools {
            install,
            skip_npm,
            models,
            proofs,
            kani,
        } => {
            let group = match (models, proofs, kani) {
                (true, _, _) => Some("models"),
                (_, true, _) => Some("proofs"),
                (_, _, true) => Some("kani"),
                _ => None,
            };
            tools::check(&root, install, skip_npm, group)
        }
        Cmd::CheckDocs { render } => check_docs(&root, render),
        Cmd::CheckCi => check_ci(&root),
        Cmd::Msrv => msrv(&root),
        Cmd::Loom => loom(&root),
        Cmd::StoreDifferential { experiment_dir } => {
            store_experiment(&root, &["differential"], &experiment_dir, &[])
        }
        Cmd::StoreBench {
            engine,
            measured_ops,
            arrival_ns,
            experiment_dir,
        } => store_experiment(
            &root,
            &["bench", "--engine", &engine],
            &experiment_dir,
            &[
                ("--measured-ops", measured_ops.to_string()),
                ("--arrival-ns", arrival_ns.to_string()),
            ],
        ),
        Cmd::StoreCompare {
            engines,
            repetitions,
            measured_ops,
            experiment_dir,
        } => store_experiment(
            &root,
            &["compare", "--engines", &engines],
            &experiment_dir,
            &[
                ("--repetitions", repetitions.to_string()),
                ("--measured-ops", measured_ops.to_string()),
            ],
        ),
        Cmd::Ci => {
            fmt(&root, true)?;
            lint(&root)?;
            deps::check(&root, true)?;
            test(&root, false)?;
            check_docs(&root, false)?;
            check_ci(&root)
        }
    }
}

fn workspace_root() -> Result<PathBuf> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = manifest_dir
        .parent()
        .context("xtask has no parent directory")?
        .to_path_buf();
    if !root.join("Cargo.toml").is_file() {
        bail!("workspace root {} has no Cargo.toml", root.display());
    }
    Ok(root)
}

pub(crate) fn run(cwd: &Path, program: &str, args: &[&str]) -> Result<()> {
    eprintln!("$ {program} {}", args.join(" "));
    let status = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .status()
        .with_context(|| format!("failed to start {program}"))?;
    ensure_success(program, status)
}

pub(crate) fn output(cwd: &Path, program: &str, args: &[&str]) -> Result<String> {
    let out = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .output()
        .with_context(|| format!("failed to start {program}"))?;
    if !out.status.success() {
        bail!(
            "{program} {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    String::from_utf8(out.stdout).context("non-UTF-8 output")
}

fn ensure_success(program: &str, status: ExitStatus) -> Result<()> {
    if status.success() {
        Ok(())
    } else {
        bail!("{program} exited with {status}")
    }
}

pub(crate) fn has_program(program: &str, args: &[&str]) -> bool {
    Command::new(program)
        .args(args)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn go_dir(root: &Path) -> PathBuf {
    root.join("adapters").join("kine")
}

fn fmt(root: &Path, check: bool) -> Result<()> {
    let mut args = vec!["fmt", "--all"];
    if check {
        args.extend(["--", "--check"]);
    }
    run(root, "cargo", &args)?;
    let unformatted = output(&go_dir(root), "gofmt", &["-l", "."])?;
    if check {
        if !unformatted.trim().is_empty() {
            bail!("gofmt: unformatted Go files:\n{unformatted}");
        }
    } else {
        run(&go_dir(root), "gofmt", &["-w", "."])?;
    }
    Ok(())
}

fn lint(root: &Path) -> Result<()> {
    run(
        root,
        "cargo",
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--locked",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    run(
        root,
        "cargo",
        &["doc", "--workspace", "--no-deps", "--locked"],
    )?;
    run(&go_dir(root), "go", &["vet", "./..."])
}

/// The simulators that run in the checked profile (task-d132), each with its
/// package: task-d30's of the protocol, task-d184's of frame ballots and
/// task-d192's of the way from one to the other. Every test in each binary.
const CHECKED_SIMULATORS: [(&str, &str); 3] = [
    ("coord-consensus", "protocol_sim"),
    ("coord-consensus", "frame_sim"),
    ("coord-daemon", "switch_sim"),
];
/// The capped-`Sync` progress test: one test of `activation`.
const CHECKED_PROGRESS_PACKAGE: &str = "coord-consensus";
const CHECKED_PROGRESS_BINARY: &str = "activation";
const CHECKED_PROGRESS_TEST: &str =
    "a_leader_crash_right_after_a_capped_sync_is_followed_by_a_campaign_that_completes";

/// `cargo xtask test`. Four suites, the three simulators and the
/// capped-`Sync` progress test, run in the `checked` profile (task-d132): optimized, with `coord-core`'s and
/// `coord-consensus`'s debug assertions on. In the test profile they were
/// nearly all of a pull request's test time, and the frame simulator alone
/// was too slow for the arm64 job's 90 minutes. Every other test runs in
/// the test profile, as before. The first pass leaves out exactly what the
/// second runs (one filterset, negated), so each test runs once. A suite
/// renamed out of the filter still runs, in the first pass, and the second
/// pass then fails for want of it. Every pass runs even if an earlier one
/// fails.
fn test(root: &Path, extended: bool) -> Result<()> {
    let mut failed = Vec::new();
    if has_program("cargo", &["nextest", "--version"]) {
        let simulators = CHECKED_SIMULATORS
            .map(|(package, simulator)| format!("binary_id({package}::{simulator})"))
            .join(" or ");
        let checked = format!(
            "{simulators} or \
             (binary_id({CHECKED_PROGRESS_PACKAGE}::{CHECKED_PROGRESS_BINARY}) and test(={CHECKED_PROGRESS_TEST}))"
        );
        let unchecked = format!("not ({checked})");
        let nextest = |args: &[&str]| -> Result<()> {
            let mut all = vec!["nextest", "run", "--locked", "--no-fail-fast"];
            all.extend_from_slice(args);
            run(root, "cargo", &all)
        };
        note(&mut failed, nextest(&["--workspace", "-E", &unchecked]));
        // One invocation per suite, so each fails on its own if it matches
        // nothing.
        for (package, simulator) in CHECKED_SIMULATORS {
            note(
                &mut failed,
                nextest(&[
                    "--cargo-profile",
                    "checked",
                    "--no-tests=fail",
                    "-p",
                    package,
                    "--test",
                    simulator,
                ]),
            );
        }
        let progress = format!("test(={CHECKED_PROGRESS_TEST})");
        note(
            &mut failed,
            nextest(&[
                "--cargo-profile",
                "checked",
                "--no-tests=fail",
                "-p",
                CHECKED_PROGRESS_PACKAGE,
                "--test",
                CHECKED_PROGRESS_BINARY,
                "-E",
                &progress,
            ]),
        );
        // nextest does not run doctests.
        note(
            &mut failed,
            run(root, "cargo", &["test", "--workspace", "--locked", "--doc"]),
        );
    } else {
        eprintln!("cargo-nextest not installed (see tools/manifest.toml); using cargo test");
        cargo_test_split(root, &mut failed)?;
    }
    note(
        &mut failed,
        run(&go_dir(root), "go", &["test", "-count=1", "./..."]),
    );
    if !failed.is_empty() {
        bail!(
            "{} test pass(es) failed:\n{}",
            failed.len(),
            failed.join("\n")
        );
    }
    if extended {
        // Extended runs build the release profile as well. No long-running
        // qualification campaigns are registered yet; this command does not
        // pretend otherwise (design Section 12.4.1).
        run(
            root,
            "cargo",
            &["build", "--workspace", "--release", "--locked"],
        )?;
        eprintln!("extended: release build verified; no extended campaigns registered yet");
    }
    Ok(())
}

/// Record a failed pass and go on to the next.
fn note(failed: &mut Vec<String>, result: Result<()>) {
    if let Err(err) = result {
        eprintln!("error: {err:#}");
        failed.push(format!("{err:#}"));
    }
}

/// The `cargo test` fallback of `test`'s two passes. libtest can't leave
/// out a binary, so the first pass names the test targets of a package that has
/// a simulator one by one, from `cargo metadata`, all but the simulators.
fn cargo_test_split(root: &Path, failed: &mut Vec<String>) -> Result<()> {
    let base = ["test", "--locked", "--no-fail-fast"];
    let cargo = |args: &[&str]| -> Result<()> {
        let mut all = base.to_vec();
        all.extend_from_slice(args);
        run(root, "cargo", &all)
    };
    let split: BTreeSet<&str> = CHECKED_SIMULATORS.iter().map(|(p, _)| *p).collect();
    let mut rest = vec!["--workspace"];
    rest.extend(split.iter().flat_map(|package| ["--exclude", package]));
    note(failed, cargo(&rest));
    let metadata: serde_json::Value = serde_json::from_str(&output(
        root,
        "cargo",
        &["metadata", "--no-deps", "--format-version", "1", "--locked"],
    )?)
    .context("parsing cargo metadata")?;
    for name in split {
        let package = metadata["packages"]
            .as_array()
            .and_then(|ps| ps.iter().find(|p| p["name"] == name))
            .with_context(|| format!("no package {name} in cargo metadata"))?;
        let mut first = vec!["-p", name, "--lib", "--bins"];
        let mut has_progress = false;
        for target in package["targets"].as_array().into_iter().flatten() {
            let is_test = target["kind"]
                .as_array()
                .is_some_and(|ks| ks.iter().any(|k| k == "test"));
            let test = target["name"].as_str().unwrap_or_default();
            if is_test && !CHECKED_SIMULATORS.contains(&(name, test)) {
                has_progress |= test == CHECKED_PROGRESS_BINARY;
                first.extend(["--test", test]);
            }
        }
        if name == CHECKED_PROGRESS_PACKAGE {
            if !has_progress {
                bail!("{name} has no test target {CHECKED_PROGRESS_BINARY}");
            }
            first.extend(["--", "--skip", CHECKED_PROGRESS_TEST, "--exact"]);
        }
        note(failed, cargo(&first));
        note(failed, cargo(&["-p", name, "--doc"]));
    }
    for (package, simulator) in CHECKED_SIMULATORS {
        note(
            failed,
            cargo(&["--profile", "checked", "-p", package, "--test", simulator]),
        );
    }
    // `--exact` with a name that matches nothing runs no test and passes.
    let listed = output(
        root,
        "cargo",
        &[
            "test",
            "--locked",
            "--profile",
            "checked",
            "-p",
            CHECKED_PROGRESS_PACKAGE,
            "--test",
            CHECKED_PROGRESS_BINARY,
            "--",
            "--exact",
            CHECKED_PROGRESS_TEST,
            "--list",
        ],
    )?;
    if !listed
        .lines()
        .any(|l| l == format!("{CHECKED_PROGRESS_TEST}: test"))
    {
        bail!("{CHECKED_PROGRESS_BINARY} has no test {CHECKED_PROGRESS_TEST}");
    }
    note(
        failed,
        cargo(&[
            "--profile",
            "checked",
            "-p",
            CHECKED_PROGRESS_PACKAGE,
            "--test",
            CHECKED_PROGRESS_BINARY,
            "--",
            "--exact",
            CHECKED_PROGRESS_TEST,
        ]),
    );
    Ok(())
}

fn check_docs(root: &Path, render: bool) -> Result<()> {
    let script = root.join("scripts/ci/check_docs.py");
    let mut args = vec![script.to_str().context("non-UTF-8 path")?.to_owned()];
    if render {
        args.push("--render".to_owned());
        let mmdc = root.join("tools/mermaid/node_modules/.bin/mmdc");
        if mmdc.is_file() {
            args.push("--mmdc".to_owned());
            args.push(mmdc.to_str().context("non-UTF-8 path")?.to_owned());
        }
        let cfg = root.join("tools/mermaid/puppeteer-config.json");
        args.push("--puppeteer-config".to_owned());
        args.push(cfg.to_str().context("non-UTF-8 path")?.to_owned());
    }
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    run(root, "python3", &args)
}

fn check_ci(root: &Path) -> Result<()> {
    run(
        &root.join("scripts/ci"),
        "python3",
        &["-m", "unittest", "discover", "-s", ".", "-p", "test_*.py"],
    )
}

fn loom(root: &Path) -> Result<()> {
    eprintln!(
        "$ RUSTFLAGS=--cfg loom cargo test -p coord-storage --test loom_watch --release --locked"
    );
    let status = Command::new("cargo")
        .args([
            "test",
            "-p",
            "coord-storage",
            "--test",
            "loom_watch",
            "--release",
            "--locked",
        ])
        .env("RUSTFLAGS", "--cfg loom")
        .env("LOOM_MAX_PREEMPTIONS", "3")
        .current_dir(root)
        .status()
        .context("failed to start cargo")?;
    ensure_success("cargo", status)
}

/// Run the fresh local storage experiment (task-s04). The harness is
/// test-only, so it is never linked into a production artifact; this
/// command builds and runs it in release, because debug numbers are not
/// measurements. It is deliberately not part of `ci`: an experiment
/// records evidence, it does not gate a pull request.
fn store_experiment(
    root: &Path,
    subcommand: &[&str],
    experiment_dir: &str,
    options: &[(&str, String)],
) -> Result<()> {
    let mut args = vec![
        "run",
        "--locked",
        "--release",
        "-p",
        "coord-store-bench",
        "--bin",
        "store-experiment",
        "--",
        "--experiment-dir",
        experiment_dir,
    ];
    let mut tail: Vec<String> = Vec::new();
    for (flag, value) in options {
        tail.push((*flag).to_owned());
        tail.push(value.clone());
    }
    // The subcommand and its own flags come last.
    let mut owned: Vec<String> = subcommand.iter().map(|s| (*s).to_owned()).collect();
    owned.extend(tail);
    args.extend(owned.iter().map(String::as_str));
    run(root, "cargo", &args)
}

fn msrv(root: &Path) -> Result<()> {
    let manifest: toml::Value = toml::from_str(&std::fs::read_to_string(root.join("Cargo.toml"))?)?;
    let msrv = manifest
        .get("workspace")
        .and_then(|w| w.get("package"))
        .and_then(|p| p.get("rust-version"))
        .and_then(|v| v.as_str())
        .context("workspace.package.rust-version missing")?;
    let toolchain = if msrv.matches('.').count() == 1 {
        format!("{msrv}.0")
    } else {
        msrv.to_owned()
    };
    let plus = format!("+{toolchain}");
    if !has_program("cargo", &[&plus, "--version"]) {
        bail!(
            "toolchain {toolchain} is not installed; run `rustup toolchain install {toolchain} --profile minimal`"
        );
    }
    run(
        root,
        "cargo",
        &[&plus, "check", "--workspace", "--all-targets", "--locked"],
    )
}
