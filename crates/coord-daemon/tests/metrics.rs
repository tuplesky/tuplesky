//! task-61 acceptance: a scripted tail spike is attributed to the stage
//! that caused it; an unavailable metric is never zero; sync,
//! commit-return and backpressure stay distinct; labels are bounded by
//! construction and a rendered snapshot carries nothing secret; and
//! reading diagnostics cannot block anything.

use std::time::Duration;

use coord_daemon::metrics::{
    Answered, Cost, Cpu, Datagrams, Distribution, Durability, FastPath, FlushCauses, Flushes,
    Frontiers, Gate, HandOffs, Headroom, History, Interval, Jobs, JournalGroups, Lane, LaneReading,
    Latency, MAX_REPORTED_PATHS, MAX_REPORTED_SHARDS, Measure, MetricsSnapshot, Offers, OldestWait,
    Path, PipelineWaits, Plane, ProposalBytes, Reads, Recorder, Relay, Release,
    ReleaseDistributions, Resends, Scheduling, ShardIndex, ShardReading, Stage, StageReading,
    Table, Traffic, Unavailable, UnorderedPreAcceptances, Wait,
};
use coord_daemon::role::RoleSet;

fn roles(spec: &str) -> RoleSet {
    RoleSet::parse(spec).expect("a usable role set")
}

fn voter() -> RoleSet {
    roles("voter-frontend-observer")
}

/// The question an incident asks is *which stage*, and separate
/// per-stage accounting is what answers it.
#[test]
fn a_scripted_tail_spike_is_attributed_to_the_stage_that_caused_it() {
    let recorder = Recorder::new();
    let roles = voter();

    // A workload where every stage is exercised and exactly one of them
    // is slow. A single end-to-end latency would show "things got
    // slower" and say nothing about where.
    for _ in 0..100 {
        for stage in [
            Stage::Admission,
            Stage::ClientTransit,
            Stage::FanOut,
            Stage::Journal,
            Stage::Materialization,
        ] {
            recorder.entered(stage);
            recorder.completed(stage, Duration::from_micros(200));
        }
    }
    // The spike: the journal, once, badly.
    recorder.entered(Stage::Journal);
    recorder.completed(Stage::Journal, Duration::from_millis(900));

    let stages = recorder.snapshot_stages(&roles);
    let peak = |stage: Stage| {
        let reading = stages.iter().find(|r| r.stage == stage).expect("a reading");
        *reading
            .metrics
            .observed()
            .expect("this role has the stage")
            .latency
            .peak()
            .observed()
            .expect("samples")
    };

    assert!(
        peak(Stage::Journal) >= Duration::from_millis(900),
        "the spike was not attributed to the journal"
    );
    for quiet in [
        Stage::Admission,
        Stage::ClientTransit,
        Stage::FanOut,
        Stage::Materialization,
    ] {
        assert!(
            peak(quiet) < Duration::from_millis(10),
            "{} absorbed a spike that was the journal's",
            quiet.name()
        );
    }

    // And the mean does not hide it: the maximum is reported alongside,
    // because an average over a hundred fast operations buries the one
    // that mattered.
    let journal = stages
        .iter()
        .find(|r| r.stage == Stage::Journal)
        .and_then(|r| r.metrics.observed())
        .expect("a journal reading");
    let mean = *journal.latency.measure().observed().expect("samples");
    assert!(
        mean < peak(Stage::Journal) / 4,
        "the mean and the peak are indistinguishable, so the tail is hidden"
    );
}

/// Absence is a fact, and the reason distinguishes cases an operator
/// would respond to differently. None of them is zero.
#[test]
fn an_unavailable_metric_is_never_reported_as_zero() {
    // A stage nothing has passed through: the counts are honestly zero,
    // but the latency has no samples and says so. A zero latency would
    // read as "instantaneous", which is the opposite of "untested".
    let empty = Latency::default();
    assert_eq!(
        empty.measure(),
        Measure::Unavailable(Unavailable::NoSamples)
    );
    assert_eq!(empty.peak(), Measure::Unavailable(Unavailable::NoSamples));
    assert!(!empty.measure().is_observed());

    // A role that does not have the stage at all. A frontend-only node
    // casts no vote, so its consensus stages are not slow, missing or
    // healthy -- they do not exist.
    let recorder = Recorder::new();
    let frontend = roles("frontend");
    let stages = recorder.snapshot_stages(&frontend);
    for consensus in [
        Stage::FanOut,
        Stage::DependencyClosure,
        Stage::EvidenceLearning,
        Stage::Recovery,
    ] {
        let reading = stages
            .iter()
            .find(|r| r.stage == consensus)
            .expect("every stage is reported");
        assert_eq!(
            reading.metrics.why(),
            Some(Unavailable::NotThisRole),
            "{} was reported for a node that does not have it",
            consensus.name()
        );
    }
    // An observer holds storage and replays its journal at every start,
    // so recovery is its stage, as the journal is, while the consensus
    // stages are still not (task-d55).
    let observer = recorder.snapshot_stages(&roles("observer"));
    let why = |stage: Stage| {
        observer
            .iter()
            .find(|r| r.stage == stage)
            .expect("every stage is reported")
            .metrics
            .why()
    };
    assert_ne!(why(Stage::Recovery), Some(Unavailable::NotThisRole));
    assert_ne!(why(Stage::Journal), Some(Unavailable::NotThisRole));
    assert_eq!(why(Stage::FanOut), Some(Unavailable::NotThisRole));
    // And the stages it does have are present, with honest zeroes for
    // the counts: "nothing has happened here" is a different statement
    // from "this does not exist here", and both are said.
    let admission = stages
        .iter()
        .find(|r| r.stage == Stage::Admission)
        .and_then(|r| r.metrics.observed())
        .expect("a frontend admits");
    assert_eq!(admission.entered, 0);
    assert_eq!(
        admission.latency.measure(),
        Measure::Unavailable(Unavailable::NoSamples)
    );

    // An unconfigured bound has no headroom. Reporting zero would read
    // as "full", which is exactly backwards.
    let unbounded = Headroom { used: 7, bound: 0 };
    assert_eq!(
        unbounded.remaining(),
        Measure::Unavailable(Unavailable::NoBound)
    );
    assert_eq!(
        unbounded.pressure_permille(),
        Measure::Unavailable(Unavailable::NoBound)
    );
    let bounded = Headroom {
        used: 250,
        bound: 1000,
    };
    assert_eq!(bounded.remaining(), Measure::Observed(750));
    assert_eq!(bounded.pressure_permille(), Measure::Observed(250));
}

/// The mean divides by the whole count, however large it has grown.
///
/// A denominator capped at `u32::MAX` while the total kept growing
/// would report a mean that inflates with every further sample, and a
/// busy stage reaches four billion samples in about half a day. The
/// state is constructed directly: recording that many samples is not a
/// test anyone should wait for.
#[test]
fn the_mean_stays_true_past_four_billion_samples() {
    let each = Duration::from_micros(10);
    let count = u64::from(u32::MAX) * 4;
    let long_lived = Latency {
        count,
        total: Duration::from_nanos(u64::try_from(each.as_nanos()).expect("fits") * count),
        max: each,
    };
    assert_eq!(
        long_lived.measure(),
        Measure::Observed(each),
        "the mean was divided by a truncated count"
    );
}

/// A sync, the whole operation and backpressure are three answers to
/// three different questions.
#[test]
fn sync_commit_return_and_backpressure_stay_distinct() {
    let mut durability = Durability::default();
    // A device that is fine, a queue that is not: the sync is quick and
    // the caller still waits. A combined "write latency" would blame
    // the disk.
    for _ in 0..10 {
        durability.sync.record(Duration::from_micros(500));
        durability.commit_return.record(Duration::from_millis(40));
    }
    durability.backpressure.record(Duration::from_millis(5));

    let sync = *durability.sync.measure().observed().expect("samples");
    let whole = *durability
        .commit_return
        .measure()
        .observed()
        .expect("samples");
    assert!(
        whole > sync * 10,
        "commit-return collapsed into sync, so the queue is invisible"
    );
    assert!(durability.backpressure.measure().is_observed());

    // And backpressure with no samples is unavailable rather than zero:
    // "we never refused anything" and "we do not measure refusals" are
    // different, and a node that declines work is not a slow node.
    let quiet = Durability {
        sync: durability.sync,
        commit_return: durability.commit_return,
        backpressure: Latency::default(),
    };
    assert_eq!(
        quiet.backpressure.measure(),
        Measure::Unavailable(Unavailable::NoSamples)
    );
}

/// The journal and the projection are different positions, and the gap
/// between them is the number that matters.
#[test]
fn the_journal_and_the_projection_are_reported_separately() {
    let frontiers = Frontiers {
        journal: 1000,
        materialized: 940,
        checkpoint: 500,
        projection_durable: None,
    };
    assert_eq!(frontiers.unmaterialized(), 60, "the node is behind its log");
    assert_eq!(frontiers.unreclaimed(), 440, "what a reclaim would replay");

    // Caught up is not the same as nothing to do, and the invariant
    // `C <= M <= J` means neither gap can go negative and be read as
    // progress.
    let level = Frontiers {
        journal: 10,
        materialized: 10,
        checkpoint: 10,
        projection_durable: None,
    };
    assert_eq!(level.unmaterialized(), 0);
    assert_eq!(level.unreclaimed(), 0);
    let impossible = Frontiers {
        journal: 5,
        materialized: 9,
        checkpoint: 20,
        projection_durable: None,
    };
    assert_eq!(impossible.unmaterialized(), 0);
    assert_eq!(impossible.unreclaimed(), 0);
}

/// Labels are bounded because the types have no room for anything else.
#[test]
fn every_label_has_a_finite_frozen_domain() {
    // Stages and lanes: finite lists, distinct identifiers, distinct
    // low-cardinality names.
    let mut ids: Vec<u16> = Stage::ALL.iter().map(|s| s.id()).collect();
    let ordered = ids.clone();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), Stage::ALL.len(), "two stages share an id");
    assert_eq!(ordered, ids, "the stages are not in identifier order");

    let mut names: Vec<&str> = Stage::ALL
        .iter()
        .map(|s| s.name())
        .chain(Lane::ALL.iter().map(|l| l.name()))
        .collect();
    let count = names.len();
    names.sort_unstable();
    names.dedup();
    assert_eq!(count, names.len(), "two labels share a name");
    assert!(
        names
            .iter()
            .all(|n| n.len() <= 20 && n.chars().all(|c| c.is_ascii_lowercase() || c == '-')),
        "a label is not a short lowercase constant: {names:?}"
    );

    // Shards are bounded by construction: a node with more than the
    // reporting bound aggregates rather than growing a series per shard.
    assert!(ShardIndex::new(0).is_some());
    assert!(ShardIndex::new(MAX_REPORTED_SHARDS - 1).is_some());
    assert_eq!(
        ShardIndex::new(MAX_REPORTED_SHARDS),
        None,
        "an unbounded shard label was admitted"
    );
    assert_eq!(ShardIndex::new(u16::MAX), None);
}

/// A rendered snapshot is numbers and frozen enums, so there is nothing
/// secret in it to find.
#[test]
fn a_rendered_snapshot_carries_no_secret_or_key_shaped_text() {
    let recorder = Recorder::new();
    recorder.entered(Stage::Admission);
    recorder.completed(Stage::Admission, Duration::from_millis(3));
    let snapshot = MetricsSnapshot {
        stages: recorder.snapshot_stages(&voter()),
        lanes: Lane::ALL
            .iter()
            .map(|lane| LaneReading {
                lane: *lane,
                queue_wait: Measure::Observed(Duration::from_micros(80)),
                credit_wait: Measure::Unavailable(Unavailable::NoSamples),
                frames: Measure::Observed(12),
                refused: Measure::Observed(0),
                headroom: Measure::Observed(4096),
            })
            .collect(),
        shards: vec![ShardReading {
            shard: ShardIndex::new(0).expect("shard zero"),
            headroom: Measure::Observed(1 << 20),
            pressure_permille: Measure::Observed(120),
        }],
        durability: Measure::Observed(Durability::default()),
        frontiers: Measure::Observed(Frontiers {
            journal: 90,
            materialized: 88,
            checkpoint: 40,
            projection_durable: Some(70),
        }),
        view_age: Measure::Observed(Duration::from_millis(12)),
        engine_pressure: Measure::Observed(Headroom { used: 3, bound: 10 }),
        cost: Measure::Observed(Cost {
            executed: 1200,
            lowerings: 6100,
            journal_appends: 6000,
            journal_syncs: Measure::Observed(6020),
            projection_commits: 6100,
            hold_ends: coord_daemon::metrics::HoldEnds {
                full: 100,
                deadline: 200,
                read: 300,
                settle: 4,
                other: 5,
            },
            busy: Duration::from_secs(41),
            uptime: Duration::from_secs(60),
            recent: Measure::Observed(Interval {
                span: Duration::from_secs(10),
                busy: Duration::from_secs(7),
                executed: 210,
                domain_cpu: Measure::Observed(Duration::from_secs(4)),
            }),
            resends: Resends {
                unanswered: 3,
                lost: 2,
                late: 1,
                duplicate_votes: 1,
                ..Resends::default()
            },
            established_fast: 40,
            established_slow: 1160,
            reads: Reads {
                served: 900,
                refused: 4,
                rounds: 310,
                confirmed: 305,
                waited_confirm_ms: 450,
                waited_index_ms: 2700,
                waited_ms: 2800,
                waited: distribution(&[2, 3, 3, 40]),
                snapshots: 280,
                behind: 12,
            },
            cpu: Measure::Observed(Cpu {
                domain: Duration::from_secs(25),
                process: Duration::from_secs(70),
                domain_scheduling: Measure::Observed(Scheduling {
                    run_queue: Duration::from_secs(3),
                    voluntary: 5200,
                    involuntary: 410,
                    run_queue_per_pass: distribution(&[0, 0, 1, 9]),
                    run_queue_per_working_pass: distribution(&[1, 9]),
                }),
            }),
            waits: Measure::Observed(PipelineWaits {
                appender: Wait {
                    count: 9,
                    time: Duration::from_millis(40),
                },
                materializer: Wait {
                    count: 3,
                    time: Duration::from_millis(12),
                },
                appender_jobs: Jobs {
                    count: 900,
                    queued: Duration::from_millis(30),
                    served: Duration::from_millis(1800),
                    completed: Duration::from_millis(260),
                    served_each: distribution(&[1, 2, 2, 9]),
                    ..Jobs::default()
                },
                materializer_jobs: Jobs {
                    count: 120,
                    queued: Duration::from_millis(40),
                    served: Duration::from_millis(700),
                    completed: Duration::from_millis(90),
                    served_each: distribution(&[1, 2, 2, 9]),
                    ..Jobs::default()
                },
            }),
            fast_path: FastPath {
                missed_path: 900,
                missed_deps: 10,
                missed_missing: 200,
                missed_slow_first: 45,
                missed_unclassified: 5,
                acks: 0,
                acks_reordered: 0,
            },
            unordered: UnorderedPreAcceptances {
                pending: 3,
                reordered: 1,
                oldest: Duration::from_secs(30),
                leader_log: 0,
            },
            release: Release {
                commands: 1150,
                predecessors: Duration::from_millis(900),
                group: Duration::from_millis(300),
                journal: Duration::from_millis(2100),
                distributions: ReleaseDistributions {
                    predecessors: distribution(&[1, 1, 4]),
                    group: distribution(&[0, 1]),
                    journal: distribution(&[2, 2, 3]),
                    whole: distribution(&[3, 4, 9]),
                    round: distribution(&[1, 2, 6]),
                },
            },
            evidence_for_marked: 3,
            early_solicits: 2,
            answered: Answered {
                writes: distribution(&[2, 3, 3, 14]),
                reads: distribution(&[1, 2, 5]),
            },
            gate: Gate {
                denied: 2,
                deferred: 1,
                remembered: 40,
                holds: 30,
            },
            traffic: Measure::Observed(Traffic {
                sent_frames: 9000,
                sent_bytes: 2_700_000,
                sent_streams: 9000,
                sent_lost: 0,
                sent_lost_streams: 0,
                datagrams_sent: 6100,
                datagrams_received: 5900,
                send_calls: 6000,
                acks_sent: 3000,
                acks_received: 3100,
                received_frames: 8800,
                received_bytes: 1_900_000,
                received_streams: 8800,
                refused_voter_names: 0,
                api: Datagrams {
                    datagrams_sent: 4100,
                    datagrams_received: 4000,
                    send_calls: 4050,
                    acks_sent: 1900,
                    acks_received: 2000,
                },
                api_frames: coord_daemon::metrics::ApiFrames {
                    submissions: 2300,
                    fast_acks: 2250,
                    slow_acks: 40,
                    releases: 1150,
                    requests: 1200,
                    ..Default::default()
                },
            }),
            journal_groups: JournalGroups {
                protocol: 3100,
                application: 2400,
                both: 500,
                other: 20,
                protocol_records: 4300,
                payload_records: 1200,
                application_records: 1200,
            },
            history: History {
                records: 5200,
                kept: 1400,
                sweeps: 3,
                entries: 9100,
                largest_map: 1700,
            },
            gc: coord_daemon::metrics::Gc {
                batches: 12,
                rows_deleted: 9000,
                floor: 4100,
                collected: 4000,
                done: 4000,
                held: Some(4050),
            },
            facts: coord_daemon::metrics::Facts {
                records: 6000,
                checked: 94,
                mismatch_at: Some(5900),
                image_due: true,
            },
            flushes: Flushes {
                flushes: 900,
                api_events: 4000,
                peer_events: 6000,
                by_events: [0, 100, 100, 200, 200, 200, 100, 0, 0],
            },
            hand_offs: HandOffs {
                bound: 40,
                flush: 900,
                idle: 2000,
                answer: 3,
                watch: 0,
            },
            proposals: ProposalBytes {
                proposals: 8000,
                proposal_bytes: 1_200_000,
                payload_bytes: 2_000_000,
                frames: 700,
                framed: 6000,
                frontiers: 900,
                frontier_bytes: 40_000,
            },
            relay: Relay {
                relayed: 4000,
                fallbacks: 3,
                not_leading: 1,
                asked_leader: 5,
                frames_taken: 500,
                payloads_taken: 3900,
                known: 20,
                not_taken: 2,
                kept: 6,
                kept_taken: 5,
                frame_batches: 480,
                frame_adoptions: 3900,
            },
            table: Table {
                records: 3500,
                capacity: 4096,
                unexecuted: 3400,
                ready: 0,
                catch_up_window: 64,
                oldest_wait: Some(OldestWait::Dependency { phase: None }),
            },
            intake_index: coord_daemon::metrics::IntakeIndexSize {
                entries: 7000,
                bytes: 322_000,
                executed: 90_000,
                executed_bytes: 2_520_000,
            },
            table_full: 31,
            reproposed_commit_dependency_refusals: 2,
            domain_rate_limited: 9,
            reserve_per_second: Some(1200),
            reserves_started: 3,
            reserves_expired: 1,
            reserve_limited: 44,
            progress_reports: 120,
            progress_reports_refused: 2,
            replace_marked: 1,
            flush_causes: FlushCauses {
                idle: 5000,
                events: 40,
                queued: 2,
                appending: 900,
            },
        }),
        // A replica is named by four bytes, as the log lines name it: not
        // an identity-shaped run.
        paths: vec![
            Path {
                plane: Plane::Peer,
                lane: Lane::Control,
                role: coord_types::wire_v1::PeerRole::Voter,
                replica: Some("0a1b2c3d".to_owned()),
                connection: 4,
                accepted: false,
                rtt_micros: 140_312,
                min_rtt_micros: 139_870,
                cwnd: 1_048_576,
                congestion_events: 12,
                lost_packets: 310,
                lost_bytes: 371_000,
                sent_packets: 31_000,
            },
            Path {
                plane: Plane::Api,
                lane: Lane::Unary,
                role: coord_types::wire_v1::PeerRole::Frontend,
                replica: None,
                connection: 9,
                accepted: true,
                rtt_micros: 141_002,
                min_rtt_micros: 139_901,
                cwnd: 38_400,
                congestion_events: 220,
                lost_packets: 2_400,
                lost_bytes: 1_900_000,
                sent_packets: 240_000,
            },
        ],
        paths_unreported: 3,
        offers: Offers {
            reoffered: 40,
            solicited: 12,
            refused: 7,
            returned: 9000,
            unreturnable: 3,
            kept: 60,
            returned_again: 57,
            kept_now: 2,
        },
    };
    let rendered = serde_json::to_string(&snapshot).expect("a snapshot renders");

    // The scan Section 22.3 asks for. These are shapes a credential, a
    // token or a raw identity would take; none of them can appear,
    // because nothing of that kind is ever recorded.
    for pattern in [
        "BEGIN", "PRIVATE", "Bearer", "eyJ", "secret", "token", "password", "key=",
    ] {
        assert!(
            !rendered.contains(pattern),
            "a rendered snapshot contains {pattern:?}"
        );
    }
    // No long hex or base64 runs: an identity, digest or key smuggled in
    // as a label would show up as one.
    let longest = rendered
        .split(|c: char| !c.is_ascii_alphanumeric())
        .map(str::len)
        .max()
        .unwrap_or(0);
    assert!(
        longest <= 20,
        "a rendered snapshot carries a {longest}-character run, which is identity-shaped"
    );

    // And it round-trips, so the admin endpoint serves the same thing
    // the node measured.
    let parsed: MetricsSnapshot = serde_json::from_str(&rendered).expect("round trip");
    assert_eq!(parsed, snapshot);
    assert!(parsed.stage(Stage::Admission).is_some());

    // A line from before the offers moved out of the cost reading, or
    // before the paths were capped, still parses, and both read as none.
    let mut older: serde_json::Value = serde_json::from_str(&rendered).expect("a value");
    let fields = older.as_object_mut().expect("an object");
    assert!(fields.remove("offers").is_some());
    assert!(fields.remove("paths_unreported").is_some());
    let older: MetricsSnapshot = serde_json::from_value(older).expect("an older line parses");
    assert_eq!(older.offers, Offers::default());
    assert_eq!(older.paths_unreported, 0);

    // A reading from a build before the gate's holds (task-d93) parses,
    // with them zero.
    let mut older: serde_json::Value = serde_json::from_str(&rendered).expect("a value");
    let gate = older["cost"]
        .as_object_mut()
        .and_then(|m| m.values_mut().next())
        .and_then(|v| v["gate"].as_object_mut())
        .expect("an observed cost's gate");
    assert!(gate.remove("holds").is_some(), "the holds are on the line");
    let older: MetricsSnapshot = serde_json::from_value(older).expect("an older line parses");
    let Measure::Observed(cost) = older.cost else {
        panic!("the cost is still observed");
    };
    assert_eq!(cost.gate.holds, 0);
    assert_eq!(cost.gate.remembered, 40, "the rest of the gate stands");

    // A reading from a build before task-d125's refusals were exported,
    // or task-d170's, or task-d172's reserve, parses, with them zero.
    let mut older: serde_json::Value = serde_json::from_str(&rendered).expect("a value");
    let fields = older["cost"]
        .as_object_mut()
        .and_then(|m| m.values_mut().next())
        .and_then(serde_json::Value::as_object_mut)
        .expect("an observed cost");
    assert_eq!(
        fields.remove("reproposed_commit_dependency_refusals"),
        Some(serde_json::Value::from(2)),
        "the refusals are on the line"
    );
    // Nor task-d170's domain rate refusals.
    assert_eq!(
        fields.remove("domain_rate_limited"),
        Some(serde_json::Value::from(9)),
        "the domain rate's refusals are on the line"
    );
    // Nor task-d172's catch-up reserve.
    for (field, value) in [
        ("reserve_per_second", serde_json::Value::from(1200)),
        ("reserves_started", serde_json::Value::from(3)),
        ("reserves_expired", serde_json::Value::from(1)),
        ("reserve_limited", serde_json::Value::from(44)),
        ("progress_reports", serde_json::Value::from(120)),
        ("progress_reports_refused", serde_json::Value::from(2)),
        ("replace_marked", serde_json::Value::from(1)),
    ] {
        assert_eq!(fields.remove(field), Some(value), "{field} is on the line");
    }
    let older: MetricsSnapshot = serde_json::from_value(older).expect("an older line parses");
    let Measure::Observed(cost) = older.cost else {
        panic!("the cost is still observed");
    };
    assert_eq!(cost.reproposed_commit_dependency_refusals, 0);
    assert_eq!(cost.domain_rate_limited, 0);
    assert_eq!(cost.reserve_per_second, None);
    assert_eq!(
        (
            cost.reserves_started,
            cost.reserves_expired,
            cost.reserve_limited
        ),
        (0, 0, 0)
    );
    assert_eq!(cost.table_full, 31, "the rest of the cost stands");
}

/// A snapshot reports at most [`MAX_REPORTED_PATHS`] paths, in the order
/// the transport gave them, and counts the rest (#297 review): a node
/// that many collectors dial keeps a bounded line, and the peer plane's,
/// given first, stay on it.
#[test]
fn paths_past_the_bound_are_counted_and_left_out() {
    let reading = |connection: u64, replica: Option<u8>| coord_transport::PathReading {
        class: match replica {
            Some(_) => coord_transport::Class::Peer,
            None => coord_transport::Class::Api,
        },
        lane: coord_transport::Lane::Unary,
        role: match replica {
            Some(_) => coord_types::wire_v1::PeerRole::Voter,
            None => coord_types::wire_v1::PeerRole::Frontend,
        },
        replica: replica.map(|r| coord_types::ids::ReplicaId([r; 16])),
        connection: coord_transport::ConnectionId(connection),
        accepted: replica.is_none(),
        rtt: Duration::from_millis(100),
        min_rtt: Duration::from_millis(99),
        cwnd: 12_000,
        congestion_events: connection,
        lost_packets: 0,
        lost_bytes: 0,
        sent_packets: 10,
    };
    let voters = (0..4u8).map(|i| reading(u64::from(i), Some(i + 1)));
    let collectors = (4..400).map(|i| reading(i, None));
    let (paths, unreported) = Path::bounded(voters.chain(collectors));
    assert_eq!(paths.len(), MAX_REPORTED_PATHS);
    assert_eq!(unreported, 400 - MAX_REPORTED_PATHS as u64);
    assert!(
        paths[..4]
            .iter()
            .all(|p| p.plane == Plane::Peer && p.replica.is_some()),
        "the peer plane's paths are the first"
    );
    assert_eq!(paths[0].replica.as_deref(), Some("01010101"));
    assert_eq!(
        paths.last().map(|p| p.connection),
        Some(MAX_REPORTED_PATHS as u64 - 1),
        "the ones reported are the first given"
    );

    // Under the bound, nothing is left out.
    let (all, none) = Path::bounded((0..10).map(|i| reading(i, None)));
    assert_eq!((all.len(), none), (10, 0));
}

/// Readers and writers run concurrently and the recorder stays
/// consistent.
///
/// What actually guarantees that a diagnostics reader cannot stall a
/// voter is that [`Recorder`] contains no lock -- there is nothing to
/// take, so there is nothing to hold. This test cannot prove the
/// absence of a lock; what it shows is that a reader making thousands
/// of snapshots never starves a writer and never observes a torn
/// accounting, which is the behaviour that absence produces.
#[test]
fn reading_diagnostics_never_blocks_the_work_being_measured() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let recorder = Arc::new(Recorder::new());
    let stop = Arc::new(AtomicBool::new(false));
    let roles = voter();

    let writer = {
        let recorder = Arc::clone(&recorder);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut written = 0u64;
            while !stop.load(Ordering::Relaxed) {
                recorder.entered(Stage::Journal);
                recorder.completed(Stage::Journal, Duration::from_micros(10));
                written += 1;
            }
            written
        })
    };

    // Wait until the writer has actually started. On a loaded machine
    // the reader can finish its two thousand snapshots before the writer
    // thread is ever scheduled, and a run where the two never overlapped
    // shows nothing about either of them -- so this waits for the
    // overlap instead of assuming the scheduler provides it.
    let started = std::time::Instant::now();
    while recorder.stage(Stage::Journal).entered == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the writer thread never started"
        );
        std::thread::yield_now();
    }

    // Snapshot repeatedly while the writer runs. If a reader could
    // block a writer this would deadlock or starve; it cannot, because
    // there is no lock to take.
    let mut readings = 0u64;
    for _ in 0..2_000 {
        let stages = recorder.snapshot_stages(&roles);
        let journal = stages
            .iter()
            .find(|r| r.stage == Stage::Journal)
            .and_then(|r| r.metrics.observed())
            .expect("a journal reading");
        assert!(
            journal.entered >= journal.completed,
            "a snapshot observed more completions than entries"
        );
        // Every wait is ten microseconds, so a total larger than ten
        // microseconds per counted sample means the snapshot paired a
        // newer total with an older count, and a mean built from it
        // would be inflated by work the count has not seen.
        assert!(
            journal.latency.total <= Duration::from_nanos(10_000 * journal.latency.count),
            "a snapshot paired a total with a count that had not caught up to it"
        );
        readings += 1;
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.join().expect("the writer finished");

    assert_eq!(readings, 2_000);
    assert!(written > 0, "the writer never ran alongside the readers");
    let final_reading = recorder.stage(Stage::Journal);
    assert_eq!(final_reading.completed, written);
    assert_eq!(final_reading.latency.count, written);
}

/// Every stage is reported for every role, so a missing series is
/// always a stated absence rather than a hole.
#[test]
fn every_stage_is_accounted_for_under_every_role() {
    for set in [
        voter(),
        roles("frontend"),
        roles("observer"),
        roles("voter"),
    ] {
        let stages = Recorder::new().snapshot_stages(&set);
        assert_eq!(
            stages.len(),
            Stage::ALL.len(),
            "a role dropped a stage instead of reporting it unavailable"
        );
        let reported: Vec<Stage> = stages.iter().map(|r: &StageReading| r.stage).collect();
        assert_eq!(reported, Stage::ALL.to_vec(), "stages are out of order");
        // Transport accounting exists wherever there is a transport, so
        // it is never role-unavailable.
        for always in [Stage::StreamCredits, Stage::BulkInterference] {
            assert!(
                stages
                    .iter()
                    .find(|r| r.stage == always)
                    .expect("reported")
                    .metrics
                    .is_observed(),
                "{} was unavailable for a node that has a transport",
                always.name()
            );
        }
    }
}

/// A traffic reading from before task-d88's R3 has no frames by kind,
/// and parses with them zero.
#[test]
fn a_traffic_reading_without_api_frames_reads_them_as_zero() {
    let older = r#"{"sent_frames":1,"sent_bytes":2,"sent_streams":1,"sent_lost":0,
        "received_frames":1,"received_bytes":2,"received_streams":1}"#;
    let traffic: Traffic = serde_json::from_str(older).expect("an older reading parses");
    assert_eq!(
        traffic.api_frames,
        coord_daemon::metrics::ApiFrames::default()
    );
}

/// A `cpu` reading written before the thread's scheduling was reported
/// (task-d55) still reads, and says it has no scheduling rather than
/// zero run-queue time.
#[test]
fn a_cpu_reading_without_scheduling_reads_as_not_instrumented() {
    let older = r#"{"domain":{"secs":25,"nanos":0},"process":{"secs":70,"nanos":0}}"#;
    let cpu: Cpu = serde_json::from_str(older).expect("an older reading parses");
    assert_eq!(cpu.domain, Duration::from_secs(25));
    assert_eq!(
        cpu.domain_scheduling,
        Measure::Unavailable(Unavailable::NotInstrumented)
    );
}

/// A distribution of the given milliseconds (task-d97).
fn distribution(millis: &[u64]) -> Distribution {
    let mut d = Distribution::default();
    for &ms in millis {
        d.record(Duration::from_millis(ms));
    }
    d
}

/// A metrics line written before task-d97 still reads: the release
/// split, the read barrier and the loop's scheduling read with empty
/// distributions, which say no quantile rather than zero.
#[test]
fn a_reading_without_distributions_reads_as_empty() {
    let release: Release = serde_json::from_str(
        r#"{"commands":3,"predecessors":{"secs":0,"nanos":3000000},"group":{"secs":0,"nanos":0},"journal":{"secs":0,"nanos":6000000}}"#,
    )
    .expect("an older release split parses");
    assert_eq!(release.commands, 3);
    assert_eq!(release.distributions, ReleaseDistributions::default());
    assert_eq!(release.distributions.whole.quantile(0.99), None);
    let scheduling: Scheduling =
        serde_json::from_str(r#"{"run_queue":{"secs":3,"nanos":0},"voluntary":5,"involuntary":4}"#)
            .expect("an older scheduling reading parses");
    assert_eq!(scheduling.run_queue_per_pass.count(), 0);
    assert_eq!(scheduling.run_queue_per_working_pass.count(), 0);
}

/// A recorded distribution goes out on the metrics line and reads back
/// whole, so a reader can take the difference of two lines' buckets
/// (task-d97).
#[test]
fn a_distribution_survives_the_metrics_line() {
    let d = distribution(&[1, 2, 2, 3, 250]);
    let line = serde_json::to_string(&d).expect("serializes");
    let back: Distribution = serde_json::from_str(&line).expect("parses");
    assert_eq!(back, d);
    assert_eq!(back.count(), 5);
    assert_eq!(back.quantile(1.0), Some(Duration::from_millis(250)));
}
