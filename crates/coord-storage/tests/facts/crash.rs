//! A crash at every operation of the journal and of the projection, over
//! raft-engine and redb on their fault kits, of a voter that journals facts
//! (TIP-0003, phase F7).
//!
//! The two kits are on one power line, as in `composed_crash.rs`: a crash
//! halts both, and each keeps what it had synced and what a tail policy leaves
//! of the rest. The voter executes commands by command and by frame, some
//! journaled by facts and some by rows, publishes an image twice, and compacts.
//! After the crash it starts from the image that the journal's last pointer
//! names. It then has what a voter that never crashed had after one of its
//! steps: the last one that was acknowledged, or a later one.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use coord_journal_api::engine::JournalEngine;
use coord_journal_faultkit as jkit;
use coord_journal_raft_engine::{JournalIdentity, JournalOptions, RaftEngineJournal};
use coord_redb_faultkit as rkit;
use coord_storage::journaled::{DurableCadence, JournaledStore, RecoveryImage};
use coord_storage_redb::RedbEngine;
use coord_store_api::engine::LocalEngine;
use coord_store_testkit::journal::ModelJournal;
use coord_store_testkit::model::ModelEngine;
use coord_types::logical_v1::CanonicalOperation;

use crate::cadence;
use crate::commands::{CLUSTER, Command, Commands, DOMAIN, REPLICA, rev};
use crate::state::{State, assert_same};
use crate::voter::{Voter, open};

const CACHE: usize = 4 << 20;

/// One thing that the voter does, which a crash leaves done or not done.
enum Step {
    TakeIn(Vec<Command>),
    Execute(Vec<Command>),
    DecideByFrame,
    Publish,
    /// Plan a batch of compaction, which the next commit carries.
    Collect,
}

impl Step {
    fn run<J: JournalEngine, E: LocalEngine>(
        &self,
        voter: &mut Voter<J, E>,
        images: &mut Vec<RecoveryImage>,
    ) {
        match self {
            Step::TakeIn(group) => voter.take_in(group),
            Step::Execute(group) => {
                voter.execute(group, true);
            }
            Step::DecideByFrame => voter.decide_by_frame(),
            Step::Publish => {
                images.push(voter.take_image().0);
                voter.publish();
            }
            Step::Collect => {
                voter.collect();
            }
        }
    }
}

fn steps() -> Vec<Step> {
    let mut commands = Commands::new(11);
    let mut steps = Vec::new();
    for at in 0..9u64 {
        match at {
            2 | 6 => steps.push(Step::Publish),
            4 => steps.push(Step::DecideByFrame),
            _ => {}
        }
        let group = match at {
            5 => vec![commands.command(CanonicalOperation::Compact { revision: rev(6) })],
            _ => commands.group(at >= 4),
        };
        steps.push(Step::TakeIn(group.clone()));
        steps.push(Step::Execute(group));
        steps.push(Step::Collect);
    }
    steps
}

fn identity() -> JournalIdentity {
    JournalIdentity {
        cluster: CLUSTER,
        replica: REPLICA,
    }
}

/// A voter on its first boot, before its first step.
fn first_boot<J: JournalEngine, E: LocalEngine>(
    facts: bool,
    cadence: Option<DurableCadence>,
    journal: J,
    engine: E,
) -> Voter<J, E> {
    let mut voter = Voter::stopped(facts, cadence, 0, RecoveryImage::initial());
    voter.start(journal, engine).unwrap();
    voter.bootstrap();
    voter
}

/// What a boot that may have ended in a crash got to.
#[derive(Default)]
struct Boot {
    /// The devices' operations before the first step.
    setup: (u64, u64),
    /// Steps that returned before the crash, and steps begun.
    done: usize,
    begun: usize,
    images: Vec<RecoveryImage>,
}

#[derive(Clone, Copy, Debug)]
enum Device {
    Journal,
    Projection,
}

fn boot(
    dir: &Path,
    cadence: Option<DurableCadence>,
    steps: &[Step],
    crash: Option<(Device, u64)>,
) -> (Boot, Arc<jkit::Shared>, Arc<rkit::Shared>) {
    let power = Arc::new(AtomicBool::new(false));
    let (fs, journal_kit) = jkit::FaultFs::with_power(jkit::FaultPlan::default(), power.clone());
    let (backend, projection_kit) =
        rkit::FaultBackend::with_power(Vec::new(), rkit::FaultPlan::default(), power.clone());
    let mut boot = Boot::default();
    let ran = catch_unwind(AssertUnwindSafe(|| {
        let options = JournalOptions::default();
        let journal = RaftEngineJournal::create_with_file_system(dir, identity(), &options, fs);
        let engine = RedbEngine::create_on_backend(backend, CACHE).unwrap();
        let mut voter = first_boot(true, cadence, journal.unwrap(), engine);
        boot.setup = (journal_kit.ops(), projection_kit.ops());
        match crash {
            Some((Device::Journal, k)) => journal_kit.set_plan(jkit::FaultPlan {
                crash_after: Some(boot.setup.0 + k),
                ..jkit::FaultPlan::default()
            }),
            Some((Device::Projection, k)) => projection_kit.set_plan(rkit::FaultPlan {
                crash_after: Some(boot.setup.1 + k),
                ..rkit::FaultPlan::default()
            }),
            None => {}
        }
        for step in steps {
            boot.begun += 1;
            step.run(&mut voter, &mut boot.images);
            // What returned after the crash returned to nobody.
            if power.load(Ordering::SeqCst) {
                break;
            }
            boot.done += 1;
        }
        voter.stop();
    }));
    assert!(ran.is_ok() || power.load(Ordering::SeqCst), "no crash");
    (boot, journal_kit, projection_kit)
}

/// Start again over what the crash left.
fn start(
    dir: &Path,
    image: Vec<u8>,
    cadence: Option<DurableCadence>,
    images: &[RecoveryImage],
) -> (Voter<RaftEngineJournal, RedbEngine>, bool) {
    let options = JournalOptions::default();
    let journal = RaftEngineJournal::open_existing(dir, identity(), &options).unwrap();
    let (backend, _) = rkit::FaultBackend::new(image, rkit::FaultPlan::default());
    let engine = RedbEngine::from_backend(backend, CACHE).unwrap();
    let store: JournaledStore<_, RedbEngine> = open(journal, 1);
    let pointer = store.recovery_baseline(DOMAIN).unwrap();
    let image = match pointer {
        Some(pointer) => images
            .iter()
            .find(|image| image.represented() == pointer.represented)
            .expect("the image was there before its pointer")
            .clone(),
        None => RecoveryImage::initial(),
    };
    let (journal, _) = store.into_parts();
    let mut voter = Voter::stopped(true, cadence, 1, image);
    voter.start(journal, engine).unwrap();
    (voter, pointer.is_some())
}

fn matrix(cadence: Option<DurableCadence>) {
    let steps = steps();
    // What a voter that writes rows and never crashes has after each step.
    let mut voter = first_boot(false, cadence, ModelJournal::new(), ModelEngine::new());
    let mut expected = vec![State::of(voter.store())];
    for step in &steps {
        step.run(&mut voter, &mut Vec::new());
        expected.push(State::of(voter.store()));
    }
    // One that writes facts, for how many it has.
    let mut voter = first_boot(true, cadence, ModelJournal::new(), ModelEngine::new());
    for step in &steps {
        if let Step::Publish = step {
            voter.count_facts();
        }
        step.run(&mut voter, &mut Vec::new());
    }
    voter.count_facts();
    assert!(voter.journaled > 10, "{} by facts", voter.journaled);

    let dir = tempfile::tempdir().unwrap();
    let (whole, journal_kit, projection_kit) =
        boot(&dir.path().join("journal"), cadence, &steps, None);
    assert_eq!(whole.done, steps.len());
    let crashes: Vec<(Device, u64)> = [
        (Device::Journal, journal_kit.ops() - whole.setup.0),
        (Device::Projection, projection_kit.ops() - whole.setup.1),
    ]
    .into_iter()
    .flat_map(|(device, ops)| (1..=ops).map(move |k| (device, k)))
    .collect();
    // Each crash has its own directories, so they run beside each other.
    let run = |part: &[(Device, u64)]| {
        let (mut from_an_image, mut unfinished) = (0, 0);
        for crash in part {
            let (images, kept) = crash_once(*crash, cadence, &steps, &expected);
            from_an_image += images;
            unfinished += kept;
        }
        (from_an_image, unfinished)
    };
    let (mut from_an_image, mut unfinished) = (0, 0);
    std::thread::scope(|scope| {
        let parts = crashes.chunks(crashes.len().div_ceil(4));
        let threads: Vec<_> = parts.map(|part| scope.spawn(|| run(part))).collect();
        for thread in threads {
            let (images, kept) = thread.join().unwrap();
            from_an_image += images;
            unfinished += kept;
        }
    });
    println!(
        "{} crashes: {from_an_image} starts from an image, {unfinished} with a step that had not \
         returned",
        3 * crashes.len()
    );
    assert!(from_an_image > 20 && unfinished > 20);
}

/// The crash under each tail policy: how many starts were from an image, and
/// how many had a step that had not returned.
fn crash_once(
    (device, k): (Device, u64),
    cadence: Option<DurableCadence>,
    steps: &[Step],
    expected: &[State],
) -> (usize, usize) {
    let mut counts = (0, 0);
    for (journal_tail, projection_tail) in [
        (jkit::Tail::None, rkit::Tail::None),
        (jkit::Tail::All, rkit::Tail::All),
        (jkit::Tail::SeededSectors(k), rkit::Tail::Seeded(k)),
    ] {
        let case = format!("{device:?}, operation {k}, {journal_tail:?}");
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path().join("journal");
        let (boot, journal_kit, projection_kit) = boot(&dir, cadence, steps, Some((device, k)));
        journal_kit.materialize(journal_tail).unwrap();
        let image = projection_kit.crash_image(projection_tail);
        let (mut voter, from_an_image) = start(&dir, image, cadence, &boot.images);
        let found = State::of(voter.store());
        let at = (boot.done..=boot.begun).find(|at| expected[*at] == found);
        let Some(at) = at else {
            assert_same(&found, &expected[boot.begun], &case);
            unreachable!("differs");
        };
        counts.0 += usize::from(from_an_image);
        counts.1 += usize::from(expected[boot.done] != expected[at]);
        // And once more, over what that start left.
        let (journal, engine) = voter.stop();
        voter.start(journal, engine).unwrap();
        assert_same(&State::of(voter.store()), &found, &case);
    }
    counts
}

#[test]
fn a_crash_at_any_operation_leaves_a_step() {
    matrix(None);
}

#[test]
fn a_crash_at_any_operation_leaves_a_step_under_the_replay_profile() {
    matrix(Some(cadence(5)));
}
