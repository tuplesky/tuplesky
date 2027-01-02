//! A voter's store, which executes commands, publishes images, compacts, and
//! starts again after a crash.

use coord_consensus::AppliedOutcome;
use coord_consensus::frames::rows::{EntriesRowV1, LogRowV1, entries_update, log_update};
use coord_consensus::frames::wire::{LogEntry, Place};
use coord_consensus::rows::payload_update;
use coord_core::effect::{BootId, PersistBatch, StoreUpdate};
use coord_core::outbox::BarrierAllocator;
use coord_journal_api::engine::JournalEngine;
use coord_journal_api::frontier::{CheckpointPointerV1, LOCAL_CHECKPOINT_FORMAT_V1};
use coord_journal_api::stream::ShardId;
use coord_journal_api::{JournalRecordV1, RecordBody};
use coord_state::{Outcome, PlanLimits, plan};
use coord_storage::compaction::{GcBudget, GcDriver, GcTurn};
use coord_storage::journaled::{
    DurableCadence, JournalLimits, JournaledError, JournaledStore, RecoveryImage, TransitionKind,
};
use coord_storage::{Applier, JournaledDomain, Persistence, ViewBudget, build_read_view};
use coord_store_api::engine::LocalEngine;
use coord_store_testkit::journal::ModelJournal;
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::*;

use crate::commands::{ALICE, CLUSTER, Command, DOMAIN, NS, REPLICA, bootstrap, rev};

pub fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

/// A voter that crashes and starts again.
pub struct Voter<J: JournalEngine = ModelJournal, E: LocalEngine = ModelEngine> {
    domain: Option<Applier<JournaledDomain<J, E>>>,
    /// Whether it journals facts where it can.
    pub facts: bool,
    cadence: Option<DurableCadence>,
    boot: u8,
    /// What its published pointer names.
    pub image: RecoveryImage,
    /// Since when its commands have been decided by frame.
    pub log: Option<LogRowV1>,
    pub driver: GcDriver,
    /// How many records of facts it journaled.
    pub journaled: usize,
}

/// The store of a voter on its `boot`th boot.
pub fn open<J: JournalEngine, E: LocalEngine>(journal: J, boot: u8) -> JournaledStore<J, E> {
    let boot = BootId([boot; 16]);
    JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        boot,
        JournalLimits::default(),
    )
    .unwrap()
}

impl Voter {
    /// A voter of the testkit's models, after its first start.
    pub fn new(facts: bool, cadence: Option<DurableCadence>) -> Self {
        let mut voter = Voter::stopped(facts, cadence, 0, RecoveryImage::initial());
        voter
            .start(ModelJournal::new(), ModelEngine::new())
            .unwrap();
        voter.bootstrap();
        // Over what the bootstrap left.
        voter.restart().unwrap();
        voter
    }

    /// What the journal and the projection have after a crash.
    pub fn crash(&mut self) -> (ModelJournal, ModelEngine) {
        let (journal, mut engine) = self.stop();
        engine.crash_and_reopen();
        (journal, engine)
    }

    pub fn restart(&mut self) -> Result<(), JournaledError> {
        let (journal, engine) = self.crash();
        self.start(journal, engine)
    }

    /// The records that follow the published image.
    pub fn records(&self) -> Vec<JournalRecordV1> {
        let store = self.store();
        let stream = store.origin(DOMAIN).unwrap().stream;
        let records = store.journal().records(stream).iter();
        records
            .filter(|r| r.seq() > self.image.represented())
            .cloned()
            .collect()
    }

    /// Count the records of facts that the next image retires.
    pub fn count_facts(&mut self) {
        let facts = |r: &&JournalRecordV1| matches!(r.body(), RecordBody::ApplicationFacts { .. });
        self.journaled += self.records().iter().filter(facts).count();
    }
}

impl<J: JournalEngine, E: LocalEngine> Voter<J, E> {
    /// A voter that has had `boot` boots, and published `image` last.
    pub fn stopped(
        facts: bool,
        cadence: Option<DurableCadence>,
        boot: u8,
        image: RecoveryImage,
    ) -> Self {
        Voter {
            domain: None,
            facts,
            cadence,
            boot,
            image,
            log: None,
            driver: GcDriver::default(),
            journaled: 0,
        }
    }

    /// Put the rows that let the client do anything.
    pub fn bootstrap(&mut self) {
        let domain = self.domain();
        let base = domain.store().application_base();
        let batch = PersistBatch {
            barrier: domain.alloc().allocate(),
            base: Some(base),
            updates: bootstrap(),
        };
        let kind = TransitionKind::Application {
            position: base.execution_position.checked_next().unwrap(),
            revision: None,
            result_digest: Digest32([0; 32]),
        };
        domain.store_mut().submit(batch, kind).unwrap();
        domain.store_mut().lower().unwrap();
    }

    pub fn start(&mut self, journal: J, engine: E) -> Result<(), JournaledError> {
        self.boot += 1;
        let mut store = open(journal, self.boot);
        if let Some(cadence) = self.cadence {
            store.replay_projection(cadence)?;
        }
        let shard = ShardId::new(0).unwrap();
        store.validate_projection(DOMAIN, &engine, self.image.represented())?;
        store.attach_with_image(DOMAIN, shard, engine, self.image.clone())?;
        let base = store.application_base(DOMAIN).unwrap();
        let ballot = Ballot {
            epoch: base.configuration,
            number: 0,
            leader: REPLICA,
        };
        let domain = JournaledDomain::new(store, DOMAIN, ballot).expect("attached");
        let alloc = BarrierAllocator::new(inc(), BootId([self.boot; 16]));
        let mut applier = Applier::new(domain, alloc).unwrap();
        applier.journal_facts(self.facts);
        self.driver = GcDriver::new(GcBudget {
            max_examined: 16,
            max_deletes: 8,
            max_revisions: 16,
            ..GcBudget::default()
        });
        self.domain = Some(applier);
        Ok(())
    }

    /// End the boot.
    pub fn stop(&mut self) -> (J, E) {
        let domain = self.domain.take().unwrap();
        let journaled = domain.facts_journaled();
        assert_eq!(journaled.mismatch_at, None);
        if cfg!(debug_assertions) {
            assert_eq!(journaled.checked, journaled.records, "each is checked");
        }
        let store = domain.into_store().into_store();
        let (journal, mut engines) = store.into_parts();
        (journal, engines.pop().unwrap().1)
    }

    pub fn domain(&mut self) -> &mut Applier<JournaledDomain<J, E>> {
        self.domain.as_mut().unwrap()
    }

    pub fn store(&self) -> &JournaledStore<J, E> {
        self.domain.as_ref().unwrap().store().store()
    }

    /// An image of everything that is materialized, and a pointer to it.
    pub fn take_image(&self) -> (RecoveryImage, CheckpointPointerV1) {
        let store = self.store();
        let pointer = CheckpointPointerV1 {
            origin: store.origin(DOMAIN).unwrap(),
            represented: store.frontiers(DOMAIN).unwrap().materialized(),
            format: LOCAL_CHECKPOINT_FORMAT_V1,
            manifest_digest: Digest32([0x5a; 32]),
            checkpoint_id: Digest32([0x5b; 32]),
        };
        let image = store.recovery_image(DOMAIN).expect("nothing lent");
        (image, pointer)
    }

    pub fn publish(&mut self) {
        let (image, pointer) = self.take_image();
        let store = self.domain().store_mut().store_mut();
        store.publish_checkpoint(DOMAIN, &pointer).unwrap();
        self.image = image;
    }

    /// From here on a frame ballot decides, and its log has each command.
    pub fn decide_by_frame(&mut self) {
        let base = self.domain().store().application_base();
        let start = Place {
            position: base.execution_position,
            digest: Digest32([1; 32]),
        };
        self.log = Some(LogRowV1 {
            label: Ballot {
                epoch: base.configuration,
                number: 1,
                leader: REPLICA,
            },
            start,
            from: start,
            accepted: start,
            staged: None,
        });
    }

    /// Put the payloads of `commands` where the protocol does: in a row of the
    /// log, or each by its command.
    pub fn take_in(&mut self, commands: &[Command]) {
        let updates = self.rows_of(commands);
        self.protocol(updates);
    }

    /// The rows that have the payloads of `commands`.
    fn rows_of(&mut self, commands: &[Command]) -> Vec<StoreUpdate> {
        match self.log.as_mut() {
            Some(log) => {
                let entry = |(_, payload): &Command| LogEntry::Command(payload.clone());
                let row = EntriesRowV1 {
                    before: log.accepted.digest,
                    accepted: Some(log.label),
                    entries: commands.iter().map(entry).collect(),
                };
                let epoch = log.label.epoch;
                let at = log.accepted.position;
                log.accepted = log.accepted.after(&row.entries).unwrap();
                vec![
                    log_update(epoch, log).unwrap(),
                    entries_update(epoch, at, &row).unwrap(),
                ]
            }
            None => {
                let payload = |(id, payload): &Command| payload_update(id, payload).unwrap();
                commands.iter().map(payload).collect()
            }
        }
    }

    /// Journal a transition of the protocol.
    pub fn protocol(&mut self, updates: Vec<StoreUpdate>) {
        let domain = self.domain();
        let batch = PersistBatch {
            barrier: domain.alloc().allocate(),
            base: None,
            updates,
        };
        let kind = TransitionKind::Protocol;
        domain.store_mut().submit(batch, kind).unwrap();
        domain.store_mut().lower().unwrap();
    }

    /// Execute `commands`, which it took in, as one group. The projection has
    /// them after it if `materialize`, and only the journal if not.
    pub fn execute(&mut self, commands: &[Command], materialize: bool) -> Vec<AppliedOutcome> {
        let domain = self.domain();
        assert!(domain.begin_group());
        let apply = |(id, payload): &Command| domain.apply(*id, payload).unwrap();
        let outcomes = commands.iter().map(apply).collect();
        if materialize {
            domain.finish_group().unwrap();
        } else {
            domain.store_mut().store_mut().append_pending().unwrap();
        }
        outcomes
    }

    /// Take `commands` in and execute them.
    pub fn run(&mut self, commands: &[Command]) -> Vec<AppliedOutcome> {
        self.take_in(commands);
        self.execute(commands, true)
    }

    /// One turn of compaction.
    pub fn collect(&mut self) -> GcTurn {
        let domain = self.domain.as_mut().unwrap();
        self.driver.turn(domain.store_mut()).unwrap()
    }

    /// What a read of every key finds at each revision from the floor on.
    pub fn reads(&self) -> Vec<Outcome> {
        let reader = self.store().reader(DOMAIN).unwrap();
        let gated = reader.snapshot().unwrap();
        let (floor, _) = reader.kv_floors();
        let newest = gated.with_kv_index(|index| index.through()).unwrap();
        (floor.get().max(1)..=newest.map_or(0, KvRevision::get))
            .map(|at| {
                let op = CanonicalOperation::Range(RangeOp {
                    range: KeyRange::interval(b"a".to_vec(), b"z".to_vec()),
                    revision: Some(rev(at)),
                    limit: 0,
                    keys_only: false,
                    count_only: false,
                });
                let request = LogicalRequest::new(NS, op);
                let budget = ViewBudget::default();
                let view = build_read_view(&gated, NS, ALICE, &request, budget).unwrap();
                let plan = plan(&request, &view, &PlanLimits::default()).unwrap();
                plan.response.outcome
            })
            .collect()
    }
}
