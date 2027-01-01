//! `coordd`: parse strict configuration, report the composed roles and
//! the readiness requirements, and run. With `--check` it validates and
//! exits; otherwise it opens the store it already has, binds the
//! configured listeners and stays up. Consensus and serving arrive with
//! the later integration tasks, so a started process reports `Live` and
//! never `Ready`. Everything it prints is secret-safe.
//!
//! `coordd init` is separate on purpose: it creates a node's first
//! generation, and nothing else ever does. A daemon that created a store
//! when it failed to find one would turn a lost disk, an unmounted
//! volume or a mistyped path into a fresh, empty, valid node -- which
//! would then vote, having forgotten everything it had promised.
//!
//! Initialization also pins the genesis manifest it was run under, and
//! every later start requires the same one (see `genesis`): the manifest
//! is a file, and a node that re-adopted whatever the file said on each
//! start would vote by the operator's latest edit rather than by the
//! configuration every replica agreed on.

mod backup;
mod cpu;
mod delivery;
mod election;
mod enroll;
mod genesis;
mod leases;
mod membership;
mod peers;
mod redial;
mod renewal;
mod retire;
mod serve;
mod store;

use std::process::ExitCode;

use clap::Parser;
use coord_daemon::{Config, Diagnostics, Lifecycle, QuarantineReason, Readiness, bind_listeners};

/// The daemon's allocator (task-d60). A third of every voter's domain
/// thread was glibc's allocator and copies, spread over every phase of the
/// loop rather than one site: many small allocations that live a turn.
/// mimalloc's size-class heaps with thread-local caches serve those
/// without glibc's bin management (`_int_malloc`, `unlink_chunk`,
/// `malloc_consolidate`).
#[cfg(not(feature = "heap-profile"))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// task-d127's heap profile: jemalloc, whose sampling profiler attributes
/// live bytes by allocation site (`_RJEM_MALLOC_CONF=prof:true,...`: the
/// pinned build's symbols are prefixed, so plain `MALLOC_CONF` is ignored;
/// read with `jeprof`). Only for that reading; the daemon ships mimalloc.
#[cfg(feature = "heap-profile")]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[command(name = "coordd", about = "TupleSky node daemon (reference preview)")]
struct Cli {
    /// Path to the strict TOML configuration.
    #[arg(long)]
    config: std::path::PathBuf,
    /// Validate the configuration and exit without starting.
    #[arg(long)]
    check: bool,
    /// What to do. Omitted, the daemon serves.
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Create this node's first store generation, once.
    ///
    /// Deliberate and separate: nothing else creates a store, so a
    /// missing one is always reported rather than repaired.
    Init,
    /// Report what this node's credential is against committed
    /// membership, and when it has to be renewed. Starts nothing.
    ///
    /// The operator-facing answer to "why is this node not voting". A
    /// peer that refuses a binding tells the node only that it was
    /// refused, which is the right amount to tell it; replacing a node
    /// is done here, so the distinctions have to be available here.
    Inspect,
    /// Take a backup of this node's selected generation (task-59).
    ///
    /// The common state at the boundary this node has materialized, and
    /// nothing node-private: a backup restores a cluster, never a
    /// voter. The procedure is `docs/operations/disaster-recovery.md`.
    Backup {
        /// Directory to write the backup into. It must not already hold
        /// one.
        #[arg(long)]
        out: std::path::PathBuf,
    },
    /// Verify a backup without restoring it, and print its recovery
    /// point.
    Verify {
        /// The backup directory.
        #[arg(long)]
        dir: std::path::PathBuf,
    },
    /// Establish this node's first generation from a backup of another
    /// cluster.
    ///
    /// Not recovery: it creates a *new* cluster whose membership comes
    /// from this node's own genesis, and it requires a fencing
    /// attestation that the cluster the backup came from has been
    /// isolated. Read the runbook first.
    Restore {
        /// The backup directory.
        #[arg(long)]
        dir: std::path::PathBuf,
        /// The operator's fencing attestation.
        #[arg(long)]
        fencing: std::path::PathBuf,
        /// Print what the restore would do and write nothing.
        #[arg(long)]
        plan: bool,
    },
}

/// Write the domain's genesis policy: the trust rule its configured
/// issuer signs under, and the permissions its genesis grants.
///
/// Part of initializing the domain, not of serving it. Permission is
/// allow-only and a session exists only under a trust rule replicated
/// policy holds enabled, so a domain initialized without these could
/// establish no session and authorize no command -- and the command
/// that would write them would itself need a session to be authorized.
/// Every replica writes the same rows from the same configuration, as
/// it does the genesis membership.
///
/// It is not an execution: the batch carries no application base and
/// takes no execution position. Everything after genesis goes through
/// ordered replicated commands.
///
/// Idempotent, because it runs before the genesis pin and an
/// initialization that stopped after it and before the pin is finished
/// by running `init` again: a row the projection already holds with the
/// value it would write is not written a second time, so finishing
/// writes exactly the rows that are missing.
///
/// `features` are the rows of the features the manifest makes active from
/// genesis ([`genesis_feature_rows`]), written in the same batch.
fn write_genesis_policy(
    config: &Config,
    storage: &mut store::Storage,
    incarnation: coord_types::ids::ReplicaIncarnation,
    features: Vec<coord_core::effect::StoreUpdate>,
) -> Result<(), String> {
    use coord_storage::Persistence;
    use coord_store_api::engine::OrderedRead;

    let mut updates = features;
    if let Some(sts) = &config.sts {
        let rule = coord_daemon::config::identity_bytes(&sts.trust_rule)
            .ok_or("sts.trust_rule is not an identity")?;
        updates.push(
            coord_storage::policy::bootstrap_trust_rule(&coord_types::ids::TrustRuleId(rule))
                .map_err(|e| format!("the trust rule could not be encoded: {e:?}"))?,
        );
    }
    for grant in &config.grant {
        let principal = coord_daemon::config::identity_bytes(&grant.principal)
            .ok_or("grant.principal is not an identity")?;
        let namespace = coord_daemon::config::identity_bytes(&grant.namespace)
            .ok_or("grant.namespace is not an identity")?;
        updates.extend(
            coord_storage::policy::bootstrap_grant(
                coord_types::ids::PrincipalId(principal),
                coord_types::ids::NamespaceId(namespace),
            )
            .map_err(|e| format!("a genesis grant could not be encoded: {e:?}"))?,
        );
    }
    let wanted = updates.len();
    {
        let gated = storage
            .domain
            .reader()
            .snapshot()
            .map_err(|e| format!("the genesis policy could not be read: {e:?}"))?;
        let mut unread = None;
        updates.retain(
            |update| match gated.view().get(update.collection, &update.key) {
                Ok(held) => held != update.value,
                Err(e) => {
                    unread = Some(e);
                    true
                }
            },
        );
        if let Some(e) = unread {
            return Err(format!("the genesis policy could not be read: {e:?}"));
        }
    }
    let rows = updates.len();
    let present = wanted - rows;
    if updates.is_empty() {
        println!("genesis policy rows=0 present={present}");
        return Ok(());
    }
    let mut alloc = coord_core::outbox::BarrierAllocator::new(incarnation, storage.boot);
    storage
        .domain
        .submit(
            coord_core::effect::PersistBatch {
                barrier: alloc.allocate(),
                base: None,
                updates,
            },
            coord_storage::journaled::TransitionKind::Protocol,
        )
        .map_err(|e| format!("the genesis policy was refused: {e:?}"))?;
    // Durable before `init` reports success: a store that said it was
    // initialized and was not would serve a domain that trusts nothing,
    // and nothing later writes these rows.
    for _ in 0..8 {
        if storage.domain.queued() == 0 && storage.domain.unmaterialized() == 0 {
            break;
        }
        let lowered = storage
            .domain
            .lower()
            .map_err(|e| format!("the genesis policy could not be made durable: {e:?}"))?;
        if lowered.indeterminate {
            storage
                .domain
                .reconcile()
                .map_err(|e| format!("the genesis policy could not be resolved: {e:?}"))?;
        }
    }
    if storage.domain.queued() > 0 || storage.domain.unmaterialized() > 0 {
        return Err("the genesis policy did not become durable".into());
    }
    println!("genesis policy rows={rows} present={present}");
    Ok(())
}

/// The rows of the features `manifest` makes active from genesis
/// (task-d121, design Section 10.2): the activation record every voter
/// writes alike, from the manifest's own voters and epoch, and this
/// replica's support row where it is one of them. None where it names
/// none.
fn genesis_feature_rows(
    manifest: &coord_membership::genesis::GenesisManifest,
    replica: coord_types::ids::ReplicaId,
) -> Result<Vec<coord_core::effect::StoreUpdate>, String> {
    use coord_membership::genesis::GenesisManifest;
    let features = manifest
        .genesis_features()
        .map_err(|e| format!("the genesis manifest's features: {e:?}"))?;
    let (Some(cluster), Some(domain), Some(epoch)) = (
        manifest.cluster_id(),
        manifest.domain_id(),
        manifest.config_epoch(),
    ) else {
        return Err("the genesis manifest does not name its domain".into());
    };
    let seeds = manifest
        .voters
        .iter()
        .map(|seed| GenesisManifest::voter(seed).map(|(node, _, _)| node))
        .collect::<Option<std::collections::BTreeSet<_>>>()
        .ok_or("the genesis manifest names a voter it cannot parse")?;
    let voters = coord_consensus::quorum::EpochVoters::new(epoch, seeds)
        .ok_or("the genesis manifest names no voters")?;
    coord_checkpoint::feature::genesis_rows(cluster, domain, &voters, replica, &features)
        .map_err(|e| format!("the genesis features: {e}"))
}

/// Finish initializing `opened`: attach it, write the genesis policy
/// that is missing, and pin the genesis manifest -- in that order.
///
/// The pin is the last durable step, and it is what makes a store an
/// initialized one: a start refuses a store with no pin, and `coordd
/// init` finishes one. So an initialization that stops anywhere before
/// the pin leaves a store that is refused and finished, and every step
/// before it can be run again -- attaching is what every start does,
/// and the policy writes only the rows the projection does not already
/// hold. Pinned first, a stop before the policy left a store that was
/// initialized as far as every check could tell, trusted nothing and
/// granted nothing, and that `init` refused as already initialized.
///
/// The pin is written on the generation while it is not attached, as
/// every start checks it, so the storage the policy was written through
/// is closed and the store opened again for it.
fn finish_initialization(
    config: &Config,
    placed: &membership::Placed,
    opened: store::Opened,
) -> Result<std::path::PathBuf, String> {
    let directory = {
        let mut storage = opened.attach().map_err(|e| e.to_string())?;
        let features = genesis_feature_rows(&placed.manifest, placed.replica)?;
        write_genesis_policy(config, &mut storage, placed.incarnation, features)?;
        storage.generation
    };
    let mut reopened = store::open_storage(
        config,
        store::Intent::Serve,
        placed.membership.cluster(),
        placed.membership.domain(),
        placed.replica,
        placed.incarnation,
    )
    .map_err(|e| e.to_string())?;
    genesis::check(
        &mut reopened.generation,
        &placed.manifest,
        genesis::Intent::Initialize,
    )
    .map_err(|e| e.to_string())?;
    Ok(directory)
}

/// `coordd init` under a restored successor's genesis, one that names the
/// backup it restores (#390).
///
/// Such a node's store is made by `coordd restore` and by nothing else.
/// An `init`ed one would start empty, below the backup's boundary, and a
/// majority of them with the genesis's first voter among them is a new,
/// empty cluster that serves a state without the restored keys. So `init`
/// creates no store here. It only finishes a restore that stopped before
/// its pin, as it finishes an initialization: the store must be there,
/// unpinned, and hold a restore receipt from the cluster the genesis
/// names as abandoned.
fn init_restored(
    config: &Config,
    placed: &membership::Placed,
    marker: &coord_membership::RestoreMarker,
) -> ExitCode {
    let names = format!(
        "this node's genesis names a restore from cluster {} of backup {}",
        marker.abandoned, marker.backup
    );
    let refused = |why: String| {
        eprintln!("{why}");
        ExitCode::from(2)
    };
    let opened = store::open_storage(
        config,
        store::Intent::Serve,
        placed.membership.cluster(),
        placed.membership.domain(),
        placed.replica,
        placed.incarnation,
    );
    let mut opened = match opened {
        Ok(opened) => opened,
        Err(store::StoreError::NotInitialized { .. }) => {
            return refused(format!(
                "{names}: its store is made by `coordd restore` with that backup, \
                 not by `coordd init`, which would make an empty voter below the \
                 backup's boundary"
            ));
        }
        Err(e) => return refused(e.to_string()),
    };
    if genesis::unfinished(&mut opened.generation) != Some(true) {
        return refused(format!(
            "{names}, and this node's store is already initialized: there is \
             nothing for `coordd init` to finish"
        ));
    }
    let receipt = {
        use coord_store_api::engine::{LocalEngine, SnapshotSource};
        opened
            .generation
            .engine()
            .reader()
            .snapshot()
            .map_err(|e| e.to_string())
            .and_then(|view| coord_checkpoint::restored_baseline(&view).map_err(|e| e.to_string()))
    };
    match receipt {
        Ok(Some(receipt)) if Some(receipt.source) == marker.abandoned_id() => {}
        Ok(Some(receipt)) => {
            return refused(format!(
                "{names}, and this node's store was restored from cluster {}",
                coord_membership::genesis::hex_id(receipt.source.as_bytes())
            ));
        }
        Ok(None) => {
            return refused(format!(
                "{names}, and this node's store holds no restore: it was not made \
                 by `coordd restore`"
            ));
        }
        Err(e) => return refused(format!("this node's restore receipt cannot be read: {e}")),
    }
    match finish_initialization(config, placed, opened) {
        Ok(directory) => {
            println!("initialized {}", directory.display());
            ExitCode::SUCCESS
        }
        Err(e) => refused(e),
    }
}

/// Whether this node's genesis names the restore being planned: a
/// successor's genesis names the backup it restores and the cluster its
/// attestation abandons, and a restore under any other is refused
/// (#390). Without the marker, `coordd init` would make an empty voter
/// under the same genesis as the restored ones.
fn genesis_names(
    manifest: &coord_membership::GenesisManifest,
    plan: &coord_checkpoint::RestorePlan,
) -> Result<(), String> {
    let expected = coord_membership::RestoreMarker::new(plan.source, &plan.backup);
    match &manifest.restores {
        Some(named) if *named == expected => Ok(()),
        Some(named) => Err(format!(
            "this restore is refused: this node's genesis names a restore from \
             cluster {} of backup {}, and this one is from cluster {} of backup {}",
            named.abandoned, named.backup, expected.abandoned, expected.backup
        )),
        None => Err(format!(
            "this restore is refused: this node's genesis does not name it. A \
             successor's genesis manifest names the backup it restores, at \
             protocol version {}, so that `coordd init` refuses to make an empty \
             voter beside restored ones: \"restores\": {{\"abandoned\": \"{}\", \
             \"backup\": \"{}\"}}",
            coord_membership::RESTORE_PROTOCOL_VERSION,
            expected.abandoned,
            expected.backup
        )),
    }
}

/// The genesis check a backup's open and attach run on the generation
/// each would select (Codex review on #212): the backup is taken under
/// the genesis the store was initialized with.
fn backup_pin(
    engine: &mut coord_storage_redb::RedbEngine,
    config: &Config,
    placed: &membership::Placed,
) -> Result<(), store::StoreError> {
    genesis::check_engine(engine, &placed.manifest, genesis::Intent::Serve)
        .map(|_| ())
        .map_err(|e| store::StoreError::Refused {
            root: config
                .state
                .root_path(&config.state_directory)
                .display()
                .to_string(),
            reason: e.to_string(),
        })
}

/// How an inspection reports a credential. Bounded words, never keys.
fn credential_state(change: &coord_membership::CredentialChange) -> String {
    use coord_membership::CredentialChange as C;
    match change {
        C::Renewal => "renewal".into(),
        C::UncommittedKey => "uncommitted-key".into(),
        C::RequiresCommit {
            committed,
            presented,
        } => format!(
            "requires-commit committed={} presented={}",
            committed.get(),
            presented.get()
        ),
        C::Stale {
            committed,
            presented,
        } => format!(
            "stale committed={} presented={}",
            committed.get(),
            presented.get()
        ),
        C::NotAVoter => "not-a-voter".into(),
    }
}

/// How an inspection reports a renewal decision.
fn renewal_state(renewal: &coord_node_issuer::Renewal) -> String {
    match renewal {
        coord_node_issuer::Renewal::Wait { until } => format!("wait until={until}"),
        coord_node_issuer::Renewal::Due => "due".into(),
        coord_node_issuer::Renewal::Expired => "expired".into(),
    }
}

/// What a backup says about itself: where it came from and what its
/// recovery point is. Printed before anything is decided, because the
/// recovery point is the number an operator reconciles against callers
/// and not an implementation detail.
fn report_backup(manifest: &coord_checkpoint::BackupManifestV1) {
    println!(
        "backup source={} domain={} configuration={} taken_at={}",
        short(&manifest.source.0),
        short(&manifest.domain.0),
        manifest.configuration.get(),
        manifest.taken_at,
    );
    println!(
        "recovery_point position={} revision={} retention_floor={} root={}",
        manifest.boundary.execution_position.get(),
        manifest.boundary.kv_revision.get(),
        manifest.boundary.retention_floor.get(),
        hex16(&manifest.root.0),
    );
    // What a successor's genesis manifest names of this backup, whole,
    // in the manifest's own encoding (#390).
    let marker = coord_membership::RestoreMarker::new(manifest.source, &manifest.root);
    println!(
        "successor genesis restores abandoned={} backup={}",
        marker.abandoned, marker.backup
    );
}

/// The first eight bytes of a digest, for a line an operator reads.
/// A format's versions for the build line: the one it reads and writes,
/// when its window is one version wide, or else `oldest..newest`, the
/// versions it reads.
fn versions(f: coord_types::formats::Format) -> String {
    let w = f.window();
    if w.oldest == w.newest {
        w.current.to_string()
    } else {
        format!("{}..{}", w.oldest, w.newest)
    }
}

fn hex16(bytes: &[u8; 32]) -> String {
    bytes[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// How the restore disposes of one class of state.
fn disposition(d: coord_checkpoint::Disposition) -> &'static str {
    use coord_checkpoint::Disposition as D;
    match d {
        D::RestoredAtBoundary => "restored-at-boundary",
        D::NotCarried => "not-carried",
        D::Invalidated => "invalidated",
        D::Revoked => "revoked",
        D::Resynchronized => "resynchronized",
    }
}

/// Plan, and where asked, carry out a restore into this node's first
/// generation (task-59).
///
/// The successor cluster is this node's own committed one: the operator
/// has already established the new cluster's genesis and credentials,
/// and the restore fills its first generation instead of `init`
/// creating an empty one. Nothing here can establish that the old
/// cluster was isolated, so the attestation is required and checked
/// against the exact backup.
fn restore(
    config: &Config,
    placed: &membership::Placed,
    dir: &std::path::Path,
    fencing: &std::path::Path,
    plan_only: bool,
) -> ExitCode {
    let held = match backup::read(dir) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let attestation = match backup::fencing(fencing) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    report_backup(&held.manifest);
    let configuration = placed.membership.epoch();
    let plan = match backup::plan(
        &held,
        placed.membership.cluster(),
        configuration,
        &attestation,
    ) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    if let Err(e) = genesis_names(&placed.manifest, &plan) {
        eprintln!("{e}");
        return ExitCode::from(2);
    }
    println!(
        "restore source={} successor={} configuration={}",
        short(&plan.source.0),
        short(&plan.successor.0),
        plan.configuration.get(),
    );
    println!(
        "disposition kv={} retries={} configurations={} sessions={} leases={} watches={}",
        disposition(plan.kv),
        disposition(plan.retries),
        disposition(plan.configurations),
        disposition(plan.sessions),
        disposition(plan.leases),
        disposition(plan.watches),
    );
    if plan_only {
        println!("restore planned only; nothing was written");
        return ExitCode::SUCCESS;
    }
    // The restore creates this node's first generation, exactly as
    // `init` would, and fills it before anything attaches it to the
    // journal. That window is the only one in which a whole store's
    // worth of rows may be written directly: afterwards a projection
    // has frontiers, and writing behind them is what quarantines a
    // node.
    //
    // The generation is filled while staged and selected only after the
    // callback returns `Ok`, which is after the restore's last
    // transaction has committed the receipt; the journal is created
    // after that. So a restore that fails, in this process or by the
    // process dying, leaves no selected generation and no journal: the
    // node refuses to serve it and the restore can be run again. The
    // callback's error is reported *as* the storage failure, so the
    // error an operator reads is the restore's own; returning `Ok` here
    // and reporting the failure afterwards would select the partial
    // generation first.
    let mut outcome = None;
    let storage = store::open_storage_with(
        config,
        store::Intent::Initialize,
        placed.membership.cluster(),
        placed.membership.domain(),
        placed.replica,
        placed.incarnation,
        |engine| match backup::carry_out(engine, &held, &plan, &attestation) {
            Ok(restored) => {
                outcome = Some(restored);
                Ok(())
            }
            Err(e) => Err(store::StoreError::Refused {
                root: config
                    .state
                    .root_path(&config.state_directory)
                    .display()
                    .to_string(),
                reason: e.to_string(),
            }),
        },
    );
    let opened = match storage {
        Ok(o) => o,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let Some(restored) = outcome else {
        eprintln!("the restore never reached this node's projection");
        return ExitCode::from(2);
    };
    // The rest is `init`'s, in `init`'s order: attach, the successor's
    // own genesis policy, and the successor's genesis pinned last. The
    // backup deliberately carried no policy -- the old cluster's trust
    // rules and permissions are its authority, not this one's -- and a
    // restore that stops anywhere before the pin leaves a store a start
    // refuses and `coordd init` finishes, with the restored rows in it.
    // Pinned before the policy, a stop between the two left a restored
    // node that served, trusting nothing and granting nothing, and that
    // nothing would finish.
    let directory = match finish_initialization(config, placed, opened) {
        Ok(directory) => directory,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    println!(
        "restored rows={} detached={} commits={} into {}",
        restored.receipt.rows,
        restored.receipt.detached,
        restored.commits,
        directory.display(),
    );
    for (collection, rows) in &restored.receipt.dropped {
        println!("dropped collection={collection} rows={rows}");
    }
    ExitCode::SUCCESS
}

/// Print this node's bounded metrics snapshot (task-61).
///
/// Built from what the store already measures rather than from a
/// parallel set of counters: a second accounting of the same work is a
/// second thing that can be wrong, and the one an operator reads would
/// be the one nobody validates.
fn report_metrics(
    roles: &coord_daemon::role::RoleSet,
    storage: &store::Storage,
    domain: coord_types::ids::DomainId,
) {
    let recorder = serve::recorder(roles.votes());
    // The boot's replay has happened by now, so the first snapshot has
    // its one recovery sample (task-d55).
    if let Some(replayed) = storage.domain.store().replayed(domain) {
        use coord_daemon::metrics::Stage;
        recorder.entered(Stage::Recovery);
        recorder.completed(Stage::Recovery, replayed.took);
    }
    use coord_daemon::metrics::{
        Frontiers, Lane, LaneReading, Measure, MetricsSnapshot, ShardIndex, ShardReading,
        Unavailable,
    };

    let frontiers = match storage.domain.store().frontiers(domain) {
        Some(held) => Measure::Observed(Frontiers {
            journal: held.durable().get(),
            materialized: held.materialized().get(),
            checkpoint: held.checkpoint().get(),
            projection_durable: coord_storage::Persistence::projection_durable(&storage.domain)
                .map(|seq| seq.get()),
        }),
        // A domain whose projection is not attached has no frontiers to
        // report, and saying so is the point: three zeroes would read
        // as an empty but healthy store.
        None => Measure::Unavailable(Unavailable::Quarantined),
    };
    // The transport does not account per lane in this build, so every
    // lane reading is "not instrumented", the same as on the shutdown
    // snapshot: "no samples" would claim a measurement, and a zero
    // count that the lane carried nothing.
    let lanes = Lane::ALL
        .iter()
        .map(|lane| LaneReading {
            lane: *lane,
            queue_wait: Measure::Unavailable(Unavailable::NotInstrumented),
            credit_wait: Measure::Unavailable(Unavailable::NotInstrumented),
            frames: Measure::Unavailable(Unavailable::NotInstrumented),
            refused: Measure::Unavailable(Unavailable::NotInstrumented),
            headroom: Measure::Unavailable(Unavailable::NoBound),
        })
        .collect();
    // Shard zero for the single-domain preview; task-j07 is where a
    // node spreads domains over a shard set and reports each.
    let shards = ShardIndex::new(0)
        .map(|shard| {
            vec![ShardReading {
                shard,
                headroom: Measure::Unavailable(Unavailable::NoBound),
                pressure_permille: Measure::Unavailable(Unavailable::NoBound),
            }]
        })
        .unwrap_or_default();
    let snapshot = MetricsSnapshot {
        // Nothing has been recorded before the first turn, but which
        // stages this daemon records is already known, and the ones it
        // does not are stated as such rather than as zeroes.
        stages: recorder.snapshot_stages(roles),
        lanes,
        shards,
        durability: Measure::Unavailable(Unavailable::NotInstrumented),
        frontiers,
        view_age: Measure::Unavailable(Unavailable::NotInstrumented),
        engine_pressure: Measure::Unavailable(Unavailable::NoBound),
        // Before the first turn there is a cost to report only where a
        // voter will run, and it has executed nothing yet: the counts
        // the serving loop prints start from this point (task-d45).
        cost: if roles.votes() {
            Measure::Unavailable(Unavailable::NoSamples)
        } else {
            Measure::Unavailable(Unavailable::NotThisRole)
        },
        // No connection is open before the first turn, and the frontend
        // has offered nothing.
        paths: Vec::new(),
        paths_unreported: 0,
        offers: coord_daemon::metrics::Offers::default(),
    };
    match serde_json::to_string(&snapshot) {
        Ok(rendered) => println!("metrics {rendered}"),
        Err(e) => eprintln!("the metrics snapshot could not be rendered: {e}"),
    }
}

/// Key the consensus machines' digest maps (task-d60, step 3) from the
/// operating system's randomness, through the standard library's own
/// randomly keyed hasher, before any machine is built: a caller who
/// cannot learn the key cannot pick identities that share a bucket.
fn seed_digest_maps() {
    use std::hash::{BuildHasher, RandomState};
    let state = RandomState::new();
    coord_consensus::digest::seed(state.hash_one(0u64), state.hash_one(1u64));
}

fn main() -> ExitCode {
    seed_digest_maps();
    let cli = Cli::parse();
    let text = match std::fs::read_to_string(&cli.config) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("cannot read config: {e}");
            return ExitCode::from(2);
        }
    };
    let config = match Config::parse(&text) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("invalid configuration: {e:?}");
            return ExitCode::from(2);
        }
    };
    let roles = config.role_set().expect("validated");
    let lifecycle = Lifecycle::new(roles.clone());
    let diagnostics = Diagnostics::snapshot(&roles, &lifecycle, 0);
    println!(
        "coordd domain={} roles={:?} phase={} votes={}",
        config.domain,
        diagnostics.roles,
        diagnostics.phase,
        roles.votes()
    );
    // Inspecting comes before placement. `place` refuses to continue
    // when the committed configuration does not name this certificate as
    // a voter -- which is exactly the state an operator runs `inspect`
    // to understand. The operator-facing answer to "why is this node not
    // voting" has to be available precisely when the node cannot serve.
    if let Some(Command::Inspect) = cli.command {
        // The policy the serving loop runs, so the due point reported
        // here is the one the node acts on.
        let policy = renewal::policy(config.renewal.as_ref());
        return match membership::inspect(
            &config.cluster_manifest,
            &config.genesis_admin_key,
            &config.identity.node_certificate,
            now_seconds(),
            &policy,
        ) {
            Ok(report) => {
                println!(
                    "credential replica={} incarnation={} role={:?} state={}",
                    short(&report.replica.0),
                    report.incarnation.get(),
                    report.role,
                    // A non-voter naming a voter is refused for its role,
                    // whatever its generation and key say.
                    if report.names_a_voter {
                        "names-a-committed-voter".to_owned()
                    } else {
                        credential_state(&report.credential)
                    },
                );
                println!(
                    "leaf issued_at={} expires_at={} renewal={} driver={}",
                    report.leaf.issued_at,
                    report.leaf.expires_at,
                    renewal_state(&report.renewal),
                    if config.renewal.is_some() {
                        "configured"
                    } else {
                        "not-configured"
                    },
                );
                // The collector's leaf, where this process holds one: it
                // is renewed under the same section and ends serving the
                // same way (task-d02).
                if let Some(path) = &config.identity.collector_certificate {
                    match membership::inspect_leaf(path, now_seconds(), &policy) {
                        Ok((leaf, renewal)) => println!(
                            "collector leaf issued_at={} expires_at={} renewal={} driver={}",
                            leaf.issued_at,
                            leaf.expires_at,
                            renewal_state(&renewal),
                            if config.renewal.is_some() {
                                "configured"
                            } else {
                                "not-configured"
                            },
                        ),
                        Err(e) => {
                            eprintln!("{e}");
                            return ExitCode::from(2);
                        }
                    }
                }
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{e}");
                ExitCode::from(2)
            }
        };
    }

    // What this build is, before it opens anything (task-60). Formats
    // are what it reads and writes; features are what the cluster may
    // have turned on. An operator reconciling a mixed fleet reads this
    // line on every node and compares it. A format whose window is wider
    // than one version prints the versions it reads, `oldest..newest`:
    // the journal's `1..2` says this build reads what its successor
    // writes, so a voter can go back to it (the batching-rule doc's
    // 10.7, step 1a). The journal's written version is given beside it,
    // since a build and its successor read the same window and differ in
    // what they write.
    println!(
        "build schema={} journal={} journal_writes={} shared_checkpoint={} local_checkpoint={} backup={} features={}",
        versions(coord_types::formats::Format::StoreSchema),
        versions(coord_types::formats::Format::JournalRecord),
        coord_types::formats::Format::JournalRecord.current(),
        versions(coord_types::formats::Format::SharedCheckpoint),
        versions(coord_types::formats::Format::LocalCheckpoint),
        versions(coord_types::formats::Format::Backup),
        coord_types::formats::Supported::features()
            .iter()
            .map(|f| f.name())
            .collect::<Vec<_>>()
            .join(","),
    );

    // Verifying a backup reads no store at all, and it comes before
    // placement for the same reason inspecting does: an operator checks
    // a backup from anywhere, including from a machine whose own store
    // is the one that was lost and from one that is a voter of no
    // cluster at all. Nothing about a backup's integrity depends on who
    // is asking.
    if let Some(Command::Verify { dir }) = &cli.command {
        return match backup::read(dir) {
            Ok(held) => {
                report_backup(&held.manifest);
                println!("backup verified chunks={}", held.chunks.len());
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{e}");
                ExitCode::from(2)
            }
        };
    }

    // Who this node is, from the genesis manifest and from its own
    // certificate. Nothing here invents an identity: a node that could
    // be told who it was could be told it was somebody else.
    let placed = match membership::place(
        &config.cluster_manifest,
        &config.genesis_admin_key,
        &config.identity.node_certificate,
        roles.votes(),
    ) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    // The identity above was read out of the certificate, so the
    // certificate has to be one this domain issued, held by this
    // process, before any store is opened under it: a self-signed leaf
    // claiming a voter's node URI would otherwise open that voter's store.
    let identity = match coord_daemon::load_identity(
        &config.identity,
        placed.membership.cluster(),
        placed.membership.domain(),
        Vec::new(),
        coord_transport::Class::Api,
        Some(placed.replica),
    )
    .and_then(|identity| {
        coord_daemon::verify_identity(&identity, &config.identity).map(|()| identity)
    }) {
        Ok(identity) => identity,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    println!(
        "node replica={} incarnation={} role={:?} voters={}",
        short(&placed.replica.0),
        placed.incarnation.get(),
        placed.role,
        placed.membership.voters().count()
    );

    if let Some(Command::Init) = cli.command {
        if let Some(marker) = &placed.manifest.restores {
            return init_restored(&config, &placed, marker);
        }
        let opened = store::open_storage(
            &config,
            store::Intent::Initialize,
            placed.membership.cluster(),
            placed.membership.domain(),
            placed.replica,
            placed.incarnation,
        );
        let opened = match opened {
            Ok(opened) => opened,
            // An initialization that created the projection and stopped
            // before it pinned the manifest is finished here rather than
            // refused: the store has never been served, since a start
            // refuses an unpinned one, so there is no history to lose, and
            // refusing both commands would leave the node with no way
            // forward but deleting its store by hand. (One that stopped
            // before the projection existed at all is finished by
            // `store::open_storage` itself, which reuses the journal it
            // left.)
            Err(already @ store::StoreError::AlreadyInitialized { .. }) => {
                match store::open_storage(
                    &config,
                    store::Intent::Serve,
                    placed.membership.cluster(),
                    placed.membership.domain(),
                    placed.replica,
                    placed.incarnation,
                )
                .ok()
                .and_then(|mut opened| {
                    (genesis::unfinished(&mut opened.generation) == Some(true)).then_some(opened)
                }) {
                    Some(opened) => opened,
                    None => {
                        eprintln!("{already}");
                        return ExitCode::from(2);
                    }
                }
            }
            Err(e) => {
                eprintln!("{e}");
                return ExitCode::from(2);
            }
        };
        // The genesis policy and then the pin, the pin last: an
        // initialization that stops at any point before it is refused by
        // a start and finished here.
        return match finish_initialization(&config, &placed, opened) {
            Ok(directory) => {
                println!("initialized {}", directory.display());
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{e}");
                ExitCode::from(2)
            }
        };
    }

    if let Some(Command::Backup { out }) = &cli.command {
        // A backup is taken from this node's store as a start opens it:
        // under the genesis it was initialized with, and with the
        // journal's suffix replayed into the projection.
        // The genesis is checked before the generation is selected or
        // attached, so a refused one changes nothing (Codex review on
        // #212).
        let opened = store::open_storage_with(
            &config,
            store::Intent::Serve,
            placed.membership.cluster(),
            placed.membership.domain(),
            placed.replica,
            placed.incarnation,
            |engine| backup_pin(engine, &config, &placed),
        )
        .and_then(|opened| {
            opened
                .leaving_segments()
                .attach_checked(|engine| backup_pin(engine, &config, &placed))
        });
        return match opened {
            Ok(storage) => {
                let origin = coord_checkpoint::export::CheckpointOrigin {
                    cluster: placed.membership.cluster(),
                    domain: placed.membership.domain(),
                };
                // Through the read gate: the retry window is in the
                // recovery map, which a raw snapshot of the projection
                // does not read (task-d117, step 3).
                let gated = {
                    use coord_storage::Persistence;
                    match storage.domain.reader().snapshot() {
                        Ok(gated) => gated,
                        Err(e) => {
                            eprintln!("this node's domain could not be read to back up: {e:?}");
                            return ExitCode::from(2);
                        }
                    }
                };
                match backup::take(gated.view(), origin, out, now_seconds()) {
                    Ok(manifest) => {
                        report_backup(&manifest);
                        println!("backup written {}", backup::describe(out).display());
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("{e}");
                        ExitCode::from(2)
                    }
                }
            }
            Err(e) => {
                eprintln!("{e}");
                ExitCode::from(2)
            }
        };
    }

    if let Some(Command::Restore { dir, fencing, plan }) = &cli.command {
        return restore(&config, &placed, dir, fencing, *plan);
    }

    // Renewal is settled before anything is opened (task-d02), and before
    // `--check` answers. A configuration that names an issuer this node
    // cannot use stops it here, not at the due point hours into serving;
    // and the report says when this leaf ends and whether anything will
    // renew it, because an operator reading a startup report is the one
    // who has to know that a node without renewal goes out at `notAfter`.
    //
    // Every leaf this process presents is settled the same way: the
    // node's, and the collector's where it holds one. Each is renewed
    // where `[renewal]` is configured, under the same section and each
    // under its own key, and each ends this node's serving at its
    // `notAfter` either way (task-d02).
    let coord_transport::LocalIdentity {
        chain,
        key,
        roots,
        api_client,
        ..
    } = identity;
    let mut renewings = Vec::new();
    let mut leaf_ends = Vec::new();
    let mut leaves = vec![(
        serve::Principal::Node,
        enroll::Credential::of(chain, key, roots.clone()),
        config.identity.node_certificate.as_str(),
        roles.votes(),
    )];
    if let (Some(collector), Some(path)) = (api_client, &config.identity.collector_certificate) {
        leaves.push((
            serve::Principal::Collector,
            enroll::Credential::of(collector.chain, collector.key, roots.clone()),
            path.as_str(),
            // A collector's leaf names the node's identity as `Frontend`:
            // it is never a voter's key, and committed membership has
            // nothing to say about it.
            false,
        ));
    }
    for (principal, credential, certificate, votes) in leaves {
        let credential = match credential {
            Ok(c) => c,
            Err(e) => {
                eprintln!("{e}");
                return ExitCode::from(2);
            }
        };
        // The node's leaf was verified above and is what this node is;
        // the collector's has to be shown to be this node's, or a leaf
        // for another node would be presented, and renewed, as ours.
        if principal == serve::Principal::Collector
            && let Err(why) = enroll::collector_for(
                &credential,
                placed.membership.cluster(),
                placed.membership.domain(),
                placed.replica,
                placed.incarnation,
            )
        {
            eprintln!(
                "the collector certificate at {certificate} is not this node's collector: {why}"
            );
            return ExitCode::from(2);
        }
        leaf_ends.push((principal, credential.leaf.expires_at));
        match &config.renewal {
            Some(section) => {
                let enroller = match enroll::Enroller::new(
                    section,
                    certificate,
                    placed.membership.clone(),
                    votes,
                ) {
                    Ok(e) => e,
                    Err(e) => {
                        eprintln!("{e}");
                        return ExitCode::from(2);
                    }
                };
                let renewing = serve::Renewing::new(
                    principal,
                    enroller,
                    credential,
                    renewal::policy(Some(section)),
                );
                println!("{}", renewing.describe(now_seconds().saturating_mul(1000)));
                renewings.push(renewing);
            }
            None => println!(
                "{} not-configured issued_at={} expires_at={}",
                principal.label(),
                credential.leaf.issued_at,
                credential.leaf.expires_at
            ),
        }
    }
    if cli.check {
        return ExitCode::SUCCESS;
    }
    // Without --check the daemon starts: it binds what the configuration
    // names and stays up. Validating and exiting successfully either way
    // meant `coordd` never ran at all, and said nothing about it.
    let mut lifecycle = lifecycle;
    // The store is opened before a listener exists. A process that bound
    // first would accept connections it could not serve, and a caller
    // cannot tell that from one it is merely slow to answer.
    let booting = std::time::Instant::now();
    // The store is this node's only under the manifest it was
    // initialized with. Anything else -- another set of voters, another
    // policy, under the same cluster and domain -- is a genesis
    // quarantine, not a new configuration to adopt. It is settled on the
    // projection before the journal replays anything into it, and before
    // a reinstalled generation is selected, so a refused start leaves
    // the selection and the earlier generations as they were (Codex
    // review on #212).
    //
    // The store's identity (task-d121, C1) is read from the pin on the
    // generation that is attached: the one the open selects, or the one
    // it reinstalls for an unreadable projection, or the one the attach
    // reinstalls for an invalid one. Each runs the check on its own
    // engine before it is selected, and the last to run names it.
    let mut pin = genesis::PinCheck::new(
        &placed.manifest,
        config
            .state
            .root_path(&config.state_directory)
            .display()
            .to_string(),
    );
    let opened = store::open_storage_with(
        &config,
        store::Intent::Serve,
        placed.membership.cluster(),
        placed.membership.domain(),
        placed.replica,
        placed.incarnation,
        |engine| pin.check(engine),
    );
    let opened = match opened {
        Ok(o) => o,
        Err(e) => {
            let reason = pin.refused.as_ref().map_or(
                QuarantineReason::Disk,
                genesis::GenesisError::quarantine_reason,
            );
            lifecycle.quarantine(reason);
            match &pin.refused {
                Some(genesis) => eprintln!("{genesis}"),
                None => eprintln!("{e}"),
            }
            return ExitCode::from(2);
        }
    };
    let attaching = std::time::Instant::now();
    let storage = match opened.attach_checked(|engine| pin.check(engine)) {
        Ok(s) => s,
        Err(e) => {
            let reason = pin.refused.as_ref().map_or(
                QuarantineReason::Disk,
                genesis::GenesisError::quarantine_reason,
            );
            lifecycle.quarantine(reason);
            match &pin.refused {
                Some(genesis) => eprintln!("{genesis}"),
                None => eprintln!("{e}"),
            }
            return ExitCode::from(2);
        }
    };
    // Every serve path ran the check on the generation it selects.
    let Some(store_instance) = pin.store_instance else {
        lifecycle.quarantine(QuarantineReason::Disk);
        eprintln!("the store's identity was not read from its genesis pin");
        return ExitCode::from(2);
    };
    // Attaching is where the journal's frontier and the projection's are
    // checked against each other and the journal's suffix is replayed
    // into the projection. It has happened by now, which is what makes
    // the next line true rather than hopeful.
    println!(
        "storage projection={} journaled_through={:?} owed={} baseline={}",
        storage.generation.display(),
        storage
            .domain
            .store()
            .frontiers(placed.membership.domain())
            .map(|f| f.durable().get()),
        storage
            .domain
            .store()
            .unmaterialized(placed.membership.domain()),
        // What this node would recover from, and that it loads: the
        // image was opened above, before the domain was attached.
        storage.baseline.as_ref().map_or(0, |p| p.represented.get()),
    );
    // How long the restart's replay took, and over how much (task-d55).
    // `owed=0` above says the replay is complete, not what it cost, and
    // under the replay profile it is the price of every working commit a
    // crash lost. The attach's own time is beside it: a reinstall from
    // the baseline's image is in it and not in the replay.
    let replayed = storage.domain.store().replayed(placed.membership.domain());
    if let Some(replayed) = &replayed {
        println!(
            "replayed records={} from={} through={} took_ms={:.1} attach_ms={:.1}",
            replayed.records(),
            replayed.from.get(),
            replayed.through.get(),
            replayed.took.as_secs_f64() * 1000.0,
            attaching.elapsed().as_secs_f64() * 1000.0,
        );
    }
    // The bounded snapshot (task-61), on the startup report where an
    // operator already looks. Rendered whole: every field is a number
    // or a frozen enum, so there is nothing in it to redact, and every
    // reading this node does not have says *why* rather than reporting
    // a zero somebody would act on.
    report_metrics(&roles, &storage, placed.membership.domain());
    lifecycle.observe(Readiness {
        storage_ready: true,
        ..Readiness::default()
    });
    // The frontend is built before a listener exists. A process that
    // bound first and then found it had no keys to verify callers with
    // would accept connections and refuse every one of them, while
    // reporting itself live throughout -- which reads as a client
    // problem and is the most expensive kind of misconfiguration to
    // find. This is the order that makes `live` mean it.
    let boot = storage.boot;
    let phases = storage.phases;
    let checkpoints = storage.checkpoints;
    let early_proposal = early_proposal(&storage.active);
    let applier = match coord_storage::Applier::new(
        storage.domain,
        coord_core::outbox::BarrierAllocator::new(placed.incarnation, boot),
    ) {
        Ok(a) => a,
        Err(e) => {
            lifecycle.quarantine(QuarantineReason::Disk);
            eprintln!("cannot serve from this store: {e:?}");
            return ExitCode::from(2);
        }
    };
    // A process that votes runs its voter here, over the same store the
    // frontend reads. One writer, one domain: a second handle on this
    // store would be a second writer's worth of opportunity, and the
    // profile has exactly one.
    // Notified by the voter's materializer thread as each projection
    // commit finishes (task-d52), and by its appender thread as each
    // journal append does (task-d54).
    let materialized = std::sync::Arc::new(tokio::sync::Notify::new());
    // Where the loop's waits on those two threads are counted.
    let mut waits = None;
    let building = std::time::Instant::now();
    let mut voter_phases = VoterPhases::default();
    let backing = if roles.votes() {
        match voter(
            &placed,
            store_instance,
            applier,
            boot,
            config.limits.command_table_capacity,
            early_proposal,
            &mut voter_phases,
        )
        .map(|mut v| {
            v.set_domain_rate(config.limits.max_domain_admitted_per_second);
            v.set_reserve(config.limits.catch_up_reserve.then(|| {
                coord_daemon::reserve::ReserveLimits::with_table(
                    config.limits.command_table_capacity as u64,
                )
            }));
            v
        })
        .and_then(|v| keep_floor(&placed, &config, v))
        .and_then(|v| pipeline(v, &materialized, &mut waits))
        {
            Ok(v) => serve::Backing::Voting(Box::new(v)),
            Err(e) => {
                eprintln!("{e}");
                return ExitCode::from(2);
            }
        }
    } else {
        serve::Backing::Serving(Box::new(applier))
    };
    println!(
        "{}",
        boot_line(
            &phases,
            replayed.as_ref(),
            &voter_phases,
            building.elapsed(),
            booting.elapsed()
        )
    );
    // The local route is the voter's to hand over, and it exists only
    // because a voter is running here. A frontend-only process gets
    // `None` and reaches every voter over the wire.
    let local = match &backing {
        serve::Backing::Voting(v) => Some(v.route()),
        serve::Backing::Serving(_) => None,
    };
    // Where the other voters are, before a listener exists. A voter that
    // came up without knowing how to reach its peers would serve
    // requests it could never establish, and would look from outside
    // like a slow cluster rather than a misconfigured one.
    let peers = match peers::resolve(
        &placed.membership,
        placed.replica,
        config.cluster_endpoints.as_deref(),
    ) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    println!(
        "peers reachable={} of {}",
        peers.len(),
        placed
            .membership
            .voters()
            .filter(|v| v.node != placed.replica)
            .count()
    );
    // A frontend submits on a client's behalf, and that is the
    // collector's authority, not the node's. A node certificate binds
    // one role, so a process that serves callers and has other voters
    // to submit to needs the collector credential as well -- and is
    // refused here, before a listener exists, rather than at the first
    // request it could admit and then not deliver.
    if roles.needs_api_listener()
        && !peers.is_empty()
        && config.identity.collector_certificate.is_none()
    {
        eprintln!(
            "this process serves clients and submits to {} other voter(s), \
             and names no collector credential to submit as",
            peers.len()
        );
        return ExitCode::from(2);
    }
    let frontend = match serve::Frontend::new(&config, placed.membership.clone(), local) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    // The voters this process's own collector submits to. The same
    // voters the peer plane dials, reached on their other listener as
    // an API-class client: a submission is a collector's frame and a
    // vote is a voter's, and they are not the same conversation.
    let links = if roles.needs_api_listener() {
        peers.clone()
    } else {
        Vec::new()
    };
    let mut domain = serve::Domain::new(frontend, backing, serve::Budgets::default())
        .wake_on_materialized(materialized)
        .policy_staleness(std::time::Duration::from_millis(
            config.limits.max_policy_staleness_millis,
        ));
    if let Some(replayed) = replayed {
        domain = domain.recovered_in(replayed.took);
    }
    if let Some((appender, materializer)) = waits {
        domain = domain.count_pipeline_waits(appender, materializer);
    }
    // Where this node keeps its own recovery images, and how much
    // unrepresented journal and how long it tolerates before making one.
    // Local to this node: no replicated result depends on the answer.
    let (after, every) = config.checkpoint_cadence();
    let domain = domain.with_checkpoints(checkpoints, after, every);
    // Under the replay-backed profile, the time bound on a working
    // projection commit (task-j06); the store keeps the other two.
    let mut domain = if config.journal.replays_projection() {
        let voters = || placed.membership.voters().map(|v| v.node);
        let turn = voters().position(|v| v == placed.replica).unwrap_or(0);
        domain.with_durable_projection_every(
            std::time::Duration::from_millis(config.journal.projection_durable_ms),
            (turn as u32, voters().count() as u32),
        )
    } else {
        domain
    };
    println!(
        "frontend ready waiting={} voting={}",
        domain.waiting(),
        roles.votes()
    );

    let mut listeners = match bind_listeners(&config.listen) {
        Ok(l) => l,
        Err(e) => {
            lifecycle.quarantine(QuarantineReason::Listeners);
            eprintln!("cannot bind {}: {}", e.listener, e.reason);
            return ExitCode::from(2);
        }
    };
    lifecycle.observe(Readiness {
        storage_ready: true,
        listeners_up: true,
        ..Readiness::default()
    });
    for (name, address) in listeners.addresses() {
        println!("listening {name}={address}");
    }

    // Readiness is not liveness. The listeners are up and the frontend
    // can decide, but a voter is ready only on fresh quorum evidence,
    // which arrives with the peer loop; the process says `live` and not
    // `ready`, which is the truth about it.
    let diagnostics = Diagnostics::snapshot(&roles, &lifecycle, 0);
    println!("coordd phase={}", diagnostics.phase);

    // The socket is taken here, while the listeners are still this
    // function's: the endpoint serves on the socket that was bound, not
    // on the address it reported.
    let api_socket = listeners.take_api();
    let peer_socket = listeners.take_peer();
    // The runtime's worker count is the configuration's if it sets one,
    // and tokio's (a worker a core) otherwise (task-d91). With none, this
    // thread runs the network and the timers beside the domain loop.
    let mut builder = match config.runtime.worker_threads {
        Some(0) => tokio::runtime::Builder::new_current_thread(),
        Some(workers) => {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(workers);
            builder
        }
        None => tokio::runtime::Builder::new_multi_thread(),
    };
    let runtime = match builder.enable_all().build() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("cannot start the runtime: {e}");
            return ExitCode::from(2);
        }
    };
    let voting = roles.votes();
    let cluster_id = placed.membership.cluster();
    let domain_id = placed.membership.domain();
    runtime.block_on(async move {
        let Some(socket) = api_socket else {
            eprintln!("this process serves clients but bound no api listener");
            return ExitCode::from(2);
        };
        let mut transport = match serve::api_endpoint(&config, &placed.membership, socket) {
            Ok(t) => t,
            Err(e) => {
                eprintln!("{e}");
                return ExitCode::from(2);
            }
        };
        // The peer plane, where this process votes and has peers to
        // reach. A voter with none skips it: there is no socket to serve
        // and nobody to dial, and binding one would be a listener nothing
        // could arrive on. A process that does not vote never enters it:
        // the voters `peers` names are where its collector submits, over
        // the api plane below, not peers it exchanges votes with -- and a
        // frontend is not required to bind a peer listener at all.
        if roles.votes() && !peers.is_empty() {
            let Some(socket) = peer_socket else {
                eprintln!("this node votes alongside peers but bound no peer listener");
                return ExitCode::from(2);
            };
            let plane =
                match serve::peer_endpoint(&config, &placed.membership, socket, placed.replica) {
                    Ok(t) => serve::PeerPlane::new(
                        t,
                        placed.membership.domain(),
                        placed.incarnation,
                        peers,
                    ),
                    Err(e) => {
                        eprintln!("{e}");
                        return ExitCode::from(2);
                    }
                };
            domain = domain.with_peers(plane);
        }
        domain = domain.with_links(serve::CollectorLinks::new(links));
        // An operator reaches a voter's feature activation through a
        // socket beside its state, local and the owner's alone (task-d99):
        // `coordctl feature --socket <state>/admin.sock activate <name>`.
        if voting {
            let path = std::path::Path::new(&config.state_directory).join(ADMIN_SOCKET);
            match serve::listen_admin(&path) {
                Ok(admin) => domain = domain.with_admin(admin),
                Err(e) => eprintln!(
                    "the admin socket at {} could not be opened, and this node takes no \
                     operator requests: {e}",
                    path.display()
                ),
            }
        }
        // Expiry is scheduled where this process votes. A frontend-only
        // node schedules nothing: it proposes no commands, and an
        // expiry is a command like any other.
        if voting {
            domain = domain
                .with_expiry(crate::leases::Expiry::new(cluster_id, domain_id))
                .with_retirements(crate::retire::Retirements::new(cluster_id, domain_id));
        }
        // Every role renews the same way: a collector or an observer asks
        // for exactly the leaf it has, and is refused anything that would
        // name another role (task-d02).
        for renewing in renewings {
            domain = domain.with_renewal(renewing);
        }
        // A snapshot on an interval as well as at the end, so a daemon
        // that is killed leaves its last interval's counters in its log
        // (task-d45).
        if config.metrics.interval_seconds > 0 {
            domain.report_every(
                std::time::Duration::from_secs(config.metrics.interval_seconds),
                roles.clone(),
            );
        }
        // The leaf's deadline is raced against the whole loop, not only
        // checked at the top of each pass: a pass can wait inside itself
        // on a slow caller, and a node must not go on serving on a leaf
        // past its notAfter while it does (task-d02).
        //
        // Every node, not only one that renews: a node without renewal
        // stops at its leaf's end instead of half-serving past it -- its
        // transports already refuse every handshake and end every
        // connection there, so what would be left is a process that
        // cannot reach anyone (design Sections 10.4, 20.4).
        //
        // Every leaf this process presents, too: the collector's ends a
        // frontend's reach to the other voters as surely as the node's
        // ends the node's.
        let mut fixed = Vec::new();
        let deadlines = leaf_ends
            .iter()
            .map(|&(principal, expires_at)| {
                let deadline = domain.leaf_deadline(principal).unwrap_or_else(|| {
                    // Nothing renews this one, so nothing moves it; the
                    // sender is kept so the deadline is waited out rather
                    // than read as closed.
                    let (sender, deadline) =
                        tokio::sync::watch::channel(expires_at.saturating_mul(1000));
                    fixed.push(sender);
                    deadline
                });
                (principal, deadline)
            })
            .collect();
        let raced = tokio::select! {
            () = domain.run(&mut transport, now_seconds) => None,
            principal = serve::first_leaf_expired(deadlines) => Some(principal),
        };
        drop(fixed);
        if let Some(principal) = raced {
            domain.leaf_expired_while_serving(principal);
        }
        // A clean stop leaves the projection durable where it stands, so
        // the next start replays nothing it had applied (task-j06).
        domain.sync_projections();
        eprintln!(
            "peers connected={} submittable={}",
            domain.reachable(),
            domain.submittable(&transport)
        );
        let (published, failed) = domain.checkpoints();
        eprintln!("checkpoints published={published} failed={failed}");
        let (authorities, candidates, armed) = domain.expiries();
        eprintln!("expiry authorities={authorities} candidates={candidates} armed={armed}");
        // The bounded snapshot (task-61). Rendered whole, because every
        // field is a number or a frozen enum: there is nothing in it to
        // redact, and an absent reading says why it is absent rather
        // than reporting a zero an operator would act on.
        let snapshot = domain.metrics(&roles);
        match serde_json::to_string(&snapshot) {
            Ok(rendered) => eprintln!("metrics {rendered}"),
            Err(e) => eprintln!("the metrics snapshot could not be rendered: {e}"),
        }
        if let Some(line) = domain.catch_up_line() {
            eprintln!("{line}");
        }
        let counts = domain.counts();
        eprintln!(
            "the api plane ended: queued_local={} queued_remote={} not_a_voter={} \
saturated={} unavailable={} refused={} released={} returned={} unreturnable={} \
returned_sends={} watches={} watch_frames={} watches_lost={} unserved={} parked={} unclaimed={} \
crowded_out={}",
            counts.queued_local,
            counts.queued_remote,
            counts.not_a_voter,
            counts.saturated,
            counts.unavailable,
            counts.refused,
            counts.released,
            counts.returned,
            counts.unreturnable,
            counts.returned_sends,
            counts.watches,
            counts.watch_frames,
            counts.watches_lost,
            counts.unserved,
            counts.parked,
            counts.unclaimed,
            counts.crowded_out
        );
        let renewals = domain.renewals();
        for r in &renewals {
            eprintln!(
                "{} renewed={} attempts={} failed={} expires_at={} expired={}",
                r.principal.label(),
                r.renewed,
                r.attempts,
                r.failed,
                r.expires_at,
                r.expired
            );
        }
        if let Some(principal) = raced
            && !renewals.iter().any(|r| r.principal == principal)
        {
            let expires_at = leaf_ends
                .iter()
                .find(|(p, _)| *p == principal)
                .map_or(0, |(_, at)| *at);
            eprintln!(
                "{} not-configured expires_at={expires_at}: {} is no longer valid and this \
                 node stops serving on it; restart it on a renewed leaf",
                principal.label(),
                principal.leaf(),
            );
        }
        // Not a fault of the store and not a crash: a credential this
        // node presents has ended. The process stops rather than serve on
        // it, and says why in the phase an operator watches -- the same
        // signal whichever leaf it was and whether or not anything was
        // renewing it.
        if raced.is_some() || renewals.iter().any(|r| r.expired) {
            let mut lifecycle = lifecycle;
            lifecycle.quarantine(QuarantineReason::CredentialExpired);
            eprintln!(
                "coordd phase={} reason=credential-expired",
                Diagnostics::snapshot(&roles, &lifecycle, 0).phase
            );
            return ExitCode::from(2);
        }
        ExitCode::from(1)
    })
}

/// The admin socket's name in the state directory (task-d99).
const ADMIN_SOCKET: &str = "admin.sock";

/// Whether this node's leaders send the proposal before its batch is
/// durable (task-d98): only where the domain activated `EarlyProposal`,
/// which every configured voter's build supports, or in a build made for
/// task-d98's local reading alone (`early-proposal-without-activation`),
/// never built for anything else. Section 23 rules out an operator flag
/// around a correctness gate, so there is no setting for it.
///
/// In a running domain the feature driver activates it (task-d99), and
/// narrows the early send to the followers known to hold the activation;
/// this is the value at start, from the activation the store holds.
fn early_proposal(active: &std::collections::BTreeSet<coord_types::formats::Feature>) -> bool {
    if cfg!(feature = "early-proposal-without-activation") {
        eprintln!(
            "coordd: built with early-proposal-without-activation, task-d98's local reading: \
             a leader sends its proposal before its batch is durable without the domain having \
             activated it, so a voter built before task-d74 may count it toward a fast decision"
        );
        return true;
    }
    active.contains(&coord_types::formats::Feature::EarlyProposal)
}

/// How long after its start a voter of TIP-0003's measured build turns frame ballots
/// on, from `COORDD_FRAMES_AFTER` in seconds, in place of a new domain that starts in
/// them: the switch under load, for Jepsen and LazyFS. No other build reads it.
pub(crate) fn frames_after() -> Option<std::time::Duration> {
    if !cfg!(feature = "frame-ballots-without-activation") {
        return None;
    }
    let value = std::env::var("COORDD_FRAMES_AFTER").ok()?;
    match seconds_from_now(&value) {
        Ok(after) => Some(after),
        Err(e) => {
            // A run that measures something else than it says is worse than none.
            eprintln!("coordd: COORDD_FRAMES_AFTER={value}: {e}");
            std::process::exit(2);
        }
    }
}

fn seconds_from_now(value: &str) -> Result<std::time::Duration, String> {
    let seconds: u64 = value
        .parse()
        .map_err(|e: std::num::ParseIntError| e.to_string())?;
    let after = std::time::Duration::from_secs(seconds);
    match std::time::Instant::now().checked_add(after) {
        Some(_) => Ok(after),
        None => Err("too long from now".to_owned()),
    }
}

/// The voter of a frame ballot that TIP-0003's measured build starts
/// (`frame-ballots-without-activation`), from its rows or new. By command over a used
/// store without a frame log: that voter starts by command and goes on by frame
/// from the domain's next election (Section 7). By command in every other build, which
/// refuses a store that has a frame log: its rules would count the domain's
/// decisions another way.
fn frame_replica(
    applier: &coord_storage::Applier<store::Persistence>,
    identity: coord_consensus::ConfigurationIdentity,
    frontend: coord_core::effect::PeerId,
    capacity: usize,
    (promised, executed): (
        coord_types::ids::Ballot,
        coord_types::ids::ExecutionPosition,
    ),
    (first, fresh): (coord_types::ids::Ballot, bool),
    recovered: &coord_storage::protocol::RecoveredProtocol,
) -> Result<coord_daemon::frame_voter::Restored, String> {
    use coord_consensus::frames::replica::{Replica, ReplicaConfig};
    use coord_daemon::frame_voter::{self, Restored};
    use coord_storage::Persistence;
    let rows = {
        let gated = applier.store().reader().snapshot();
        let gated = gated.map_err(|e| format!("the frame log cannot be read: {e:?}"))?;
        let budget = coord_storage::views::ViewBudget::default();
        coord_storage::protocol::read_frame_log(&gated.view(), first.epoch, budget)
            .map_err(|e| format!("the frame log cannot be read: {e:?}"))?
    };
    if !cfg!(feature = "frame-ballots-without-activation") {
        return match rows {
            Some(_) => Err("this store has a frame log (TIP-0003), which this build \
                            reads and does not vote with"
                .into()),
            None => Ok(Restored::ByCommand(Vec::new())),
        };
    }
    eprintln!(
        "coordd: built with frame-ballots-without-activation, TIP-0003's measured build: \
         no activation, no trimming and no change of voters. Never for a store that is kept"
    );
    let config = ReplicaConfig {
        identity,
        frontend,
        capacity,
        start: executed,
        limits: coord_consensus::frames::machine::Limits::default(),
    };
    let replica = match rows {
        Some(rows) => {
            let at = (promised, executed);
            match frame_voter::restore(config, at, rows, recovered)
                .map_err(|e| format!("the frame log is not this voter's: {e:?}"))?
            {
                Restored::ByFrame(replica) => *replica,
                left => return Ok(left),
            }
        }
        None if fresh && frames_after().is_none() => Replica::new(config, first, true)
            .map_err(|e| format!("this voter cannot start in a frame ballot: {e:?}"))?,
        None => return Ok(Restored::ByCommand(Vec::new())),
    };
    Ok(Restored::ByFrame(Box::new(replica)))
}

/// This node's voter, booted, over the store it will write.
///
/// The role it takes is not a setting. The committed configuration says
/// which ballot the epoch starts at and who leads it; this replica is
/// that leader or it is a follower of it, and either way it recovers to
/// the execution position its own store is already at rather than to
/// zero -- a machine that started from zero would plan a command the
/// storage frontier had already passed.
fn voter(
    placed: &membership::Placed,
    store_instance: coord_types::ids::StoreInstanceId,
    applier: coord_storage::Applier<store::Persistence>,
    boot: coord_core::effect::BootId,
    capacity: usize,
    early_proposal: bool,
    phases: &mut VoterPhases,
) -> Result<coord_daemon::Voter<store::Persistence>, String> {
    use coord_consensus::{
        ConfigurationIdentity, FollowerConfig, Leader, LeaderConfig, LearningMode, ReplicaRole,
    };

    let m = &placed.membership;
    let collector = coord_daemon::voter::collector_peer(m)
        .ok_or("a committed voter holds the identity reserved for this domain's collector")?;
    let ballot = serve::genesis_ballot(m).map_err(|e| e.to_string())?;
    let quorum = serve::quorum_of(m).map_err(|e| e.to_string())?;
    let identity = ConfigurationIdentity {
        cluster: m.cluster(),
        domain: m.domain(),
        epoch: m.epoch(),
        voters: m.voters().map(|v| v.node).collect(),
        replica: placed.replica,
        incarnation: placed.incarnation,
        store: store_instance,
        role: ReplicaRole::Voter,
    };
    // What this replica already owes, from the authoritative record.
    //
    // Not from the projection: on the journal-first profile a promise or
    // a vote can be durable in the journal and not materialized yet, and
    // a replica that recovered from the projection alone would come back
    // contradicting a vote it had already sent. The seam only offers the
    // authoritative answer, so there is no second source to pick by
    // mistake.
    //
    // Only what the follower keeps (task-d116): the records not executed,
    // the last `capacity` executed, each key's tails below them, and every
    // executed identity.
    let reading = std::time::Instant::now();
    let mut recovered = {
        use coord_storage::Persistence;
        applier
            .store()
            .recovered_kept(
                m.epoch(),
                coord_storage::views::ViewBudget::default(),
                capacity,
            )
            .map_err(|e| format!("this replica cannot read what it owes: {e:?}"))?
    };
    phases.protocol_read = reading.elapsed();
    phases.protocol_read_rss = resident_mib();
    phases.tails = recovered.tails;
    // A restored store takes no part in the genesis ballot (#313 T10).
    //
    // A successor's voters are all restored, and a restored genesis
    // leader is not a fresh store, so it never leads the genesis ballot:
    // it comes back following it and campaigns. The only voter that can
    // lead a successor's genesis ballot is a genesis leader brought up
    // with `init` by mistake, below the backup's boundary. Followed by
    // restored voters, it led them with no election and no recovery: the
    // domain answered a restored key as absent, wrote from revision 1,
    // and a restored voter stopped on a release it had executed
    // elsewhere. So a restored store that has promised nothing starts as
    // if it had promised the ballot after the genesis one. It refuses
    // the genesis ballot, and the voters it follows are the ones a
    // campaign elects, from a majority's reports.
    if recovered.promise.is_none() {
        use coord_storage::Persistence;
        let snapshot = applier
            .store()
            .reader()
            .snapshot()
            .map_err(|e| format!("this replica cannot read its restore receipt: {e:?}"))?;
        let restored = coord_checkpoint::restored_baseline(&snapshot.view())
            .map_err(|e| format!("this replica cannot read its restore receipt: {e}"))?;
        if restored.is_some() {
            let after = ballot
                .successor(ballot.leader)
                .map_err(|e| format!("the genesis ballot has no successor: {e:?}"))?;
            recovered.promise = Some(coord_consensus::PromiseRecordV1 {
                promised: after,
                synced: ballot,
            });
        }
    }
    // The position the next command takes is the store's, not the
    // summary's: it is what the applier validates a batch's base
    // against, and a machine that planned against anything else would
    // have its first command refused for a stale base.
    let executed_through = {
        use coord_storage::Persistence;
        applier.store().application_base().execution_position
    };
    println!(
        "recovered promise={:?} records={} payloads={} executed={} history={} tails={} frontier={} position={}",
        recovered.promise.as_ref().map(|p| p.promised.number),
        recovered.records.len(),
        recovered.payloads.len(),
        recovered.executed.len(),
        recovered.history.len(),
        recovered.tails,
        recovered.frontier.get(),
        executed_through.get(),
    );
    // Where this replica left off (task-d01). The genesis ballot is where
    // every replica of the epoch starts, not where one that has been
    // through an election comes back: a promise row above it is the
    // ballot it had moved to, and the ballot it was synchronized to is the
    // one it votes and counts in. A replica that comes back at the genesis
    // ballot after the domain elected another leader would lead or follow
    // a ballot nobody else is in any more.
    let promised = recovered
        .promise
        .as_ref()
        .map_or(ballot, |p| highest(ballot, p.promised));
    let active = recovered
        .promise
        .as_ref()
        .map_or(ballot, |p| highest(ballot, p.synced));
    let quorum = if active == ballot {
        quorum
    } else {
        coord_consensus::BallotConfiguration::c2_default(
            m.epoch(),
            active,
            m.voters().map(|v| v.node).collect(),
        )
        .map_err(|e| format!("this replica recovered a ballot it cannot vote in: {e:?}"))?
    };
    // Only the genesis leader, only at the genesis ballot, and only on a
    // store that has never taken part in anything comes back leading.
    //
    // A leader's command table, its proposals and its sequence numbers
    // live in memory. A leader that restarts with any of it gone and goes
    // on leading the ballot it had would propose again from sequence zero
    // with no memory of what it proposed before: its followers accept
    // (they check the ballot and the leader, not that sequences only go
    // up), a new command takes an order that contradicts one the domain
    // already committed, and replicas diverge with nothing to detect it.
    // So a leader that stopped does not continue its ballot. It comes
    // back following that ballot -- which names itself, and which it does
    // not lead, so the election counts it leaderless -- and campaigns for
    // the next one, whose recovery rebuilds what it lost from a majority.
    // Leading is something a ballot gives, and a restart is not a
    // campaign.
    let fresh = recovered.promise.is_none()
        && recovered.records.is_empty()
        && recovered.payloads.is_empty()
        && recovered.executed.is_empty()
        && recovered.history.is_empty()
        && recovered.syncs.is_empty()
        && recovered.frontier.get() == 0;
    // Read before the records move into the follower below.
    let resumable_sync = recovered.resumable_sync(&placed.replica).is_some();
    let building = std::time::Instant::now();
    let restored = frame_replica(
        &applier,
        identity.clone(),
        collector,
        capacity,
        (promised, executed_through),
        (ballot, fresh),
        &recovered,
    )?;
    let mut left_rows = Vec::new();
    if let coord_daemon::frame_voter::Restored::ByCommand(rows) = &restored {
        left_rows.clone_from(rows);
    }
    let machine = if let coord_daemon::frame_voter::Restored::ByFrame(replica) = restored {
        coord_daemon::Machine::Frame(replica)
    } else if placed.replica == ballot.leader && promised == ballot && fresh {
        let mut leader = Leader::new_sealed(
            LeaderConfig {
                identity,
                quorum,
                genesis: ballot,
                frontend: collector,
                capacity,
            },
            recovered.promise.clone(),
            // A replica comes back sealed because its row says so
            // (task-55). Passing it here is what makes a restart unable
            // to resume old service.
            recovered.seal,
            executed_through,
        );
        leader.set_learning(LearningMode::Full);
        coord_daemon::Machine::Leader(Box::new(leader))
    } else {
        // The records and payloads move into the follower (task-d116):
        // nothing reads them after it.
        let mut follower = coord_storage::protocol::recover_follower(
            FollowerConfig {
                identity,
                quorum,
                genesis: ballot,
                frontend: collector,
                capacity,
            },
            std::mem::take(&mut recovered),
            executed_through,
        );
        follower.set_learning(LearningMode::Full);
        follower.set_left_rows(left_rows);
        coord_daemon::Machine::Follower(Box::new(follower))
    };
    phases.follower = building.elapsed();
    phases.follower_rss = resident_mib();
    let ingress = coord_daemon::Ingress::new(
        m,
        placed.replica,
        coord_types::wire_v1::PeerRole::Frontend,
        coord_daemon::IngressBudget::default(),
    )
    .ok_or("this process votes, but the committed configuration does not name it a voter")?;
    let mut voter = coord_daemon::Voter::new(
        coord_daemon::Node::new(machine, applier, collector),
        ingress,
        (m.cluster(), m.domain()),
        promised,
    );
    // Given to the node before its boot, so the leader it holds now and
    // every one it becomes later sends as the domain allows (task-d98):
    // from the activation this store holds, and from here on from the
    // feature driver, which turns it on once its own activation row is
    // durable and keeps the followers known to hold it (task-d99).
    voter.node_mut().set_early_proposal(early_proposal);
    if cfg!(feature = "frame-ballots-without-activation") {
        voter
            .node_mut()
            .set_frame_rules(coord_daemon::node::FrameRules {
                reports: true,
                // The serving loop turns it on otherwise (`frames_after`).
                leads: frames_after().is_none(),
            });
    }
    let features = {
        use coord_storage::Persistence;
        let voters = coord_consensus::quorum::EpochVoters::new(
            m.epoch(),
            m.voters().map(|v| v.node).collect(),
        )
        .ok_or("a configuration without voters")?;
        let gated = voter
            .node()
            .applier()
            .store()
            .reader()
            .snapshot()
            .map_err(|e| format!("the feature rows cannot be read: {e:?}"))?;
        coord_daemon::feature::Features::open(
            m.cluster(),
            m.domain(),
            placed.replica,
            voters,
            gated.view(),
            placed.incarnation,
            boot,
        )
        .map_err(|e| format!("the feature rows cannot be read: {e}"))?
    };
    // The release rule (task-d90) has no start value of its own: the
    // driver reports its active set as changed when opened, so this sets
    // it from the same activation the store holds.
    voter.node_mut().keep_features(features);
    // Each peer voter's promises and reports are checked against the store
    // it first spoke from (task-d121, C1). Its row is read by key when the
    // peer first speaks, so nothing is read here.
    let peer_stores = coord_daemon::peer_store::PeerStores::new(placed.incarnation, boot);
    voter.node_mut().keep_peer_stores(peer_stores);
    if cfg!(feature = "early-proposal-without-activation") {
        voter.node_mut().send_early_without_activation();
    }
    voter
        .boot(boot, placed.incarnation)
        .map_err(|e| format!("this voter cannot record its own boot: {e}"))?;
    // From here a round's batches wait for the loop's flush, and are
    // lowered with the events after it as one group (task-d47). The boot
    // record above was lowered on its own.
    voter.node_mut().lower_in_groups();
    // A campaign that bound its selection and then stopped is not taken
    // up: taking it up would make this replica the proposer of that
    // ballot again, with the same memory loss as above if it had led it
    // before it stopped. Its selection is published by nobody -- never a
    // different one (task-26) -- and the next campaign's recovery reads
    // what the voters that received it kept.
    if resumable_sync && promised != ballot {
        println!(
            "this voter had bound the selection of ballot {} and does not take it up: \
             it campaigns again",
            promised.number
        );
    }
    Ok(voter)
}

/// Commit the voter's projection on a thread of its own (task-d52): the
/// domain thread journals a group and goes on executing, and the group's
/// results go out once the materializer has committed it and
/// `materialized` has woken the loop to take it back.
///
/// The journal's synced appends leave the domain thread the same way
/// (task-d54): the domain thread seals a group and goes on, and what the
/// group made durable is released once the appender has synced it and
/// `materialized` has woken the loop to take it back.
///
/// The counters of the loop's waits on the two threads go to `waits`.
#[allow(clippy::type_complexity)]
fn pipeline(
    mut voter: coord_daemon::Voter<store::Persistence>,
    materialized: &std::sync::Arc<tokio::sync::Notify>,
    waits: &mut Option<(
        std::sync::Arc<coord_storage::Waits>,
        std::sync::Arc<coord_storage::Waits>,
    )>,
) -> Result<coord_daemon::Voter<store::Persistence>, String> {
    let notify = std::sync::Arc::clone(materialized);
    let materializer = coord_storage::ThreadMaterializer::new(std::sync::Arc::new(move || {
        notify.notify_one();
    }))
    .map_err(|e| format!("the materializer thread could not start: {e}"))?;
    let materializer_waits = materializer.waits();
    voter
        .node_mut()
        .applier_mut()
        .store_mut()
        .store_mut()
        .pipeline(Box::new(materializer))
        .map_err(|e| format!("the projection could not be pipelined: {e:?}"))?;
    let notify = std::sync::Arc::clone(materialized);
    let appender = coord_storage::ThreadAppender::new(std::sync::Arc::new(move || {
        notify.notify_one();
    }))
    .map_err(|e| format!("the appender thread could not start: {e}"))?;
    *waits = Some((appender.waits(), materializer_waits));
    voter
        .node_mut()
        .applier_mut()
        .store_mut()
        .store_mut()
        .pipeline_journal(Box::new(appender))
        .map_err(|e| format!("the journal could not be pipelined: {e:?}"))?;
    Ok(voter)
}

/// Take part in agreeing a forgetting floor, when configured to
/// (task-d27): the promises and the floor this store already holds are
/// read back, so a restarted voter neither promises less than it did nor
/// forgets a floor it activated.
fn keep_floor(
    placed: &membership::Placed,
    config: &coord_daemon::config::Config,
    mut voter: coord_daemon::Voter<store::Persistence>,
) -> Result<coord_daemon::Voter<store::Persistence>, String> {
    use coord_daemon::floor::{FLOOR_INTERVAL, Floor, FloorSettings};

    if !config.floor.enabled {
        return Ok(voter);
    }
    let m = &placed.membership;
    let settings_images = store::root_path(&config.state_directory, &config.floor.images);
    let settings = FloorSettings {
        interval: FLOOR_INTERVAL,
        images: settings_images.clone(),
        headroom_bytes: config.floor.headroom_bytes,
        origin: coord_checkpoint::CheckpointOrigin {
            cluster: m.cluster(),
            domain: m.domain(),
        },
        voters: m.voters().map(|v| v.node).collect(),
        me: placed.replica,
    };
    let floor = {
        use coord_storage::Persistence;
        let applier = voter.node().applier();
        let gated = applier
            .store()
            .reader()
            .snapshot()
            .map_err(|e| format!("the floor cannot read this store: {e:?}"))?;
        Floor::open(
            settings,
            gated.view(),
            placed.incarnation,
            applier.store().boot(),
        )
        .map_err(|e| format!("the floor cannot start: {e}"))?
    };
    // The configuration refused one directory spelled two ways; this
    // refuses one reached through a link. Each store reclaims every
    // image it does not keep, so sharing one would remove the other's.
    let checkpoints = store::root_path(&config.state_directory, &config.state.checkpoints);
    let (Ok(images), Ok(checkpoints)) = (
        std::fs::canonicalize(&settings_images),
        std::fs::canonicalize(&checkpoints),
    ) else {
        return Err("the floor cannot compare its images' directory with the checkpoints'".into());
    };
    if images.starts_with(&checkpoints) || checkpoints.starts_with(&images) {
        return Err(format!(
            "the floor's images ({}) and the local checkpoints ({}) share a directory",
            images.display(),
            checkpoints.display()
        ));
    }
    println!(
        "floor interval={FLOOR_INTERVAL} promised={} activated={}",
        floor.promised().map_or(0, |p| p.get()),
        floor
            .activated()
            .map_or(0, |a| a.boundary.execution_position.get()),
    );
    voter.node_mut().keep_floor(floor);
    Ok(voter)
}

/// The higher of two ballots of one epoch; `a` when they are not
/// comparable.
fn highest(a: coord_types::ids::Ballot, b: coord_types::ids::Ballot) -> coord_types::ids::Ballot {
    if b.compare_same_epoch(&a) == Some(core::cmp::Ordering::Greater) {
        b
    } else {
        a
    }
}

/// Wall-clock seconds. A binding's validity is stated in them, so this
/// is the one place the process reads the clock for that purpose.
fn now_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// A short, stable rendering of an identity for an operator's eye. It is
/// an identity, not a secret, and the full value is in the certificate.
fn short(bytes: &[u8; 16]) -> String {
    bytes[..4].iter().map(|b| format!("{b:02x}")).collect()
}

/// What `voter()` times of its own steps for the `boot` line (task-d116):
/// the protocol read, and building the machine from it (for a follower,
/// `recover_with_syncs` through `restore_payloads`), each with the
/// resident set at its end, so the read's and the follower's share of
/// `voter_ms` and of the boot's peak are told apart.
#[derive(Clone, Copy, Debug, Default)]
struct VoterPhases {
    protocol_read: std::time::Duration,
    protocol_read_rss: Option<u64>,
    follower: std::time::Duration,
    follower_rss: Option<u64>,
    /// Keys' tails below the window the read handed over.
    tails: usize,
}

/// This process's resident set in MiB, from `/proc/self/status` (Linux);
/// `None` where there is none.
fn resident_mib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib / 1024)
}

/// The startup report's `boot` line: how long each step before the
/// runtime starts took, in milliseconds, with the sizes of what the
/// attach indexed (#245; the lead on #185 asked what grows with history
/// there). `voter_ms` is building the voter over the attached store;
/// `total_ms` runs from the journal's open to the voter built.
fn boot_line(
    phases: &store::BootPhases,
    replayed: Option<&coord_storage::Replayed>,
    voter_phases: &VoterPhases,
    voter: std::time::Duration,
    total: std::time::Duration,
) -> String {
    let ms = |d: std::time::Duration| d.as_secs_f64() * 1000.0;
    let (intake, entries, keys, versions, recovery, rows, replay) =
        replayed.map_or((0.0, 0, 0.0, 0, 0.0, 0, 0.0), |r| {
            (
                ms(r.intake_index),
                r.intake_entries,
                ms(r.key_index),
                r.key_versions,
                ms(r.recovery_replay),
                r.recovery_rows,
                ms(r.took),
            )
        });
    // Each key's tails, rebuilt only when the map's were not kept
    // (task-d116): `tails_rebuilt` is absent otherwise.
    let tails = replayed
        .and_then(|r| r.tails_rebuilt.map(|n| (n, r.tails_rebuild)))
        .map_or_else(String::new, |(n, took)| {
            format!(" tails_rebuild_ms={:.1} tails_rebuilt={n}", ms(took))
        });
    format!(
        "boot journal_open_ms={:.1} projection_open_ms={:.1} baseline_ms={:.1} guard_scan_ms={:.1} \
attach_ms={:.1} intake_index_ms={intake:.1} intake_entries={entries} key_index_ms={keys:.1} \
key_versions={versions} recovery_replay_ms={recovery:.1} recovery_rows={rows} \
replay_ms={replay:.1}{tails} protocol_read_ms={:.1} protocol_read_rss_mib={} follower_ms={:.1} \
follower_rss_mib={} restore_tails={} voter_ms={:.1} total_ms={:.1}",
        ms(phases.journal_open),
        ms(phases.projection_open),
        ms(phases.baseline),
        ms(phases.guard_scan),
        ms(phases.attach),
        ms(voter_phases.protocol_read),
        voter_phases.protocol_read_rss.unwrap_or(0),
        ms(voter_phases.follower),
        voter_phases.follower_rss.unwrap_or(0),
        voter_phases.tails,
        ms(voter),
        ms(total),
    )
}

#[cfg(test)]
mod frames_after_tests {
    use super::seconds_from_now;

    /// A value that no clock reaches is refused like one that is no number.
    #[test]
    fn a_switch_time_is_a_number_of_seconds_that_the_clock_reaches() {
        let minute = std::time::Duration::from_secs(60);
        assert_eq!(seconds_from_now("60"), Ok(minute));
        for bad in ["", "-1", "1.5", "18446744073709551615"] {
            assert!(seconds_from_now(bad).is_err(), "{bad}");
        }
    }
}
