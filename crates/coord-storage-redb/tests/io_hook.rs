//! The projection's I/O hook (task-j05 step 6). Its own test binary: the
//! hook is process-wide, and set here it would run under every other
//! test of the crate.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coord_storage_redb::io_hook::{ProjectionIo, set_io_hook};
use coord_storage_redb::{Generation, OpenOptions, StoreIdentity};
use coord_store_api::engine::{LocalEngine, OrderedRead, SnapshotSource, WriteTxn};
use coord_store_api::registry::Collection;
use coord_types::ids::*;

fn identity() -> StoreIdentity {
    StoreIdentity {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        replica_id: ReplicaId([3; 16]),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
    }
}

/// A generation created, written and opened again under a hook: the hook
/// sees the commit's writes and syncs before they reach the kernel, and
/// the database it saw them for is the same one, with the row, when the
/// generation is opened again and when the engine reopens its file.
#[test]
fn the_hook_sees_the_projections_writes_and_syncs() {
    let writes = Arc::new(AtomicU64::new(0));
    let syncs = Arc::new(AtomicU64::new(0));
    let (w, s) = (Arc::clone(&writes), Arc::clone(&syncs));
    assert!(
        set_io_hook(Arc::new(move |io| match io {
            ProjectionIo::Write | ProjectionIo::SetLen => {
                w.fetch_add(1, Ordering::SeqCst);
            }
            ProjectionIo::Sync => {
                s.fetch_add(1, Ordering::SeqCst);
            }
        }))
        .is_ok()
    );
    assert!(set_io_hook(Arc::new(|_| {})).is_err(), "a second hook");
    let options = OpenOptions {
        cache_bytes: 8 * 1024 * 1024,
    };

    let dir = tempfile::tempdir().unwrap();
    let mut generation = Generation::create(dir.path(), identity(), options).unwrap();
    let (writes_before, syncs_before) =
        (writes.load(Ordering::SeqCst), syncs.load(Ordering::SeqCst));
    {
        let mut tx = generation.engine().begin_write().unwrap();
        tx.put(Collection::KvCurrentV1.id(), b"k", b"v").unwrap();
        tx.commit_durable().unwrap();
    }
    assert!(
        writes.load(Ordering::SeqCst) > writes_before,
        "no write seen"
    );
    assert!(syncs.load(Ordering::SeqCst) > syncs_before, "no sync seen");

    generation.engine().reopen().unwrap();
    let read = |generation: &mut Generation| {
        generation
            .engine()
            .reader()
            .snapshot()
            .unwrap()
            .get(Collection::KvCurrentV1.id(), b"k")
            .unwrap()
    };
    assert_eq!(read(&mut generation), Some(b"v".to_vec()), "after reopen");
    drop(generation);
    let mut generation = Generation::open_existing(dir.path(), identity(), options).unwrap();
    assert_eq!(read(&mut generation), Some(b"v".to_vec()), "after open");
}
