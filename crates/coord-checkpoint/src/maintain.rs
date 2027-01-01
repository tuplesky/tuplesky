//! Keeping a node's own recovery baseline current (design Section
//! 17.16.3, task-j04).
//!
//! [`local`] can write an image and [`JournaledStore`] can publish a
//! pointer and retire a prefix, but neither of them can decide to. The
//! five steps of the publication order live in three crates -- the
//! snapshot and the image in storage and the filesystem, the pointer
//! and the retirement in the journal -- and this is where a running
//! node drives them as one step:
//!
//! 1. pin a snapshot of the projection;
//! 2. write a complete inactive image of it;
//! 3. append the pointer and make it durable;
//! 4. retire the journal prefix it represents;
//! 5. reclaim the images it supersedes.
//!
//! Steps 1 and 2 are split so that they need not run on the thread that
//! owns the store (task-d51). [`LocalBaseline::pin_local`] pins the
//! snapshot there, [`Pinned::write`] produces and writes the image
//! anywhere, [`LocalBaseline::finish_local`] runs steps 3 and 4 back on
//! the owning thread, and [`reclaim_local`] runs step 5 anywhere again.
//! An image is a copy of the whole projection, so its export grows with
//! it, and so does removing the one it supersedes; the pin and the
//! pointer do not.
//!
//! *When* is not decided here either. The caller asks how far the
//! journal has run past the last baseline and spends the I/O when it
//! judges the prefix worth reclaiming, because that is a local
//! operational question: no replicated result depends on the answer,
//! and a node that published on a rule of its own would still be
//! correct.
//!
//! Nothing in the cycle is a precondition for serving. A failed export,
//! a failed write and a failed retirement all leave the previous
//! baseline standing and the journal holding more history than it
//! needs, which is the safe direction: the cost of not publishing is
//! disk, and the cost of publishing something unloadable would be the
//! prefix that proved it.
//!
//! [`local`]: crate::local
//! [`JournaledStore`]: coord_storage::journaled::JournaledStore

use core::cell::Cell;
use core::f64::consts::LN_2;
use core::fmt;
use core::num::NonZeroU64;
use std::time::{Duration, Instant};

use coord_journal_api::JournalEngine;
use coord_journal_api::RecordOrigin;
use coord_journal_api::frontier::CheckpointPointerV1;
use coord_journal_api::stream::{ShardId, StorageStreamId};
use coord_storage::JournaledDomain;
use coord_storage::history::{HistoryImageV1, HistoryJob, HistoryWritten, ImageSegments};
use coord_storage::journaled::{
    JournaledError, JournaledStore, PublishPhases, Published, RecoveryImage,
};
use coord_storage::recovery_map::WithRecovery;
use coord_storage::view::{GatedView, ViewError};
use coord_store_api::engine::{
    CollectionId, EngineError, ErrorClass, LocalEngine, OrderedRead, RowPage, ScanRequest,
    SnapshotSource,
};
use coord_types::ids::DomainId;
use coord_types::ids::LocalJournalSeq;

use crate::local::{LocalError, LocalLimits};
use crate::store::{LocalCheckpointStore, StoreError, StreamedError};

/// What one completed publication did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    /// The pointer that now selects this node's recovery baseline.
    pub pointer: CheckpointPointerV1,
    /// The sequence it represents (`C`).
    pub represented: LocalJournalSeq,
    /// Whether the journal prefix through it was retired as well.
    ///
    /// `false` is not a failure. The pointer is durable and the
    /// baseline authoritative; the prefix is simply still on disk and
    /// a later publication retires it.
    pub retired: bool,
    /// Images the publication superseded and removed.
    pub reclaimed: usize,
    /// How long each step took.
    pub phases: Phases,
}

/// How long each step of a publication took, in the order they run.
///
/// The image is written from a snapshot and the pointer appended to the
/// journal, and the two grow for different reasons: the export with the
/// projection it copies, the journal's part with what was lent out and
/// with the profile. Reported apart so that a run whose publications
/// grow says which.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Phases {
    /// Step 1: pinning the snapshot, on the thread that owns the store.
    pub pin: Duration,
    /// Step 2's read: producing the image from the snapshot.
    pub export: Duration,
    /// Step 2's write: the image file, synced, and its directory.
    pub write: Duration,
    /// Steps 3 and 4, the journal's.
    pub journal: PublishPhases,
    /// Step 5.
    pub reclaim: Duration,
}

/// Why a publication did not complete.
#[derive(Debug)]
pub enum BaselineError {
    /// The domain is not attached to this store, so there is no
    /// projection to image and no stream to publish into.
    Unattached,
    /// No snapshot could be pinned.
    View(ViewError),
    /// The image could not be produced from the snapshot.
    Export(LocalError),
    /// The image could not be written, loaded or reclaimed.
    Image(StoreError),
    /// The pointer could not be made durable.
    Journal(JournaledError),
    /// The export ran past its deadline and was given up. The snapshot
    /// is released and nothing was written.
    Abandoned,
    /// The domain was reattached under another origin while the image
    /// was written, so the image describes storage this node no longer
    /// has. Nothing was published.
    Superseded,
}

impl fmt::Display for BaselineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BaselineError::Unattached => write!(f, "the domain is not attached"),
            BaselineError::View(e) => write!(f, "no snapshot to image: {e:?}"),
            BaselineError::Export(e) => write!(f, "the image could not be produced: {e}"),
            BaselineError::Image(e) => write!(f, "{e}"),
            BaselineError::Journal(e) => write!(f, "the pointer was refused: {e}"),
            BaselineError::Abandoned => write!(f, "the export ran past its deadline"),
            BaselineError::Superseded => {
                write!(f, "the domain was reattached while its image was written")
            }
        }
    }
}

impl std::error::Error for BaselineError {}

impl From<ViewError> for BaselineError {
    fn from(e: ViewError) -> Self {
        BaselineError::View(e)
    }
}

impl From<LocalError> for BaselineError {
    fn from(e: LocalError) -> Self {
        BaselineError::Export(e)
    }
}

impl From<StoreError> for BaselineError {
    fn from(e: StoreError) -> Self {
        BaselineError::Image(e)
    }
}

impl From<JournaledError> for BaselineError {
    fn from(e: JournaledError) -> Self {
        BaselineError::Journal(e)
    }
}

/// How fast an image's chunks go to the disk: `bytes_a_second` at first,
/// and twice as fast after every `doubles_every`.
///
/// Nobody waits for an image, and at the disk's own speed its chunks leave
/// the journal's syncs, which every write waits for, next to nothing. The
/// rate grows because the snapshot is held meanwhile: an image far larger
/// than the first rate allows for still ends in tens of seconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImagePace {
    /// The first rate.
    pub bytes_a_second: NonZeroU64,
    /// How long until it has doubled.
    pub doubles_every: Duration,
}

impl ImagePace {
    /// How long after its start an image may have `written` bytes on the
    /// disk.
    fn due(&self, written: u64) -> Duration {
        // `r * 2^(t / d)` over time is `(2^(t / d) - 1) * r * d / ln 2` bytes.
        let doubles = self.doubles_every.as_secs_f64().max(1e-9);
        let scale = self.bytes_a_second.get() as f64 * doubles / LN_2;
        Duration::from_secs_f64(doubles * (written as f64 / scale).ln_1p() / LN_2)
    }
}

/// A publication whose snapshot is pinned and whose image is still to
/// be produced (task-d51).
///
/// Holding it holds the snapshot, and the engine cannot reuse pages
/// freed while a snapshot is open: the file grows by about what is
/// written meanwhile. [`Pinned::write`] releases it as soon as the image
/// is produced, and a deadline bounds how long that may take.
pub struct Pinned<V> {
    view: GatedView<V>,
    /// What the view's rows of executed history and of the event log lie
    /// over (task-d117, step 4).
    history: HistoryImageV1,
    /// The segments that names.
    segments: ImageSegments,
    origin: RecordOrigin,
    represented: LocalJournalSeq,
    pin: Duration,
    pace: Option<ImagePace>,
}

impl<V: OrderedRead> Pinned<V> {
    /// Hold the image's chunks to `pace`, where there is one.
    #[must_use]
    pub fn paced(mut self, pace: Option<ImagePace>) -> Self {
        self.pace = pace;
        self
    }

    /// The sequence the image will represent (`C` once published).
    pub fn represented(&self) -> LocalJournalSeq {
        self.represented
    }

    /// Step 2: produce the image from the snapshot and write it as a
    /// complete inactive image.
    ///
    /// Touches neither the store's writer nor the journal, so it runs on
    /// any thread while the owner goes on committing. Each chunk is
    /// written to its file as it is sealed (task-d126), so the export
    /// holds one chunk, and the snapshot is held until the last chunk is
    /// written, and released before the manifest, the syncs and the
    /// rename (or a failed export's cleanup). A read after `deadline`, or
    /// a chunk written past it, fails the export as
    /// [`BaselineError::Abandoned`] and leaves no image; the manifest and
    /// the rename after the last chunk are not interrupted.
    pub fn write(
        self,
        images: &LocalCheckpointStore,
        limits: &LocalLimits,
        deadline: Option<Instant>,
    ) -> Result<Written, BaselineError> {
        let started = Instant::now();
        let mut written = 0;
        let (chunks, abandoned) = {
            let bounded = Bounded::new(self.view.view(), deadline);
            let chunks = images.stream_chunks(
                &bounded,
                &self.history,
                self.origin,
                self.represented,
                limits,
                |bytes| {
                    written += bytes as u64;
                    if let Some(pace) = &self.pace {
                        let due = started + pace.due(written);
                        let until = deadline.map_or(due, |deadline| due.min(deadline));
                        std::thread::sleep(until.saturating_duration_since(Instant::now()));
                    }
                    bounded.check().map_err(LocalError::from)
                },
            );
            (chunks, bounded.exceeded.get())
        };
        // Nothing reads the snapshot past the last chunk, so the engine
        // may reuse its pages while the image is sealed.
        drop(self.view);
        let streamed = chunks.seal();
        let took = started.elapsed();
        let image = match streamed {
            Ok(image) => image,
            Err(_) if abandoned => return Err(BaselineError::Abandoned),
            Err(StreamedError::Export(e)) => return Err(e.into()),
            Err(StreamedError::Image(e)) => return Err(e.into()),
        };
        self.segments.are_files().map_err(JournaledError::Engine)?;
        // The files' writes are inside the export's time now; `export`
        // is the rest of it, so the two still add up to the step.
        Ok(Written {
            pointer: image.pointer,
            segments: self.segments,
            pin: self.pin,
            export: took.saturating_sub(image.write),
            write: image.write,
        })
    }
}

/// An image written and not yet selected: what [`Pinned::write`] hands
/// back to the thread that owns the store.
#[derive(Clone, Debug)]
pub struct Written {
    /// The pointer that would select it.
    pub pointer: CheckpointPointerV1,
    /// The segments it names, whose files stay while they are held.
    pub segments: ImageSegments,
    /// How long the pin took.
    pub pin: Duration,
    /// How long producing the image took, and waiting where it was paced.
    pub export: Duration,
    /// How long writing it took.
    pub write: Duration,
}

/// An image whose pointer is queued for the store's journal worker
/// (task-d66): what [`LocalBaseline::queue_local`] hands back, and what
/// [`LocalBaseline::take_local`] turns into the publication.
#[derive(Clone, Debug)]
pub struct QueuedPointer {
    /// The image whose pointer is queued.
    pub written: Written,
}

/// A snapshot whose reads fail once a deadline has passed.
///
/// `export_local` reads a page at a time, so a read that refuses ends
/// the export within a page of the deadline.
pub(crate) struct Bounded<'a, V> {
    view: &'a V,
    deadline: Option<Instant>,
    exceeded: Cell<bool>,
}

impl<'a, V> Bounded<'a, V> {
    pub(crate) const fn new(view: &'a V, deadline: Option<Instant>) -> Self {
        Bounded {
            view,
            deadline,
            exceeded: Cell::new(false),
        }
    }

    fn check(&self) -> Result<(), EngineError> {
        match self.deadline {
            Some(deadline) if Instant::now() > deadline => {
                self.exceeded.set(true);
                Err(EngineError::new(
                    ErrorClass::Limit,
                    "the read of the pinned state ran past its deadline",
                ))
            }
            _ => Ok(()),
        }
    }
}

impl<V: OrderedRead> OrderedRead for Bounded<'_, V> {
    fn get(&self, collection: CollectionId, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        self.check()?;
        self.view.get(collection, key)
    }

    fn scan_page(
        &self,
        collection: CollectionId,
        request: &ScanRequest,
    ) -> Result<RowPage, EngineError> {
        self.check()?;
        self.view.scan_page(collection, request)
    }
}

/// Storage that keeps a local recovery baseline of its own.
///
/// A narrow seam rather than a method on the coordinator: publishing
/// needs the filesystem and the image format, and the coordinator is
/// deliberately ignorant of both. A caller holds the store the images
/// live in and asks for the cycle to be run against it.
pub trait LocalBaseline {
    /// The snapshot an image is produced from. It is sent to the thread
    /// that writes the image.
    type View: OrderedRead + Send + 'static;

    /// Journal records this node holds that the current baseline does
    /// not represent: `J - C`.
    ///
    /// Zero for a domain with no baseline and nothing durable. This is
    /// what a caller watches to decide when a publication is worth its
    /// I/O.
    fn unreclaimed(&self) -> u64;

    /// This domain's three durable frontiers `(J, M, C)`, or `None`
    /// where the projection is not attached (task-61).
    ///
    /// Reported as three numbers rather than one position because they
    /// are three different facts: `J - M` says whether this node is
    /// keeping up with its own durable log, and `M - C` says what a
    /// reclamation would still have to replay. A single "storage
    /// position" would hide both.
    fn frontiers(&self) -> Option<(u64, u64, u64)>;

    /// Step 1: pin a snapshot covering everything the projection has
    /// materialized.
    ///
    /// `Ok(None)` when there is nothing new to represent: the baseline
    /// already covers everything the projection has materialized, and
    /// an image of it would select the same state and retire nothing.
    fn pin_local(&mut self) -> Result<Option<Pinned<Self::View>>, BaselineError>;

    /// Pin a snapshot of what the projection has materialized, with the
    /// recovery map at its stamp, for reading alone: nothing is published
    /// from it (task-d152). It may be read on another thread, and holding
    /// it holds the engine's pages as [`Pinned`]'s does.
    fn pin_state(&self) -> Result<GatedView<Self::View>, BaselineError>;

    /// Steps 3 and 4 for an image [`Pinned::write`] wrote: append the
    /// pointer and retire the prefix. Step 5 is [`reclaim_local`]'s, and
    /// until it runs the publication says it reclaimed nothing.
    fn finish_local(&mut self, written: Written) -> Result<Publication, BaselineError>;

    /// Steps 3 and 4 off this thread (task-d66): queue the pointer for
    /// the store's journal worker, which appends it with the next group
    /// and retires the prefix once the append is synced, in that order.
    /// Nothing is written here. [`LocalBaseline::take_local`] gives the
    /// publication, and step 5 follows it as it follows
    /// [`LocalBaseline::finish_local`].
    fn queue_local(&mut self, written: Written) -> Result<QueuedPointer, BaselineError>;

    /// The publication `queued` became, once the group that carried its
    /// pointer is taken back; `None` while that group waits or is out.
    fn take_local(&mut self, queued: &QueuedPointer) -> Option<Result<Publication, BaselineError>>;

    /// Segments of executed history that are due to be written (task-d117,
    /// step 4), if any are and none is being: a job for another thread.
    /// [`LocalBaseline::take_history`] takes what it wrote.
    fn history_job(&mut self) -> Option<HistoryJob>;

    /// Take what the last [`LocalBaseline::history_job`] wrote. If it
    /// failed, its rows stay in memory and are due again.
    fn take_history(
        &mut self,
        written: Result<HistoryWritten, EngineError>,
    ) -> Result<(), BaselineError>;

    /// Run the publication cycle once, every step on this thread.
    ///
    /// `Ok(None)` when there is nothing new to represent, as for
    /// [`LocalBaseline::pin_local`].
    fn publish_local(
        &mut self,
        images: &LocalCheckpointStore,
        limits: &LocalLimits,
    ) -> Result<Option<Publication>, BaselineError> {
        let Some(pinned) = self.pin_local()? else {
            return Ok(None);
        };
        let written = pinned.write(images, limits, None)?;
        let mut publication = self.finish_local(written)?;
        reclaim_local(images, &mut publication)?;
        Ok(Some(publication))
    }
}

/// Attach `domain` as a node boots it (task-d117, step 2): at the baseline
/// its journal selects, with the recovery map rebuilt from the image that
/// baseline names in `images` and the journal above it. With no baseline,
/// the whole journal is the redo.
///
/// The projection is attached as it is: one behind the baseline is
/// refused as invalid, and reinstalling it from the image is the caller's.
pub fn attach_at_baseline<J: JournalEngine, E: LocalEngine>(
    store: &mut JournaledStore<J, E>,
    images: &LocalCheckpointStore,
    domain: DomainId,
    shard: ShardId,
    engine: E,
) -> Result<StorageStreamId, BaselineError> {
    let segments = images.segments(store.identity(), domain)?;
    let image = match store.recovery_baseline(domain)? {
        // `load` checks the image against its pointer; one not pinned at
        // what it represents is an invalid image, as `load` reports one.
        Some(pointer) => images
            .load(&pointer)?
            .recovery_image(Some(segments))
            .map_err(|e| BaselineError::Image(StoreError::Invalid(e)))?,
        None => RecoveryImage::initial()
            .keep_history_in(segments, &HistoryImageV1::default())
            .map_err(JournaledError::Engine)?,
    };
    let stream = store.attach_with_image(domain, shard, engine, image)?;
    store.remove_leftovers(domain)?;
    Ok(stream)
}

/// Step 5: remove the images `publication` supersedes, and record what
/// it removed and how long that took.
///
/// Last, and on any thread: an image is removed only once a newer one
/// is durably selected, so a crash anywhere before it leaves a baseline
/// that still loads, and nothing but this removes an image. A failure
/// leaves the publication standing and the images on disk for the next
/// one to remove.
pub fn reclaim_local(
    images: &LocalCheckpointStore,
    publication: &mut Publication,
) -> Result<(), BaselineError> {
    let started = Instant::now();
    publication.reclaimed = images.reclaim(&publication.pointer)?;
    publication.phases.reclaim = started.elapsed();
    Ok(())
}

impl<J: JournalEngine, E: LocalEngine> LocalBaseline for JournaledDomain<J, E>
where
    <E::Reader as SnapshotSource>::View: Send + 'static,
{
    type View = WithRecovery<<E::Reader as SnapshotSource>::View>;

    fn unreclaimed(&self) -> u64 {
        self.store().frontiers(self.domain()).map_or(0, |f| {
            f.durable().get().saturating_sub(f.checkpoint().get())
        })
    }

    fn frontiers(&self) -> Option<(u64, u64, u64)> {
        self.store().frontiers(self.domain()).map(|f| {
            (
                f.durable().get(),
                f.materialized().get(),
                f.checkpoint().get(),
            )
        })
    }

    fn pin_local(&mut self) -> Result<Option<Pinned<Self::View>>, BaselineError> {
        let domain = self.domain();
        let store = self.store();
        let frontiers = store.frontiers(domain).ok_or(BaselineError::Unattached)?;
        // `M`, not `J`. What the image can represent is what the
        // projection has applied; a durable record the projection still
        // owes is an obligation this node has taken on and does not yet
        // hold, and an image claiming it would be a baseline missing
        // what its own pointer promised.
        if frontiers.materialized() <= frontiers.checkpoint() {
            return Ok(None);
        }
        let origin = store.origin(domain).ok_or(BaselineError::Unattached)?;
        // The snapshot is pinned after the frontier is read, and one
        // `&mut` owns both, so it covers at least `M` as read. A
        // materializer on its own thread may have committed since, so it
        // can be ahead. The image represents exactly the snapshot's stamp
        // (task-d117, step 2): it carries the recovery map at that stamp,
        // which the next attach lays the records after it over, so the
        // pointer has to name the stamp the map is at, not one below it.
        // The snapshot's stamp is materialized, so it is durable in the
        // journal. What is committed after the pin is not in the snapshot,
        // so the image may be produced on another thread while it is.
        let started = Instant::now();
        let view = store
            .reader(domain)
            .ok_or(BaselineError::Unattached)?
            .recovery_snapshot()?;
        let represented = view.meta().stamp.journal_seq();
        let (view, history, segments) = view.for_image();
        Ok(Some(Pinned {
            view,
            history,
            segments,
            origin,
            represented,
            pin: started.elapsed(),
            pace: None,
        }))
    }

    fn pin_state(&self) -> Result<GatedView<Self::View>, BaselineError> {
        let reader = self
            .store()
            .reader(self.domain())
            .ok_or(BaselineError::Unattached)?;
        Ok(reader.recovery_snapshot()?)
    }

    fn finish_local(&mut self, written: Written) -> Result<Publication, BaselineError> {
        let domain = self.domain();
        // Why an image produced while this thread went on serving is
        // still the baseline it claims: under one origin, a position
        // names one projection state, because the projection is the
        // journal's prefix applied in order. So an image of (origin,
        // `represented`) stays valid whatever was committed after the
        // pin, provided the origin is still the domain's -- checked here
        // -- and `C <= M` holds -- checked by `publish_checkpoint`.
        //
        // A domain reattached since the pin, from a peer's baseline
        // (task-d08), has another origin, and the image describes
        // storage it no longer has. It is left unselected, and the next
        // publication's reclaim removes it. A reinstall from this node's
        // own image keeps the origin and replays to the same state, and
        // happens at attach, not while a publication is in flight.
        if self.store().origin(domain) != Some(written.pointer.origin) {
            return Err(BaselineError::Superseded);
        }
        // The image's segments stay from here on: the pointer may be in the
        // journal whatever the append says.
        hold_segments(self, &written)?;
        // Step 3 and step 4, in that order and inside the journal.
        let published = self
            .store_mut()
            .publish_checkpoint(domain, &written.pointer)?;
        Ok(publication(&written, published))
    }

    fn queue_local(&mut self, written: Written) -> Result<QueuedPointer, BaselineError> {
        let domain = self.domain();
        // The image is still the baseline it claims for the reasons
        // `finish_local` gives, asked here before the pointer is queued.
        // The origin cannot change while it is: a reattach replaces the
        // store's domain, queue and all.
        if self.store().origin(domain) != Some(written.pointer.origin) {
            return Err(BaselineError::Superseded);
        }
        hold_segments(self, &written)?;
        self.store_mut()
            .queue_checkpoint(domain, &written.pointer)?;
        Ok(QueuedPointer { written })
    }

    fn history_job(&mut self) -> Option<HistoryJob> {
        let domain = self.domain();
        self.store_mut().history_job(domain)
    }

    fn take_history(
        &mut self,
        written: Result<HistoryWritten, EngineError>,
    ) -> Result<(), BaselineError> {
        let domain = self.domain();
        Ok(self.store_mut().take_history(domain, written)?)
    }

    fn take_local(&mut self, queued: &QueuedPointer) -> Option<Result<Publication, BaselineError>> {
        let domain = self.domain();
        let published = self.store_mut().take_published(domain)?;
        Some(
            published
                .map(|published| publication(&queued.written, published))
                .map_err(BaselineError::from),
        )
    }
}

/// Keep the segments the image `written` names.
fn hold_segments<J: JournalEngine, E: LocalEngine>(
    domain: &mut JournaledDomain<J, E>,
    written: &Written,
) -> Result<(), JournaledError> {
    let of = domain.domain();
    let (at, segments) = (written.pointer.represented, written.segments.clone());
    domain.store_mut().hold_history(of, at, segments)
}

/// The publication of the image `written`, its pointer published.
fn publication(written: &Written, published: Published) -> Publication {
    Publication {
        pointer: written.pointer,
        represented: published.published,
        retired: published.retired,
        reclaimed: 0,
        phases: Phases {
            pin: written.pin,
            export: written.export,
            write: written.write,
            journal: published.phases,
            reclaim: Duration::ZERO,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An image's rate starts where it is told to and doubles: a small
    /// image takes its bytes at the first rate, and one of 100 GB is still
    /// written well inside the minute it may hold its snapshot.
    #[test]
    fn a_paced_image_starts_slowly_and_ends_in_time() {
        let pace = ImagePace {
            bytes_a_second: NonZeroU64::new(16 << 20).unwrap(),
            doubles_every: Duration::from_secs(5),
        };
        let seconds = |bytes: u64| pace.due(bytes).as_secs_f64();
        assert_eq!(pace.due(0), Duration::ZERO);
        assert!((seconds(1 << 20) - 1.0 / 16.0).abs() < 0.001);
        // Five seconds in, it is at twice the rate.
        let five = (5.0 * f64::from(16 << 20) / LN_2) as u64;
        assert!((seconds(five) - 5.0).abs() < 0.001);
        assert!((seconds(five + (32 << 20)) - 6.0).abs() < 0.07);
        assert!(seconds(100 << 30) < 50.0);
        assert!(seconds(u64::MAX).is_finite());
    }
}
