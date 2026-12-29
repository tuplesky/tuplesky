//! Watch output, written off the domain loop (#312 finding 2).
//!
//! The domain loop selects what each watch is owed: it pumps the hub under
//! a fresh authorization barrier, which is the loop's work and stays the
//! loop's. Writing it is not. A write waits on the consumer's flow control
//! and on the budgets every other stream shares, and a consumer that stops
//! reading makes that wait as long as the write's deadline allows. Waited
//! on the loop, it held up consensus, elections and every other caller for
//! that long, frame after frame.
//!
//! So each live watch has a worker: a task that owns the watch's stream
//! and writes what the loop hands it, one batch at a time. The loop hands
//! a worker one batch at most while it writes another, so a watch holds at
//! most two pumps' worth of frames outside its hub queue. A worker that is
//! still writing is not pumped: what the watch is owed waits in the hub,
//! whose queue is bounded per watch and closes a watch that overflows it
//! as a slow consumer. The worker wakes the loop once it takes the batch
//! it was handed, so the watch is pumped again without waiting for other
//! work to wake the loop.
//!
//! Each write has the stream's one deadline across its admission and its
//! write, and ends at once when the connection closes. A write that fails
//! ends the worker, and the loop forgets the subscription at its next
//! pass: nobody is left to deliver to. So does a consumer that stops the
//! stream while the worker waits for a batch: on a quiet domain none may
//! come, and the watch would stay until its connection closed (#473
//! review).
//!
//! Workers are bounded by what they serve: one per live watch, each a
//! stream the connection's lane allows, holding at most the two batches
//! above. The loop's own share is bounded too: at most [`PUMPS_PER_PASS`]
//! pumps that select output in one pass, each at most the frontend's pump
//! bound, taken round the watches in turn; a pass that stops short of the
//! last watch, or that selected output, takes another at once.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, mpsc};

/// The most pumps that select output in one pass of the domain loop.
pub const PUMPS_PER_PASS: usize = 64;

/// A watch: its connection and the client's identifier for it.
pub type Key = (u64, u64);

/// One pump's frames, in order.
pub type Batch = Vec<Vec<u8>>;

/// Room for one batch handed to a watch's worker.
pub type Room = mpsc::OwnedPermit<Batch>;

/// The stream a watch's output is written onto.
pub trait WatchStream: Send + 'static {
    /// Write one frame and leave the stream open. Whether it was written:
    /// a frame that was not ends the subscription.
    fn push(&mut self, frame: &[u8]) -> impl Future<Output = bool> + Send;

    /// Ends when the consumer has stopped the stream.
    fn stopped(&mut self) -> impl Future<Output = ()> + Send;

    /// End the stream orderly, having written what there was.
    fn finish(self);
}

impl WatchStream for coord_transport::Responder {
    async fn push(&mut self, frame: &[u8]) -> bool {
        coord_transport::Responder::push(self, frame).await.is_ok()
    }

    async fn stopped(&mut self) {
        coord_transport::Responder::stopped(self).await;
    }

    fn finish(self) {
        let _ = coord_transport::Responder::finish(self);
    }
}

/// What the workers tell the loop.
#[derive(Default)]
struct Shared {
    /// Watches whose write failed or whose consumer stopped the stream,
    /// by key and worker.
    lost: Mutex<Vec<(Key, u64)>>,
    /// Frames written onto watch streams.
    written: AtomicU64,
}

/// The loop's end of one watch's worker.
struct Worker {
    batches: mpsc::Sender<Batch>,
    /// Set by the loop when it found no room for a batch; the worker
    /// wakes the loop once it makes room.
    wanted: Arc<AtomicBool>,
    /// Which worker this is: a key the client opens again after a watch
    /// ended is a different subscription, and the old worker's loss is
    /// not the new one's.
    serial: u64,
}

/// Every live watch's worker, and the loop's place among them.
pub struct Deliveries {
    live: BTreeMap<Key, Worker>,
    shared: Arc<Shared>,
    /// Notified when a worker makes room the loop wanted, or ends lost.
    wake: Arc<Notify>,
    serial: u64,
    /// The last watch the previous pass reached, when it stopped short.
    cursor: Option<Key>,
    /// Whether the last pass left work for another at once.
    backlog: bool,
}

impl Default for Deliveries {
    fn default() -> Self {
        Self {
            live: BTreeMap::new(),
            shared: Arc::default(),
            wake: Arc::new(Notify::new()),
            serial: 0,
            cursor: None,
            backlog: false,
        }
    }
}

impl Deliveries {
    /// Start writing a watch's output onto `stream`, on a worker of its
    /// own. Whether a live watch under `key` was displaced: it ends
    /// orderly once it has written what it was handed.
    pub fn start(&mut self, key: Key, stream: impl WatchStream) -> bool {
        let (batches, taken) = mpsc::channel(1);
        let wanted = Arc::new(AtomicBool::new(false));
        self.serial += 1;
        let serial = self.serial;
        tokio::spawn(deliver(
            stream,
            taken,
            Arc::clone(&wanted),
            Arc::clone(&self.shared),
            Arc::clone(&self.wake),
            (key, serial),
        ));
        self.live
            .insert(
                key,
                Worker {
                    batches,
                    wanted,
                    serial,
                },
            )
            .is_some()
    }

    /// Write `frames` onto `stream` and end it, off the loop: a watch
    /// that ends before it starts, with its close.
    pub fn close_with(&self, stream: impl WatchStream, frames: Batch) {
        let (batches, taken) = mpsc::channel(1);
        let _ = batches.try_send(frames);
        drop(batches);
        tokio::spawn(deliver(
            stream,
            taken,
            Arc::new(AtomicBool::new(false)),
            Arc::clone(&self.shared),
            Arc::clone(&self.wake),
            ((0, 0), 0),
        ));
    }

    /// The watch under `key` is over: its worker writes what it was
    /// handed and ends the stream orderly.
    pub fn end(&mut self, key: Key) {
        self.live.remove(&key);
    }

    /// The connection closed: every watch on it is over.
    pub fn close_connection(&mut self, connection: u64) {
        self.live.retain(|(c, _), _| *c != connection);
    }

    /// Whether any watch is live.
    pub fn is_empty(&self) -> bool {
        self.live.is_empty()
    }

    /// Frames written onto watch streams so far.
    pub fn written(&self) -> u64 {
        self.shared.written.load(Ordering::Relaxed)
    }

    /// What wakes the loop for its watches.
    pub fn wake(&self) -> Arc<Notify> {
        Arc::clone(&self.wake)
    }

    /// Whether the last pass left work for another at once. Never with
    /// no watch live: a pass whose output was the last watch's close, or
    /// whose last worker was lost since, leaves nothing to pump, and an
    /// idle loop must not take passes for it (#401 review).
    pub fn backlog(&self) -> bool {
        self.backlog && !self.live.is_empty()
    }

    /// The live watches lost since the last look, no longer live: each
    /// subscription is to be forgotten.
    pub fn take_lost(&mut self) -> Vec<Key> {
        let reported =
            std::mem::take(&mut *self.shared.lost.lock().unwrap_or_else(|e| e.into_inner()));
        let mut lost = Vec::new();
        for (key, serial) in reported {
            if self
                .live
                .get(&key)
                .is_some_and(|worker| worker.serial == serial)
            {
                self.live.remove(&key);
                lost.push(key);
            }
        }
        lost
    }

    /// The live watches in this pass's order: after the one the last pass
    /// stopped at, round to it.
    pub fn order(&self) -> Vec<Key> {
        let Some(cursor) = self.cursor else {
            return self.live.keys().copied().collect();
        };
        use std::ops::Bound::{Excluded, Unbounded};
        self.live
            .range((Excluded(cursor), Unbounded))
            .chain(self.live.range(..=cursor))
            .map(|(key, _)| *key)
            .collect()
    }

    /// Room for one batch to the watch under `key`, if its worker has
    /// taken what it was handed. With none, the worker wakes the loop
    /// once it has.
    pub fn room(&self, key: Key) -> Option<Room> {
        let worker = self.live.get(&key)?;
        match worker.batches.clone().try_reserve_owned() {
            Ok(room) => Some(room),
            // The worker ended, and said why.
            Err(mpsc::error::TrySendError::Closed(_)) => None,
            Err(mpsc::error::TrySendError::Full(_)) => {
                worker.wanted.store(true, Ordering::SeqCst);
                // It may have taken the batch before it could see that
                // the loop wanted room; then there is room now.
                worker.batches.clone().try_reserve_owned().ok()
            }
        }
    }

    /// A pass ended at `reached`, the last watch it looked at, short of
    /// the last of them if `short`; whether it selected any output.
    pub fn passed(&mut self, reached: Option<Key>, short: bool, selected: bool) {
        self.cursor = if short { reached } else { None };
        self.backlog = short || selected;
    }
}

/// One watch's worker: write each batch it is handed, in order, then end
/// the stream orderly once the loop lets go. A write that fails ends it
/// at once: the failed write has already reset the stream
/// ([`coord_transport::Responder::push`]), so dropping it ends nothing more.
/// So does the consumer stopping the stream, which ended it.
async fn deliver(
    mut stream: impl WatchStream,
    mut batches: mpsc::Receiver<Batch>,
    wanted: Arc<AtomicBool>,
    shared: Arc<Shared>,
    wake: Arc<Notify>,
    lost_as: (Key, u64),
) {
    let lost = || {
        shared
            .lost
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(lost_as);
        wake.notify_one();
    };
    loop {
        let next = tokio::select! {
            biased;
            next = batches.recv() => next,
            () = stream.stopped() => return lost(),
        };
        let Some(frames) = next else {
            break;
        };
        if wanted.swap(false, Ordering::SeqCst) {
            wake.notify_one();
        }
        for frame in &frames {
            if !stream.push(frame).await {
                return lost();
            }
            shared.written.fetch_add(1, Ordering::Relaxed);
        }
    }
    stream.finish();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A stream that records what it is given, and that can be made to
    /// stop reading or to fail.
    #[derive(Clone, Default)]
    struct Probe {
        frames: Arc<Mutex<Vec<Vec<u8>>>>,
        finished: Arc<AtomicBool>,
        /// While set, a push waits.
        stalled: Arc<AtomicBool>,
        /// Pushes fail.
        broken: Arc<AtomicBool>,
        /// The consumer stopped the stream.
        stopped: Arc<AtomicBool>,
    }

    impl WatchStream for Probe {
        async fn push(&mut self, frame: &[u8]) -> bool {
            while self.stalled.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            if self.broken.load(Ordering::SeqCst) {
                return false;
            }
            self.frames.lock().unwrap().push(frame.to_vec());
            true
        }

        async fn stopped(&mut self) {
            while !self.stopped.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }

        fn finish(self) {
            self.finished.store(true, Ordering::SeqCst);
        }
    }

    async fn until(what: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !what() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("within the bound");
    }

    /// Frames handed to a worker are written in order, and the stream
    /// ends orderly once the loop lets the watch go.
    #[tokio::test]
    async fn a_worker_writes_what_it_is_handed_and_ends_orderly() {
        let mut out = Deliveries::default();
        let probe = Probe::default();
        assert!(!out.start((1, 7), probe.clone()));
        out.room((1, 7))
            .expect("room")
            .send(vec![b"a".to_vec(), b"b".to_vec()]);
        until(|| probe.frames.lock().unwrap().len() == 2).await;
        out.room((1, 7)).expect("room").send(vec![b"c".to_vec()]);
        out.end((1, 7));
        until(|| probe.finished.load(Ordering::SeqCst)).await;
        assert_eq!(
            *probe.frames.lock().unwrap(),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(out.written(), 3);
        assert!(out.is_empty());
    }

    /// A worker whose consumer stopped reading holds one batch and is
    /// handed one more at most; the loop is never made to wait, and is
    /// woken once there is room again (#312 finding 2).
    #[tokio::test]
    async fn a_stalled_worker_is_handed_one_batch_more_and_wakes_the_loop_for_the_next() {
        let mut out = Deliveries::default();
        let probe = Probe::default();
        probe.stalled.store(true, Ordering::SeqCst);
        out.start((1, 7), probe.clone());
        out.room((1, 7)).expect("room").send(vec![b"a".to_vec()]);
        // The worker takes the first batch and waits writing it.
        until(|| out.room((1, 7)).is_some()).await;
        out.room((1, 7)).expect("room").send(vec![b"b".to_vec()]);
        // A wake the wait above asked for is spent first: a spare wake
        // costs the loop one pass, and is not what this looks for.
        let wake = out.wake();
        let _ = tokio::time::timeout(Duration::from_millis(50), wake.notified()).await;
        assert!(out.room((1, 7)).is_none(), "a third batch found room");
        let woken = wake.notified();
        probe.stalled.store(false, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(5), woken)
            .await
            .expect("the worker woke the loop once it made room");
        assert!(out.room((1, 7)).is_some());
        until(|| probe.frames.lock().unwrap().len() == 2).await;
    }

    /// A write that fails ends the worker and reports the watch lost,
    /// once; a key opened again after it is a new subscription that the
    /// old worker's loss does not touch.
    #[tokio::test]
    async fn a_failed_write_reports_the_watch_lost_and_not_its_successor() {
        let mut out = Deliveries::default();
        let probe = Probe::default();
        probe.broken.store(true, Ordering::SeqCst);
        out.start((1, 7), probe.clone());
        out.room((1, 7)).expect("room").send(vec![b"a".to_vec()]);
        until(|| !out.shared.lost.lock().unwrap().is_empty()).await;
        assert_eq!(out.take_lost(), vec![(1, 7)]);
        assert!(out.is_empty());
        assert!(out.take_lost().is_empty());
        assert!(
            !probe.finished.load(Ordering::SeqCst),
            "a lost stream is reset, not finished"
        );

        // The same key, opened again while an older worker's loss is
        // still to be reported.
        let old = Probe::default();
        old.broken.store(true, Ordering::SeqCst);
        out.start((1, 8), old);
        out.room((1, 8)).expect("room").send(vec![b"x".to_vec()]);
        until(|| !out.shared.lost.lock().unwrap().is_empty()).await;
        let new = Probe::default();
        out.start((1, 8), new.clone());
        assert!(
            out.take_lost().is_empty(),
            "the new subscription was taken for lost"
        );
        out.room((1, 8)).expect("room").send(vec![b"y".to_vec()]);
        until(|| new.frames.lock().unwrap().len() == 1).await;
    }

    /// A consumer that stops its stream while there is nothing to write is
    /// reported lost, and wakes the loop (#473 review).
    #[tokio::test]
    async fn a_stream_stopped_while_idle_reports_the_watch_lost() {
        let mut out = Deliveries::default();
        let probe = Probe::default();
        out.start((1, 7), probe.clone());
        out.room((1, 7)).expect("room").send(vec![b"a".to_vec()]);
        until(|| probe.frames.lock().unwrap().len() == 1).await;
        let wake = out.wake();
        let woken = wake.notified();
        probe.stopped.store(true, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(5), woken)
            .await
            .expect("the worker woke the loop");
        assert_eq!(out.take_lost(), vec![(1, 7)]);
        assert!(out.is_empty());
    }

    /// Each pass starts after the watch the last one stopped at, so a
    /// bounded pass reaches every watch in turn.
    #[tokio::test]
    async fn a_pass_that_stops_short_resumes_after_the_watch_it_reached() {
        let mut out = Deliveries::default();
        for id in 1..=4 {
            out.start((1, id), Probe::default());
        }
        assert_eq!(out.order(), vec![(1, 1), (1, 2), (1, 3), (1, 4)]);
        out.passed(Some((1, 2)), true, true);
        assert!(out.backlog());
        assert_eq!(out.order(), vec![(1, 3), (1, 4), (1, 1), (1, 2)]);
        out.passed(Some((1, 2)), false, false);
        assert!(!out.backlog());
        assert_eq!(out.order(), vec![(1, 1), (1, 2), (1, 3), (1, 4)]);
        // The watch a pass stopped at ended before the next.
        out.passed(Some((1, 2)), true, false);
        out.end((1, 2));
        assert_eq!(out.order(), vec![(1, 3), (1, 4), (1, 1)]);
    }

    /// A pass whose output was the last watch's close leaves no backlog:
    /// with no watch live there is nothing to pump, and an idle loop
    /// would otherwise take pass after pass for it (#401 review).
    #[tokio::test]
    async fn the_last_watch_closing_leaves_no_backlog() {
        let mut out = Deliveries::default();
        let probe = Probe::default();
        out.start((1, 7), probe.clone());
        out.room((1, 7))
            .expect("room")
            .send(vec![b"close".to_vec()]);
        out.end((1, 7));
        out.passed(Some((1, 7)), false, true);
        assert!(!out.backlog());
        until(|| probe.finished.load(Ordering::SeqCst)).await;

        // Nor does the last worker lost after a pass that selected some.
        let broken = Probe::default();
        broken.broken.store(true, Ordering::SeqCst);
        out.start((1, 8), broken);
        out.room((1, 8)).expect("room").send(vec![b"x".to_vec()]);
        out.passed(Some((1, 8)), false, true);
        until(|| !out.shared.lost.lock().unwrap().is_empty()).await;
        assert_eq!(out.take_lost(), vec![(1, 8)]);
        assert!(!out.backlog());
    }

    /// A watch that ends before it starts has its close written and its
    /// stream ended, off the loop.
    #[tokio::test]
    async fn a_close_before_the_start_is_written_and_the_stream_ended() {
        let out = Deliveries::default();
        let probe = Probe::default();
        out.close_with(probe.clone(), vec![b"close".to_vec()]);
        until(|| probe.finished.load(Ordering::SeqCst)).await;
        assert_eq!(*probe.frames.lock().unwrap(), vec![b"close".to_vec()]);
        assert_eq!(out.written(), 1);
    }
}
