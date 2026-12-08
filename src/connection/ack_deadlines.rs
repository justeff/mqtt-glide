//! Acknowledgement timeouts of a client's publishes, kept by one task per driver.
//!
//! A `tokio::time::timeout` per publish registers with, and on completion deregisters from,
//! the runtime's timer wheel under its lock. With many callers on many worker threads that
//! lock dominates a QoS 0 publish. Here a publish that has to wait writes its timeout and
//! waker into a table of its worker thread (one of [`SHARDS`], each under its own lock) and
//! takes them out again when done, so the sweeper only ever sees the publishes still waiting,
//! not every publish since its last turn, and a wait allocates nothing of its own.
//!
//! A publish sends only its timeout: the sweeper adds it to the time it first sees the entry, so
//! the publish reads no clock. A deadline is never early; while publishes come in the sweeper
//! stamps new entries and checks deadlines once per [`TICK`], so on a runtime that runs it on
//! time a deadline is late by at most about two ticks.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

/// How often a busy sweeper stamps new deadlines and checks them: a timeout may fire up to
/// about two of these late.
const TICK: Duration = Duration::from_millis(10);

/// Tables a client's waits are spread over, by the thread that starts them.
const SHARDS: usize = 16;

/// Slots a table keeps allocated once it is empty again.
const KEEP_CAPACITY: usize = 1024;

/// Shared by the client (registers deadlines) and the driver (runs the sweeper).
#[derive(Debug, Clone, Default)]
pub(crate) struct AckDeadlines(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    shards: [Shard; SHARDS],
    /// A sweeper was started; only the first one runs.
    claimed: AtomicBool,
    /// A sweeper is running; without one, waits fall back to a runtime timer.
    active: AtomicBool,
    /// A wait started since the sweeper last looked: it keeps ticking instead of going idle.
    touched: AtomicBool,
    /// The sweeper is asleep until its earliest deadline and must be told about new waits.
    idle: AtomicBool,
    wake: Notify,
    /// Waits the sweeper saw in the tables on its last turn, for tests.
    #[cfg(test)]
    kept: AtomicUsize,
}

/// One table, on a cache line pair of its own so that workers locking theirs do not contend.
#[derive(Debug, Default)]
#[repr(align(128))]
struct Shard(Mutex<Table>);

impl Shard {
    fn lock(&self) -> MutexGuard<'_, Table> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The waits started on one shard and not yet dropped.
#[derive(Debug, Default)]
struct Table {
    /// The waits, without gaps, so that a turn costs the waits still pending and no more.
    live: Vec<Live>,
    /// Where in `live` the wait of an id (a [`Race::at`]) is; [`GONE`] when none.
    position: Vec<u32>,
    /// Ids without a wait.
    free: Vec<u32>,
    /// A wait came in since the sweeper last stamped this table.
    fresh: bool,
    /// No stamped deadline is earlier: may be early (its wait gone since), never late.
    earliest: Option<Instant>,
}

/// [`Table::position`] of an id without a wait.
const GONE: u32 = u32::MAX;

#[derive(Debug)]
struct Live {
    id: u32,
    due: Due,
    /// Woken when the wait expires; taken then.
    waker: Option<Waker>,
}

/// When a wait expires.
#[derive(Debug, Clone, Copy)]
enum Due {
    /// Not seen by the sweeper yet: the timeout runs from when it is.
    Fresh(Duration),
    At(Instant),
    /// A timeout past the end of time.
    Never,
    /// Timed out; stays until its publish sees it (or drops the wait), which alone takes waits
    /// out.
    Expired,
}

impl Table {
    fn insert(&mut self, due: Due, waker: Waker) -> u32 {
        self.fresh = true;
        // More waits than u32::MAX cannot be in memory at once.
        let at = u32::try_from(self.live.len()).unwrap_or(GONE);
        let id = match self.free.pop() {
            Some(id) => {
                self.position[id as usize] = at;
                id
            }
            None => {
                self.position.push(at);
                u32::try_from(self.position.len() - 1).unwrap_or(GONE)
            }
        };
        self.live.push(Live {
            id,
            due,
            waker: Some(waker),
        });
        id
    }

    fn get_mut(&mut self, id: u32) -> Option<&mut Live> {
        let at = *self.position.get(id as usize)? as usize;
        self.live.get_mut(at)
    }

    /// Takes out the wait of `id`, moving the last one into its place.
    fn remove(&mut self, id: u32) -> Option<Live> {
        let at = *self.position.get(id as usize)? as usize;
        if at >= self.live.len() {
            return None;
        }
        let live = self.live.swap_remove(at);
        if let Some(moved) = self.live.get(at) {
            self.position[moved.id as usize] = u32::try_from(at).unwrap_or(GONE);
        }
        self.position[live.id as usize] = GONE;
        self.free.push(live.id);
        Some(live)
    }

    /// Stamps new waits from `now` and expires the ones due, their wakers into `expired`: work
    /// in the waits still in the table, not in the ones started since the last turn.
    fn sweep(&mut self, now: Instant, expired: &mut Vec<Waker>) {
        if self.live.is_empty() {
            // No wait holds an id: start the ids over, and give back what a burst took.
            self.position.clear();
            self.free.clear();
            self.fresh = false;
            self.earliest = None;
            if self.position.capacity() > KEEP_CAPACITY {
                self.live.shrink_to(KEEP_CAPACITY);
                self.position.shrink_to(KEEP_CAPACITY);
                self.free.shrink_to(KEEP_CAPACITY);
            }
            return;
        }
        let fresh = std::mem::take(&mut self.fresh);
        if !fresh && self.earliest.is_none_or(|earliest| earliest > now) {
            return;
        }
        let mut earliest: Option<Instant> = None;
        for live in &mut self.live {
            if let Due::Fresh(timeout) = live.due {
                live.due = now.checked_add(timeout).map_or(Due::Never, Due::At);
            }
            match live.due {
                Due::At(deadline) if deadline <= now => {
                    live.due = Due::Expired;
                    expired.extend(live.waker.take());
                }
                Due::At(deadline) => earliest = Some(earliest.map_or(deadline, |e| e.min(deadline))),
                Due::Fresh(_) | Due::Never | Due::Expired => {}
            }
        }
        self.earliest = earliest;
    }
}

thread_local! {
    /// The shard of the waits this thread starts.
    static SHARD: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS
    };
}

impl AckDeadlines {
    /// Waits for `answer` at most `timeout` from the first poll that has to wait (an answer
    /// there already costs no table entry); `None` when no sweeper runs (use a runtime timer).
    #[inline]
    pub(crate) fn race<'a, F>(&'a self, timeout: Duration, answer: &'a mut F) -> Option<Race<'a, F>>
    where
        F: Future + Unpin,
    {
        let shared = &*self.0;
        if !shared.active.load(Ordering::Acquire) {
            return None;
        }
        Some(Race {
            shared,
            timeout,
            at: None,
            answer,
        })
    }

    /// Times out deadlines until the returned future is dropped (with the driver).
    pub(crate) fn sweep(&self) -> impl Future<Output = ()> + Send + 'static {
        let shared = Arc::clone(&self.0);
        async move {
            if shared.claimed.swap(true, Ordering::AcqRel) {
                return;
            }
            let mut sweeper = Sweeper {
                shared,
                expired: Vec::new(),
            };
            sweeper.shared.active.store(true, Ordering::Release);
            sweeper.run().await;
        }
    }
}

impl Shared {
    /// Tells the sweeper about a new wait: it keeps ticking, or wakes from idle.
    fn touch(&self) {
        if !self.touched.load(Ordering::Relaxed) {
            self.touched.store(true, Ordering::Relaxed);
        }
        // Pairs with the fence in `Sweeper::sleep`: either it sees `touched`, or this sees idle.
        fence(Ordering::SeqCst);
        if self.idle.load(Ordering::Relaxed) && self.idle.swap(false, Ordering::AcqRel) {
            self.wake.notify_one();
        }
    }
}

/// A wait for an answer against its deadline: `Err(())` when the deadline came first; forgets
/// the deadline on drop.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub(crate) struct Race<'a, F> {
    shared: &'a Shared,
    timeout: Duration,
    /// Shard and id of the wait in its table, once a poll had to wait.
    at: Option<(usize, u32)>,
    answer: &'a mut F,
}

impl<F> Race<'_, F> {
    #[cfg(test)]
    fn expired(&self) -> bool {
        self.at.is_some_and(|(shard, id)| {
            self.shared.shards[shard]
                .lock()
                .get_mut(id)
                .is_some_and(|live| matches!(live.due, Due::Expired))
        })
    }
}

impl<F> Drop for Race<'_, F> {
    fn drop(&mut self) {
        if let Some((shard, id)) = self.at {
            // Dropped outside the lock: the waker may be the last handle of a task.
            let live = self.shared.shards[shard].lock().remove(id);
            drop(live);
        }
    }
}

impl<F: Future + Unpin> Future for Race<'_, F> {
    type Output = Result<F::Output, ()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Poll::Ready(answer) = Pin::new(&mut *this.answer).poll(cx) {
            return Poll::Ready(Ok(answer));
        }
        let shared = this.shared;
        let Some((shard, id)) = this.at else {
            // First wait: from now on the sweeper times it out.
            let waker = cx.waker().clone();
            let shard = SHARD.with(|shard| *shard);
            let id = shared.shards[shard].lock().insert(Due::Fresh(this.timeout), waker);
            this.at = Some((shard, id));
            shared.touch();
            return Poll::Pending;
        };
        let mut table = shared.shards[shard].lock();
        let replaced = match table.get_mut(id) {
            Some(Live { due: Due::Expired, .. }) | None => {
                // Taken out here, under the lock already held, instead of by the drop.
                let gone = table.remove(id);
                drop(table);
                this.at = None;
                drop(gone);
                return Poll::Ready(Err(()));
            }
            Some(live) if live.waker.as_ref().is_some_and(|waker| waker.will_wake(cx.waker())) => None,
            Some(live) => live.waker.replace(cx.waker().clone()),
        };
        drop(table);
        // Dropped outside the lock, as in `Race::drop`.
        drop(replaced);
        Poll::Pending
    }
}

struct Sweeper {
    shared: Arc<Shared>,
    /// Wakers of the waits expired on one turn, woken outside the table locks; kept for its
    /// capacity.
    expired: Vec<Waker>,
}

impl Drop for Sweeper {
    fn drop(&mut self) {
        self.shared.active.store(false, Ordering::Release);
    }
}

impl Sweeper {
    async fn run(&mut self) {
        let tick = tokio::time::sleep(TICK);
        tokio::pin!(tick);
        loop {
            let earliest = self.turn();
            if self.shared.touched.swap(false, Ordering::AcqRel) {
                // Busy: come back for new deadlines soon, without anyone having to wake us.
                tick.as_mut().reset(Instant::now() + TICK);
                tick.as_mut().await;
                continue;
            }
            self.sleep(tick.as_mut(), earliest).await;
        }
    }

    /// Stamps and expires every table; the earliest deadline left.
    fn turn(&mut self) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        #[cfg(test)]
        let mut kept = 0;
        // Every table is locked, also an empty one: `Shared::touch` relies on the lock order
        // this gives between a turn and a later wait.
        for shard in &self.shared.shards {
            let mut table = shard.lock();
            if table.live.is_empty() && table.position.is_empty() {
                continue;
            }
            // Read under the lock, after every entry in the table was put there: never early.
            table.sweep(Instant::now(), &mut self.expired);
            if let Some(deadline) = table.earliest {
                earliest = Some(earliest.map_or(deadline, |e| e.min(deadline)));
            }
            #[cfg(test)]
            {
                kept += table.live.len();
            }
        }
        #[cfg(test)]
        self.shared.kept.store(kept, Ordering::Relaxed);
        for waker in self.expired.drain(..) {
            waker.wake();
        }
        if self.expired.capacity() > KEEP_CAPACITY {
            self.expired.shrink_to(KEEP_CAPACITY);
        }
        earliest
    }

    /// Idle: sleeps until the earliest deadline or until a new wait starts.
    async fn sleep(&mut self, mut tick: Pin<&mut tokio::time::Sleep>, earliest: Option<Instant>) {
        self.shared.idle.store(true, Ordering::Relaxed);
        // Pairs with the fence in `Shared::touch`.
        fence(Ordering::SeqCst);
        if self.shared.touched.load(Ordering::Relaxed) {
            self.shared.idle.store(false, Ordering::Relaxed);
            return;
        }
        let woken = self.shared.wake.notified();
        match earliest {
            Some(deadline) => {
                tick.as_mut().reset(deadline);
                tokio::select! {
                    () = woken => {}
                    () = tick => {}
                }
            }
            None => woken.await,
        }
        self.shared.idle.store(false, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::sync::oneshot;

    // Tests that wait run on a paused clock (`start_paused`): time moves only when every task
    // waits, so the sweeper's ticks fire in order and no test depends on how long a tick is.

    fn running() -> (AckDeadlines, tokio::task::JoinHandle<()>) {
        let deadlines = AckDeadlines::default();
        let sweeper = tokio::spawn(deadlines.sweep());
        (deadlines, sweeper)
    }

    async fn until_active(deadlines: &AckDeadlines) {
        while !deadlines.0.active.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    }

    /// Polls the race once, so that the wait is in the sweeper's table.
    async fn wait_once<F: Future + Unpin>(race: &mut Race<'_, F>) {
        std::future::poll_fn(|cx| {
            assert!(Pin::new(&mut *race).poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    #[tokio::test]
    async fn without_a_sweeper_no_deadline_is_kept() {
        let deadlines = AckDeadlines::default();
        let (_tx, mut rx) = oneshot::channel::<()>();
        assert!(deadlines.race(Duration::from_secs(1), &mut rx).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_wait_expires_at_its_deadline() {
        let (deadlines, _sweeper) = running();
        until_active(&deadlines).await;
        let (_tx, mut rx) = oneshot::channel::<()>();
        let started = Instant::now();
        let race = deadlines
            .race(Duration::from_millis(50), &mut rx)
            .expect("sweeper runs");
        assert_eq!(race.await, Err(()));
        let waited = started.elapsed();
        // Late by at most the tick the sweeper stamped it on, never early.
        assert!(waited >= Duration::from_millis(50), "{waited:?}");
        assert!(waited <= Duration::from_millis(50) + 2 * TICK, "{waited:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_wins_and_the_sweeper_goes_idle() {
        let (deadlines, _sweeper) = running();
        until_active(&deadlines).await;
        let (tx, mut rx) = oneshot::channel::<u8>();
        let mut race = deadlines.race(Duration::from_secs(30), &mut rx).expect("sweeper runs");
        wait_once(&mut race).await;
        tx.send(7).expect("send");
        assert_eq!((&mut race).await, Ok(Ok(7)));
        drop(race);
        tokio::time::sleep(3 * TICK).await;
        assert!(deadlines.0.idle.load(Ordering::Acquire), "nothing left to time out");
        assert_eq!(deadlines.0.kept.load(Ordering::Relaxed), 0);
    }

    /// An answer there on the first poll leaves no entry for the sweeper.
    #[tokio::test(start_paused = true)]
    async fn an_answer_there_at_once_costs_no_entry() {
        let (deadlines, _sweeper) = running();
        until_active(&deadlines).await;
        let (tx, mut rx) = oneshot::channel::<u8>();
        tx.send(7).expect("send");
        let mut race = deadlines.race(Duration::from_secs(30), &mut rx).expect("sweeper runs");
        assert_eq!((&mut race).await, Ok(Ok(7)));
        assert!(race.at.is_none());
    }

    /// A shorter deadline pushed while the sweeper sleeps until a later one still fires on time.
    #[tokio::test(start_paused = true)]
    async fn a_shorter_deadline_wakes_an_idle_sweeper() {
        let (deadlines, _sweeper) = running();
        until_active(&deadlines).await;
        let (_long_tx, mut long_rx) = oneshot::channel::<()>();
        let mut long = deadlines
            .race(Duration::from_secs(30), &mut long_rx)
            .expect("sweeper runs");
        wait_once(&mut long).await;
        tokio::time::sleep(3 * TICK).await;
        assert!(deadlines.0.idle.load(Ordering::Acquire));

        let (_tx, mut rx) = oneshot::channel::<()>();
        let started = Instant::now();
        let short = deadlines
            .race(Duration::from_millis(20), &mut rx)
            .expect("sweeper runs");
        assert_eq!(short.await, Err(()));
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(!long.expired());
    }

    /// Dropped waits leave the tables at once: the sweeper keeps only the ones still waiting.
    #[tokio::test(start_paused = true)]
    async fn answered_deadlines_are_shed() {
        let (deadlines, _sweeper) = running();
        until_active(&deadlines).await;
        let (_stuck_tx, mut stuck_rx) = oneshot::channel::<()>();
        let mut stuck = deadlines
            .race(Duration::from_secs(30), &mut stuck_rx)
            .expect("sweeper runs");
        wait_once(&mut stuck).await;
        let mut most = 0;
        for _ in 0..50 {
            let mut channels: Vec<_> = (0..1_000).map(|_| oneshot::channel::<()>()).collect();
            let mut batch = Vec::new();
            for (_, rx) in &mut channels {
                let mut race = deadlines.race(Duration::from_secs(30), rx).expect("sweeper runs");
                wait_once(&mut race).await;
                batch.push(race);
            }
            tokio::time::sleep(TICK).await;
            drop(batch);
            most = most.max(deadlines.0.kept.load(Ordering::Relaxed));
        }
        tokio::time::sleep(2 * TICK).await;
        assert!(most <= 1_001, "kept {most} of 50001 deadlines");
        assert_eq!(
            deadlines.0.kept.load(Ordering::Relaxed),
            1,
            "only the stuck one is left"
        );
    }

    /// An expired wait leaves the table when its publish sees it, and takes out no other wait.
    #[tokio::test(start_paused = true)]
    async fn an_expired_wait_leaves_and_keeps_the_others() {
        let (deadlines, _sweeper) = running();
        until_active(&deadlines).await;
        let (_tx, mut rx) = oneshot::channel::<()>();
        let mut first = deadlines
            .race(Duration::from_millis(20), &mut rx)
            .expect("sweeper runs");
        assert_eq!((&mut first).await, Err(()));
        assert!(first.at.is_none(), "taken out when seen");
        let (_second_tx, mut second_rx) = oneshot::channel::<()>();
        let mut second = deadlines
            .race(Duration::from_secs(30), &mut second_rx)
            .expect("sweeper runs");
        wait_once(&mut second).await;
        drop(first);
        tokio::time::sleep(2 * TICK).await;
        assert_eq!(
            deadlines.0.kept.load(Ordering::Relaxed),
            1,
            "the second wait is still kept"
        );
        assert!(!second.expired());
    }

    #[tokio::test]
    async fn stopping_the_sweeper_falls_back_to_runtime_timers() {
        let (deadlines, sweeper) = running();
        until_active(&deadlines).await;
        sweeper.abort();
        let _ = sweeper.await;
        let (_tx, mut rx) = oneshot::channel::<()>();
        assert!(deadlines.race(Duration::from_secs(1), &mut rx).is_none());
    }
}
