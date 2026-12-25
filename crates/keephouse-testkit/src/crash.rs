//! Killing an operation at every point and running it again.

use std::fmt;
use std::future::Future;
use std::time::Duration;

use keephouse_core::error::Result;
use keephouse_core::lease::{Lock, lock_path};

use crate::sim::SimCluster;

/// Where the caller dies. Calls count from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    /// The call never reaches the cluster.
    Before(usize),
    /// The call takes effect and nobody reads the answer.
    After(usize),
}

impl SimCluster {
    /// Run `operation` as a new run of `kh` that dies at `point`. `None` means that it died there;
    /// otherwise it ended first. Nothing it left behind, such as a spawned task, can touch the
    /// cluster afterwards.
    pub async fn run_until<T, Fut>(&self, point: CrashPoint, operation: impl FnOnce(SimCluster) -> Fut) -> Option<T>
    where
        Fut: Future<Output = T>,
    {
        let caller = self.new_caller(Some(point));
        tokio::select! {
            biased;
            () = caller.died() => None,
            ended = operation(caller.clone()) => Some(ended),
        }
    }
}

/// No run takes this long on the paused clock. One that does waits for something that never comes.
const TOO_LONG: Duration = Duration::from_secs(24 * 3600);

/// Long enough for everything that a crash left under way to come to rest.
const LATER: Duration = Duration::from_secs(3600);

/// Prove that `operation` can be killed anywhere and simply run again.
///
/// For each call it makes, this builds a cluster, kills the operation right before that call, runs it
/// again to the end, and hands the final state to `invariant`. Then the same with a kill right after
/// the call. Each is done twice: with the second run starting at once, when the provider may still
/// show old facts, and an hour later. The invariant also sees the state of a run that was never
/// killed. Returns how many crashes it tried.
///
/// An operation that takes the lock, with [`SimCluster::locked_cx`] or a lease of its own, takes it
/// anew in every run. A run that was killed leaves its key behind, and the next one waits for a lease
/// period on the paused clock.
///
/// # Panics
/// When a run fails, a second run fails, or a statement has no responder; when the last run keeps the
/// lock; when a run does not end, which means 10,000 calls or a day on the paused clock; and when
/// `invariant` does. The output names the crash and lists the calls. Also when tokio's clock is not
/// paused: use it under `#[tokio::test(start_paused = true)]`.
pub async fn crash_everywhere<Fut>(
    build: impl Fn() -> SimCluster,
    operation: impl Fn(SimCluster) -> Fut,
    invariant: impl Fn(&SimCluster),
) -> usize
where
    Fut: Future<Output = Result<()>>,
{
    let mut crashes = 0;
    for kill in [CrashPoint::Before, CrashPoint::After] {
        for pause in [Duration::ZERO, LATER] {
            for number in 1.. {
                let sim = build();
                let story = Story { sim: &sim, point: kill(number), pause };
                let first = ends(sim.run_until(story.point, &operation)).await;
                let crashed = first.is_none();
                let last = if let Some(result) = first {
                    result
                } else {
                    crashes += 1;
                    tokio::time::advance(pause).await;
                    ends(operation(sim.new_caller(None))).await
                };
                if let Err(error) = last {
                    panic!("the {} run failed: {error}", if crashed { "second" } else { "only" });
                }
                sim.journal().assert_all_answered();
                assert_lock_is_free(&sim);
                invariant(&sim);
                drop(story);
                if !crashed {
                    break;
                }
            }
        }
    }
    crashes
}

/// A run that ended has nobody to wait for, so the lock must not keep the next one waiting.
fn assert_lock_is_free(sim: &SimCluster) {
    let key = sim.with(|state| state.keeper.keys.get(&lock_path(state.cluster.as_str())).cloned());
    match key.map(|key| Lock::read(&key.data)) {
        None | Some(Lock::Free) => {}
        Some(kept) => panic!("the last run ended and kept the lock: {kept:?}. Release the lease at the end"),
    }
}

async fn ends<T>(run: impl Future<Output = T>) -> T {
    let ended = tokio::time::timeout(TOO_LONG, run).await;
    ended.unwrap_or_else(|_| panic!("a run did not end within {TOO_LONG:?} on the paused clock"))
}

/// Tells which crash a failed assertion belongs to.
struct Story<'a> {
    sim: &'a SimCluster,
    point: CrashPoint,
    pause: Duration,
}

impl fmt::Display for Story<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "killed at {:?}, run again after {:?}; {}", self.point, self.pause, self.sim.journal())
    }
}

impl Drop for Story<'_> {
    #[allow(clippy::print_stderr)]
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{self}");
        }
    }
}
