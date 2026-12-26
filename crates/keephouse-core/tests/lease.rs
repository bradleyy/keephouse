//! The lock against a Keeper that loses replies.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::error::{Error, Result};
use keephouse_core::keeper::{Keeper, Member, MemberStatus, Versioned};
use keephouse_core::lease::{FREE, Holder, KeeperLease, LEASE_TTL, Lease, Lock, lock_path};
use keephouse_core::plan::StopFlag;
use keephouse_core::{Node, Role};

#[derive(Default)]
struct FakeKeeper {
    keys: Mutex<BTreeMap<String, Versioned>>,
    /// Do the next write, then fail as if the reply was lost.
    lose_reply: AtomicBool,
    /// Do nothing and fail.
    down: AtomicBool,
    /// Create the next key, then fail as if the reply was lost, and stay down.
    down_after_create: AtomicBool,
    /// Do the next write, then never answer.
    hang: AtomicBool,
    /// A node that takes 25 seconds to fail, and how often it was asked.
    hung_node: Option<&'static str>,
    waits: AtomicU32,
}

impl FakeKeeper {
    async fn up(&self, node: &Node) -> Result<()> {
        if self.hung_node == Some(node.id.as_str()) {
            self.waits.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(25)).await;
            return Err(Error::NotFound("answer".into()));
        }
        if self.down.load(Ordering::SeqCst) { Err(Error::NotFound("keeper".into())) } else { Ok(()) }
    }
    fn reply(&self, answer: bool) -> Result<bool> {
        if self.lose_reply.swap(false, Ordering::SeqCst) { Err(Error::NotFound("reply".into())) } else { Ok(answer) }
    }
}

#[async_trait]
impl Keeper for FakeKeeper {
    async fn members(&self, _: &Node) -> Result<Vec<Member>> {
        unreachable!()
    }
    async fn status(&self, _: &Node) -> Result<MemberStatus> {
        unreachable!()
    }
    async fn request_add(&self, _: &Node, _: &Member, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn request_remove(&self, _: &Node, _: u32) -> Result<()> {
        unreachable!()
    }
    async fn request_leadership(&self, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn get(&self, node: &Node, path: &str) -> Result<Option<Versioned>> {
        self.up(node).await?;
        Ok(self.keys.lock().unwrap().get(path).cloned())
    }
    async fn create(&self, node: &Node, path: &str, data: &str) -> Result<bool> {
        self.up(node).await?;
        let created = {
            let mut keys = self.keys.lock().unwrap();
            let free = !keys.contains_key(path);
            if free {
                keys.insert(path.into(), Versioned { data: data.into(), version: 0 });
            }
            free
        };
        if self.down_after_create.swap(false, Ordering::SeqCst) {
            self.down.store(true, Ordering::SeqCst);
            return Err(Error::NotFound("reply".into()));
        }
        self.reply(created)
    }
    async fn set(&self, node: &Node, path: &str, data: &str, version: i64) -> Result<bool> {
        self.up(node).await?;
        let written = match self.keys.lock().unwrap().get_mut(path) {
            Some(key) if key.version == version => {
                *key = Versioned { data: data.into(), version: version + 1 };
                true
            }
            _ => false,
        };
        if self.hang.swap(false, Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.reply(written)
    }
    async fn remove(&self, node: &Node, path: &str, version: i64) -> Result<bool> {
        self.up(node).await?;
        let mut keys = self.keys.lock().unwrap();
        let ours = keys.get(path).is_some_and(|k| k.version == version);
        if ours {
            keys.remove(path);
        }
        Ok(ours)
    }
}

fn node(id: &str) -> Node {
    Node { roles: [Role::Keeper].into(), keeper_id: Some(1), ..Node::new(id, "c", "k1") }
}

async fn take(keeper: &Arc<FakeKeeper>, run: &str) -> Result<KeeperLease> {
    let holder = Holder {
        run: run.into(),
        operation: format!("operation {run}"),
        place: "test".into(),
        step: "start".into(),
        beat: 0,
        finished: false,
    };
    KeeperLease::acquire(keeper.clone(), vec![node("k1"), node("k2")], "c", holder, &StopFlag::default()).await
}

#[tokio::test(start_paused = true)]
async fn a_live_holder_keeps_the_lock() {
    let keeper = Arc::new(FakeKeeper::default());
    let first = Arc::new(take(&keeper, "one").await.unwrap());
    let beating = tokio::spawn({
        let first = first.clone();
        async move {
            loop {
                tokio::time::sleep(LEASE_TTL / 4).await;
                first.renew("copy-data").await.unwrap();
            }
        }
    });
    let error = take(&keeper, "two").await.err().unwrap();
    assert!(
        matches!(&error, Error::Locked(who) if who.contains("operation one") && who.contains("copy-data")),
        "{error}"
    );
    beating.abort();
}

#[tokio::test(start_paused = true)]
async fn a_dead_holder_loses_the_lock_after_one_period_and_knows_it() {
    let keeper = Arc::new(FakeKeeper::default());
    let first = take(&keeper, "one").await.unwrap();
    let start = tokio::time::Instant::now();
    let second = take(&keeper, "two").await.unwrap();
    assert!(start.elapsed() >= LEASE_TTL);
    assert!(matches!(first.renew("late").await, Err(Error::Locked(_))));
    second.renew("go").await.unwrap();
    first.release().await.unwrap();
    second.renew("still mine").await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn whoever_waits_for_a_dead_run_can_be_stopped() {
    let keeper = Arc::new(FakeKeeper::default());
    drop(take(&keeper, "dead").await.unwrap());
    let (start, stop) = (tokio::time::Instant::now(), StopFlag::default());
    let holder = Holder {
        run: "two".into(),
        operation: "operation two".into(),
        place: "test".into(),
        step: "start".into(),
        beat: 0,
        finished: false,
    };
    let waits = KeeperLease::acquire(keeper.clone(), vec![node("k1")], "c", holder, &stop);
    let ctrl_c = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        stop.stop();
    };
    let (taken, ()) = tokio::join!(waits, ctrl_c);
    assert!(matches!(taken.err().unwrap(), Error::Stopped { .. }));
    assert!(start.elapsed() <= Duration::from_secs(7), "{:?}", start.elapsed());
}

/// Keeper has no leader for `outage` just when the minute of waiting is over.
async fn wait_through(keeper: &Arc<FakeKeeper>, outage: Duration) -> Result<KeeperLease> {
    let gone = async {
        tokio::time::sleep(LEASE_TTL - Duration::from_secs(5)).await;
        keeper.down.store(true, Ordering::SeqCst);
        tokio::time::sleep(outage).await;
        keeper.down.store(false, Ordering::SeqCst);
    };
    tokio::join!(take(keeper, "two"), gone).0
}

#[tokio::test(start_paused = true)]
async fn a_wait_is_not_lost_because_keeper_elects_a_leader() {
    let keeper = Arc::new(FakeKeeper::default());
    let first = take(&keeper, "one").await.unwrap();
    let alive = async {
        tokio::time::sleep(LEASE_TTL / 2).await;
        first.renew("copy-data").await.unwrap();
    };
    let (waited, ()) = tokio::join!(wait_through(&keeper, Duration::from_secs(20)), alive);
    let error = waited.err().unwrap();
    assert!(matches!(&error, Error::Locked(who) if who.contains("copy-data")), "{error}");

    // Now the first one is dead.
    wait_through(&keeper, Duration::from_secs(20)).await.unwrap().release().await.unwrap();

    // An outage that goes on is told.
    drop(take(&keeper, "dead").await.unwrap());
    let error = wait_through(&keeper, LEASE_TTL * 2).await.err().unwrap();
    assert!(matches!(error, Error::NotFound(_)), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_run_that_begins_while_keeper_elects_a_leader_gets_the_lock() {
    let keeper = Arc::new(FakeKeeper::default());
    let elected = async || {
        tokio::time::sleep(Duration::from_secs(20)).await;
        keeper.down.store(false, Ordering::SeqCst);
    };
    // The leader goes right after it has written the lock. Nobody else holds it, so nobody has to be waited for.
    keeper.down_after_create.store(true, Ordering::SeqCst);
    let (lease, ()) = tokio::join!(take(&keeper, "one"), elected());
    lease.unwrap().release().await.unwrap();

    keeper.down.store(true, Ordering::SeqCst);
    let (lease, ()) = tokio::join!(take(&keeper, "two"), elected());
    lease.unwrap().renew("a").await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn two_runs_that_find_a_dead_lock_do_not_both_get_it() {
    let keeper = Arc::new(FakeKeeper::default());
    drop(take(&keeper, "dead").await.unwrap());
    let (a, b) = tokio::join!(take(&keeper, "a"), take(&keeper, "b"));
    let holds = |lease: Result<KeeperLease>| async move {
        match lease {
            Ok(lease) => lease.renew("check").await.is_ok(),
            Err(_) => false,
        }
    };
    assert_eq!(u8::from(holds(a).await) + u8::from(holds(b).await), 1);
}

#[tokio::test(start_paused = true)]
async fn lost_replies_do_not_lose_the_lock() {
    let keeper = Arc::new(FakeKeeper::default());
    keeper.lose_reply.store(true, Ordering::SeqCst);
    let lease = take(&keeper, "one").await.unwrap();
    keeper.lose_reply.store(true, Ordering::SeqCst);
    lease.renew("a").await.unwrap();
    lease.renew("b").await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_renewal_that_nobody_waited_for_does_not_look_like_a_stolen_lock() {
    let keeper = Arc::new(FakeKeeper::default());
    let lease = take(&keeper, "one").await.unwrap();
    for last in [false, true] {
        keeper.hang.store(true, Ordering::SeqCst);
        let step_ended = tokio::time::timeout(Duration::from_secs(1), lease.renew("a")).await;
        assert!(step_ended.is_err());
        if last { lease.release().await.unwrap() } else { lease.renew("b").await.unwrap() }
    }
    let start = tokio::time::Instant::now();
    take(&keeper, "two").await.unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO, "the first run gave the lock back");
}

#[tokio::test(start_paused = true)]
async fn a_run_that_wakes_up_late_cannot_overwrite_a_later_holder() {
    let keeper = Arc::new(FakeKeeper::default());
    let stalled = take(&keeper, "stalled").await.unwrap();
    take(&keeper, "between").await.unwrap().release().await.unwrap();
    let holder = take(&keeper, "holder").await.unwrap();
    assert!(matches!(stalled.renew("late").await, Err(Error::Locked(who)) if who.contains("operation holder")));
    stalled.release().await.unwrap();
    holder.renew("still mine").await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_hung_node_is_waited_for_once() {
    let keeper = Arc::new(FakeKeeper { hung_node: Some("k1"), ..FakeKeeper::default() });
    let lease = take(&keeper, "one").await.unwrap();
    for _ in 0..5 {
        lease.renew("a").await.unwrap();
    }
    assert_eq!(keeper.waits.load(Ordering::SeqCst), 1);
}

/// Others count one period from the moment our renewal arrived. Whoever counts from the answer trusts the lock too long.
#[tokio::test(start_paused = true)]
async fn the_age_of_the_lock_counts_from_when_the_renewal_was_sent() {
    let keeper = Arc::new(FakeKeeper { hung_node: Some("k1"), ..FakeKeeper::default() });
    let start = tokio::time::Instant::now();
    let lease = take(&keeper, "one").await.unwrap();
    let age = || lease.renewed_at().unwrap().elapsed();
    let sent = start.elapsed() - age();
    assert!(keeper.waits.load(Ordering::SeqCst) == 1 && sent <= start.elapsed(), "{sent:?}");
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(age() >= Duration::from_secs(9));
    keeper.down.store(true, Ordering::SeqCst);
    lease.renew("a").await.unwrap_err();
    assert!(age() >= Duration::from_secs(9), "a renewal that failed makes the lock no younger");
    keeper.down.store(false, Ordering::SeqCst);
    lease.renew("b").await.unwrap();
    assert!(age() < Duration::from_secs(9));
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_not_reported_as_a_lost_lock() {
    let keeper = Arc::new(FakeKeeper::default());
    let lease = take(&keeper, "one").await.unwrap();
    keeper.down.store(true, Ordering::SeqCst);
    assert!(!matches!(lease.renew("a").await, Err(Error::Locked(_)) | Ok(())));
    keeper.down.store(false, Ordering::SeqCst);
    lease.renew("b").await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_released_lock_is_free_at_once() {
    let keeper = Arc::new(FakeKeeper::default());
    take(&keeper, "one").await.unwrap().release().await.unwrap();
    let start = tokio::time::Instant::now();
    take(&keeper, "two").await.unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// The run ended and could not give the lock back. Nobody has to wait for it or to continue it.
#[tokio::test(start_paused = true)]
async fn the_lock_of_a_finished_run_is_free_at_once() {
    let keeper = Arc::new(FakeKeeper::default());
    let first = take(&keeper, "first").await.unwrap();
    let value = || keeper.keys.lock().unwrap()[&lock_path("c")].data.clone();
    assert!(matches!(Lock::read(&value()), Lock::Held(holder) if holder.run == "first"));
    first.finished().await.unwrap();
    assert_eq!(Lock::read(&value()), Lock::Free);
    // It goes on after all: the mark is gone.
    first.renew("one more").await.unwrap();
    assert!(matches!(Lock::read(&value()), Lock::Held(holder) if holder.step == "one more"));
    first.finished().await.unwrap();

    let start = tokio::time::Instant::now();
    let second = take(&keeper, "second").await.unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(matches!(first.renew("late").await, Err(Error::Locked(_))));
    first.release().await.unwrap();
    second.renew("still mine").await.unwrap();
}

#[test]
fn what_nobody_understands_is_not_free() {
    assert_eq!(Lock::read(FREE), Lock::Free);
    for odd in ["", "Free", "{}", "{\"run\":\"x\"}"] {
        assert_eq!(Lock::read(odd), Lock::Unreadable, "{odd}");
    }
    // Written before the mark existed.
    let old = r#"{"run":"r","operation":"o","place":"p","step":"s","beat":3}"#;
    assert!(matches!(Lock::read(old), Lock::Held(_)));
}
