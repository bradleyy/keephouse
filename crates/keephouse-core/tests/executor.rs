//! The executor's promises: skip what is done, stop at a refusal, prove each step, resume.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::error::{Error, Refusal, Result};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::keeper::{Keeper, Member, MemberStatus, Versioned};
use keephouse_core::lease::{Lease, NoLease};
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState, StopFlag};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, Moment, Node, NodeId, Topology};

/// A provider no step in these tests may touch.
struct Untouched;

#[async_trait]
impl Cloud for Untouched {
    async fn topology(&self, _: &ClusterName) -> Result<Topology> {
        unreachable!()
    }
    async fn mirror_blockers(&self, _: &NodeId) -> Result<Vec<Refusal>> {
        unreachable!()
    }
    async fn traffic(&self, _: &NodeId) -> Result<Traffic> {
        unreachable!()
    }
    async fn point_name(&self, _: &str, _: &NodeId) -> Result<NameUpdate> {
        unreachable!()
    }
    async fn stop(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn detach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn attach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn launch(&self, _: &LaunchRequest) -> Result<Node> {
        unreachable!()
    }
    async fn wait_ready(&self, _: &NodeId, _: Duration) -> Result<Node> {
        unreachable!()
    }
    async fn set_tags(&self, _: &NodeId, _: &BTreeMap<String, String>) -> Result<()> {
        unreachable!()
    }
    async fn detach_traffic(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn attach_traffic(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn terminate(&self, _: RemovalPermit) -> Result<()> {
        unreachable!()
    }
}

#[async_trait]
impl NodeExec for Untouched {
    async fn run(&self, _: &Node, _: &Script) -> Result<Output> {
        unreachable!()
    }
    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!()
    }
}

#[async_trait]
impl Sql for Untouched {
    async fn query(&self, _: &Node, _: &Query) -> Result<Rows> {
        unreachable!()
    }
    async fn execute(&self, _: &Node, _: &Query) -> Result<()> {
        unreachable!()
    }
}

#[async_trait]
impl Keeper for Untouched {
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
    async fn get(&self, _: &Node, _: &str) -> Result<Option<Versioned>> {
        unreachable!()
    }
    async fn create(&self, _: &Node, _: &str, _: &str) -> Result<bool> {
        unreachable!()
    }
    async fn set(&self, _: &Node, _: &str, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
    async fn remove(&self, _: &Node, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
}

/// Renews until told otherwise.
struct FlakyLease {
    renewals: AtomicU32,
    good_for: u32,
    then: fn() -> Error,
}

#[async_trait]
impl Lease for FlakyLease {
    async fn renew(&self, _: &str) -> Result<()> {
        if self.renewals.fetch_add(1, Ordering::SeqCst) < self.good_for { Ok(()) } else { Err((self.then)()) }
    }
    async fn finished(&self) -> Result<()> {
        self.renew("").await
    }
    async fn release(&self) -> Result<()> {
        Ok(())
    }

    fn renewed_at(&self) -> Option<Moment> {
        None
    }
}

#[derive(Default)]
struct Recorder(Mutex<Vec<Event>>);

impl EventSink for Recorder {
    fn emit(&self, event: Event) {
        self.0.lock().unwrap().push(event);
    }
}

/// What the "cluster" knows. It outlives a plan, as a real cluster outlives a crash.
#[derive(Default)]
struct World {
    done: Mutex<Vec<&'static str>>,
    runs: AtomicU32,
    /// How often a silent node was asked.
    asked: AtomicU32,
}

#[derive(Clone, Copy, PartialEq)]
enum Behaviour {
    Works,
    Fails,
    RepeatsAValue,
    LiesAboutSuccess,
    Hangs,
    Refuses,
    AsksToStop,
    RefusesLate,
    StoppedWhileLooking,
    /// The provider never answers when asked for the state.
    IsNeverSeen,
    /// The same, but only once the step has run.
    IsNotSeenAfterwards,
    /// A node does not answer the first questions about the state.
    IsSilentFor(u32),
}

struct FakeStep {
    limit: Duration,
    id: &'static str,
    behaviour: Behaviour,
    world: Arc<World>,
}

#[async_trait]
impl Step for FakeStep {
    fn id(&self) -> &str {
        self.id
    }
    fn title(&self) -> String {
        format!("do {}", self.id)
    }
    fn danger(&self) -> Danger {
        Danger::Reversible
    }
    fn timeout(&self) -> Duration {
        self.limit
    }
    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        if self.behaviour == Behaviour::StoppedWhileLooking {
            cx.stop.stop();
        }
        let has_run = self.world.done.lock().unwrap().contains(&self.id);
        if self.behaviour == Behaviour::IsNeverSeen || has_run && self.behaviour == Behaviour::IsNotSeenAfterwards {
            std::future::pending::<()>().await;
        }
        if let Behaviour::IsSilentFor(times) = self.behaviour
            && self.world.asked.fetch_add(1, Ordering::SeqCst) < times
        {
            return Err(Error::NotSent { node: "s1r1".into(), message: "connection refused".into() });
        }
        if has_run {
            Ok(StepState::Done)
        } else if self.behaviour == Behaviour::Refuses {
            Ok(StepState::Blocked(vec![Refusal::new("test-rule", "not safe")]))
        } else {
            Ok(StepState::Ready)
        }
    }
    async fn run(&self, cx: &OpCx) -> Result<()> {
        self.world.runs.fetch_add(1, Ordering::SeqCst);
        match self.behaviour {
            Behaviour::Fails => return Err(Error::NotFound("disk".into())),
            Behaviour::RepeatsAValue => {
                return Err(Error::Sql { node: "s1r1".into(), code: None, message: "Cannot parse 'hunter2'".into() });
            }
            Behaviour::LiesAboutSuccess => return Ok(()),
            Behaviour::Hangs => std::future::pending::<()>().await,
            Behaviour::AsksToStop => cx.stop.stop(),
            Behaviour::RefusesLate => return Err(Refusal::new("test-rule", "no longer safe").into()),
            Behaviour::Works
            | Behaviour::Refuses
            | Behaviour::StoppedWhileLooking
            | Behaviour::IsNeverSeen
            | Behaviour::IsNotSeenAfterwards
            | Behaviour::IsSilentFor(_) => {}
        }
        self.world.done.lock().unwrap().push(self.id);
        Ok(())
    }
}

fn plan(world: &Arc<World>, steps: &[(&'static str, Behaviour)]) -> Plan {
    Plan {
        operation: "test".into(),
        will_not: vec![],
        steps: steps
            .iter()
            .map(|&(id, behaviour)| {
                Box::new(FakeStep { limit: Duration::from_secs(3600), id, behaviour, world: world.clone() })
                    as Box<dyn Step>
            })
            .collect(),
    }
}

fn cx(events: Arc<Recorder>) -> OpCx {
    OpCx {
        cluster: ClusterName::new("test"),
        clickhouse_cluster: "test".into(),
        cloud: Arc::new(Untouched),
        exec: Arc::new(Untouched),
        sql: Arc::new(Untouched),
        keeper: Arc::new(Untouched),
        lease: Arc::new(NoLease),
        events,
        stop: StopFlag::default(),
    }
}

use Behaviour::{
    AsksToStop, Fails, Hangs, IsNeverSeen, IsNotSeenAfterwards, IsSilentFor, LiesAboutSuccess, Refuses, RefusesLate,
    RepeatsAValue, StoppedWhileLooking, Works,
};

#[tokio::test]
async fn a_second_run_continues_after_a_failure() {
    let world = Arc::new(World::default());
    let first = plan(&world, &[("a", Works), ("b", Fails), ("c", Works)]).execute(&cx(Arc::default())).await;
    assert!(matches!(first, Err(Error::NotFound(_))));
    assert_eq!(*world.done.lock().unwrap(), ["a"]);

    let events = Arc::new(Recorder::default());
    plan(&world, &[("a", Works), ("b", Works), ("c", Works)]).execute(&cx(events.clone())).await.unwrap();
    assert_eq!(*world.done.lock().unwrap(), ["a", "b", "c"]);
    let events = events.0.lock().unwrap();
    assert!(events.iter().any(|e| matches!(e, Event::StepSkipped { step, .. } if step == "a")));
    assert_eq!(world.runs.load(Ordering::SeqCst), 4, "a once, b twice, c once");
}

#[tokio::test]
async fn the_event_of_a_failed_step_repeats_no_value_and_a_refusal_stays_whole() {
    for (behaviour, there, not_there) in
        [(RepeatsAValue, "Cannot parse", "hunter2"), (RefusesLate, "no longer safe [test-rule]", "?")]
    {
        let events = Arc::new(Recorder::default());
        plan(&Arc::new(World::default()), &[("a", behaviour)]).execute(&cx(events.clone())).await.unwrap_err();
        let events = events.0.lock().unwrap();
        let shown = events.iter().find_map(|event| match event {
            Event::StepFailed { error, .. } => Some(error.clone()),
            _ => None,
        });
        let shown = shown.expect("the step failed");
        assert!(shown.contains(there) && !shown.contains(not_there), "{shown}");
    }
}

#[tokio::test]
async fn a_refusal_stops_everything_after_it() {
    let world = Arc::new(World::default());
    let result = plan(&world, &[("a", Works), ("b", Refuses), ("c", Works)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::Halted { next, refusals }) if next == "b" && refusals[0].rule == "test-rule"));
    assert_eq!(*world.done.lock().unwrap(), ["a"]);

    let untouched = Arc::new(World::default());
    let result = plan(&untouched, &[("b", Refuses)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::Refused(_))), "nothing had changed yet");
}

#[tokio::test]
async fn a_refusal_inside_a_step_also_says_whether_something_changed() {
    let world = Arc::new(World::default());
    let result = plan(&world, &[("a", Works), ("b", RefusesLate)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::Halted { next, .. }) if next == "b"));

    let untouched = Arc::new(World::default());
    let result = plan(&untouched, &[("b", RefusesLate)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::Refused(_))));
}

#[tokio::test]
async fn a_stop_request_while_a_step_looks_at_the_cluster_keeps_it_from_starting() {
    let world = Arc::new(World::default());
    let result = plan(&world, &[("a", StoppedWhileLooking)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::Stopped { next }) if next == "a"));
    assert_eq!(world.runs.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn success_must_be_visible_in_the_cluster() {
    let world = Arc::new(World::default());
    let result = plan(&world, &[("a", LiesAboutSuccess), ("b", Works)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::NotConverged { step, .. }) if step == "a"));
    assert!(world.done.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_hung_step_times_out() {
    let world = Arc::new(World::default());
    let result = plan(&world, &[("a", Hangs)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::Timeout { .. })));
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_never_answers_does_not_hold_the_command_for_ever() {
    let start = tokio::time::Instant::now();
    for (behaviour, runs) in [(IsNeverSeen, 0), (IsNotSeenAfterwards, 1)] {
        let world = Arc::new(World::default());
        let error = plan(&world, &[("a", behaviour)]).execute(&cx(Arc::default())).await.unwrap_err();
        assert!(matches!(&error, Error::Timeout { what, .. } if what.contains("`do a`")), "{error}");
        assert_eq!(world.runs.load(Ordering::SeqCst), runs);
    }
    assert_eq!(start.elapsed(), Duration::from_secs(3600));
}

/// Copying can take days, and one question without an answer must not end that.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_silent_for_a_moment_does_not_end_a_run_that_is_at_work() {
    let asked_of = async |steps: &[(&'static str, Behaviour)], cx: OpCx| {
        let world = Arc::new(World::default());
        let start = tokio::time::Instant::now();
        let ended = plan(&world, steps).execute(&cx).await;
        (ended, world.asked.load(Ordering::SeqCst), start.elapsed().as_secs())
    };
    let events = Arc::new(Recorder::default());
    let (ended, asked, _) = asked_of(&[("a", Works), ("b", IsSilentFor(3))], cx(events.clone())).await;
    ended.unwrap();
    assert_eq!(asked, 5, "three times in vain, and before and after the step");
    let told = |e: &&Event| matches!(e, Event::StepProgress { message, .. } if message.contains("connection refused"));
    assert_eq!(events.0.lock().unwrap().iter().filter(told).count(), 3);

    let (ended, _, secs) = asked_of(&[("a", Works), ("b", IsSilentFor(1000))], cx(Arc::default())).await;
    assert!(matches!(ended, Err(Error::NotSent { .. })), "{ended:?}");
    assert_eq!(secs, 120);
    // Nothing was done yet, so the operator can start again right away.
    let (ended, asked, _) = asked_of(&[("b", IsSilentFor(1))], cx(Arc::default())).await;
    assert!(ended.is_err() && asked == 1, "{ended:?}");
    // Somebody who wants the command to end does not wait for a silent node.
    let (ended, asked, _) = asked_of(&[("a", AsksToStop), ("b", IsSilentFor(1000))], cx(Arc::default())).await;
    assert!(matches!(ended, Err(Error::Stopped { .. })) && asked == 0, "{ended:?}");
}

/// Another run could take the lock over while this one only looks, and both would go on.
#[tokio::test(start_paused = true)]
async fn the_lock_is_kept_while_a_step_looks() {
    let world = Arc::new(World::default());
    let lease =
        Arc::new(FlakyLease { renewals: AtomicU32::new(0), good_for: 10, then: || Error::Locked("lost".into()) });
    let mut cx = cx(Arc::default());
    cx.lease = lease.clone();
    let error = plan(&world, &[("a", Works), ("b", IsNeverSeen)]).execute(&cx).await.unwrap_err();
    assert!(matches!(error, Error::Locked(_)), "{error}");
    let error = plan(&world, &[("a", IsNotSeenAfterwards)]).execute(&cx).await.unwrap_err();
    assert!(matches!(error, Error::Timeout { .. }), "nothing has run yet: {error}");
    assert_eq!(lease.renewals.load(Ordering::SeqCst), 11, "no renewal before the first step runs");
}

#[tokio::test]
async fn a_stop_request_finishes_the_step_in_flight() {
    let world = Arc::new(World::default());
    let result = plan(&world, &[("a", AsksToStop), ("b", Works)]).execute(&cx(Arc::default())).await;
    assert!(matches!(result, Err(Error::Stopped { next }) if next == "b"));
    assert_eq!(*world.done.lock().unwrap(), ["a"]);
}

async fn hang_with(lease: FlakyLease) -> (Error, Duration) {
    let world = Arc::new(World::default());
    let mut cx = cx(Arc::default());
    cx.lease = Arc::new(lease);
    let start = tokio::time::Instant::now();
    let error = plan(&world, &[("a", Hangs), ("b", Works)]).execute(&cx).await.unwrap_err();
    assert!(world.done.lock().unwrap().is_empty());
    (error, start.elapsed())
}

#[tokio::test(start_paused = true)]
async fn losing_the_lock_stops_a_running_step_at_once() {
    let lease = FlakyLease { renewals: AtomicU32::new(0), good_for: 3, then: || Error::Locked("someone else".into()) };
    let (error, took) = hang_with(lease).await;
    assert!(matches!(error, Error::Locked(_)));
    assert!(took <= Duration::from_secs(60), "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_run_stops_before_another_one_may_take_the_lock_that_it_cannot_renew() {
    let lease = FlakyLease { renewals: AtomicU32::new(0), good_for: 1, then: || Error::NotFound("Keeper".into()) };
    let (error, took) = hang_with(lease).await;
    // Nobody else has it, so this is not what the operator reads.
    let Error::Halted { next, refusals } = error else { panic!("{error}") };
    assert_eq!((next.as_str(), refusals[0].rule.as_str()), ("a", "lock-not-renewed"));
    assert!((Duration::from_secs(45)..Duration::from_secs(60)).contains(&took), "{took:?}");
}

#[tokio::test]
async fn nothing_runs_without_the_lock() {
    let world = Arc::new(World::default());
    let mut cx = cx(Arc::default());
    cx.lease =
        Arc::new(FlakyLease { renewals: AtomicU32::new(0), good_for: 0, then: || Error::Locked("taken".into()) });
    assert!(plan(&world, &[("a", Works)]).execute(&cx).await.is_err());
    assert_eq!(world.runs.load(Ordering::SeqCst), 0);
}

/// Was renewed at a time, and then never again.
struct LastRenewed {
    at: Moment,
    /// How long it takes to fail.
    takes: Duration,
    then: fn() -> Error,
}

#[async_trait]
impl Lease for LastRenewed {
    async fn renew(&self, _: &str) -> Result<()> {
        tokio::time::sleep(self.takes).await;
        Err((self.then)())
    }
    async fn finished(&self) -> Result<()> {
        Ok(())
    }
    async fn release(&self) -> Result<()> {
        Ok(())
    }

    fn renewed_at(&self) -> Option<Moment> {
        Some(self.at)
    }
}

/// The step may be the one that brings Keeper back.
#[tokio::test(start_paused = true)]
async fn a_step_begins_without_a_renewal_only_while_nobody_else_can_have_the_lock() {
    let away = || Error::NotFound("Keeper".into());
    let taken = || Error::Locked("taken".into());
    let (at_once, never) = (Duration::ZERO, Duration::MAX);
    let runs = async |age: u64, takes: Duration, danger: Danger, then: fn() -> Error| {
        let world = Arc::new(World::default());
        let at = Moment::now();
        tokio::time::sleep(Duration::from_secs(age)).await;
        let cx = OpCx { lease: Arc::new(LastRenewed { at, takes, then }), ..cx(Arc::default()) };
        let mut plan = plan(&world, &[("a", Works)]);
        plan.steps = vec![Box::new(Dangerous(plan.steps.remove(0), danger))];
        plan.execute(&cx).await.is_ok() && world.runs.load(Ordering::SeqCst) == 1
    };
    assert!(runs(20, at_once, Danger::Reversible, away).await);
    assert!(runs(20, at_once, Danger::Disruptive, away).await);
    assert!(runs(20, never, Danger::Disruptive, away).await, "a Keeper node that hangs");
    assert!(!runs(20, at_once, Danger::Destructive, away).await, "that needs the proof");
    assert!(!runs(55, at_once, Danger::Reversible, away).await, "somebody else may have the lock soon");
    assert!(!runs(45, never, Danger::Reversible, away).await, "the same after a renewal that took too long");
    assert!(!runs(20, at_once, Danger::Reversible, taken).await);
}

/// A step with another danger.
struct Dangerous(Box<dyn Step>, Danger);

#[async_trait]
impl Step for Dangerous {
    fn id(&self) -> &str {
        self.0.id()
    }
    fn title(&self) -> String {
        self.0.title()
    }
    fn danger(&self) -> Danger {
        self.1
    }
    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        self.0.state(cx).await
    }
    async fn run(&self, cx: &OpCx) -> Result<()> {
        self.0.run(cx).await
    }
}

/// Counts how often it heard that the end was reached.
#[derive(Default)]
struct EndCounter(AtomicU32);

#[async_trait]
impl Lease for EndCounter {
    async fn renew(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn finished(&self) -> Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(Error::NotFound("Keeper".into()))
    }
    async fn release(&self) -> Result<()> {
        Ok(())
    }

    fn renewed_at(&self) -> Option<Moment> {
        None
    }
}

#[tokio::test]
async fn only_a_plan_that_reached_its_end_says_so() {
    let (world, lease) = (Arc::new(World::default()), Arc::new(EndCounter::default()));
    let events = Arc::new(Recorder::default());
    let mut cx = cx(events.clone());
    cx.lease = lease.clone();
    plan(&world, &[("a", Works), ("b", Fails)]).execute(&cx).await.unwrap_err();
    assert_eq!(lease.0.load(Ordering::SeqCst), 0);
    // The mark is lost, but the work is done.
    plan(&world, &[("a", Works), ("b", Works)]).execute(&cx).await.unwrap();
    assert_eq!(lease.0.load(Ordering::SeqCst), 1);
    let events = events.0.lock().unwrap();
    assert!(events.iter().any(|e| matches!(e, Event::Warning { .. })), "{events:?}");
}
