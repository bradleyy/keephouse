//! Tags, stopping, moving disks and terminating.

use std::time::Duration;

use keephouse_core::cloud::Cloud as _;
use keephouse_core::{ClusterName, Error, Node, Result};
use keephouse_testkit::{permit, stale_permit};
use tokio::time::Instant;

use super::{error, rules};
use crate::fake::Fake;

const LONG: Duration = Duration::from_secs(120);

async fn stop(fake: &Fake, name: &str) -> Result<()> {
    let node = fake.id(name);
    fake.aws().stop(&node, LONG).await
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_was_launched_a_moment_ago_can_be_tagged() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await.id;
    fake.lock().get("ch-1a").known_at = tokio::time::Instant::now() + Duration::from_secs(5);
    fake.aws().set_tags(&node, &[("a".to_owned(), "b".to_owned())].into()).await.unwrap();
    assert_eq!(fake.lock().get("ch-1a").tags["a"], "b");
}

#[tokio::test(start_paused = true)]
async fn a_tag_that_somebody_else_is_changing_is_tried_again() {
    let fake = Fake::with_cluster();
    let node = fake.id("ch-1a");
    fake.fail("CreateTags", 3, "ConcurrentTagAccess");
    fake.aws().set_tags(&node, &[("a".to_owned(), "b".to_owned())].into()).await.unwrap();
    assert_eq!(fake.lock().get("ch-1a").tags["a"], "b");
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_would_lose_data_is_not_stopped() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").kind = "i7gd.2xlarge".into();
    assert_eq!(rules(stop(&fake, "ch-1a").await), ["local-disk"]);
    fake.lock().disk_of("ch-1b", "/dev/sdf").1.tags.clear();
    assert_eq!(rules(stop(&fake, "ch-1b").await), ["unknown-disks"]);
    fake.lock().get("ch-1b").tags.insert("aws:autoscaling:groupName".into(), "ch".into());
    assert_eq!(rules(stop(&fake, "ch-1b").await), ["auto-scaling-group", "unknown-disks"]);
    assert_eq!(fake.changes(), [""; 0]);
}

#[tokio::test(start_paused = true)]
async fn stopping_waits_until_the_machine_is_stopped() {
    let fake = Fake::with_cluster();
    stop(&fake, "ch-1a").await.unwrap();
    assert_eq!(fake.lock().get("ch-1a").state, "stopped");
    stop(&fake, "ch-1a").await.unwrap();
    assert_eq!(fake.changes(), ["StopInstances"], "a stopped machine is not stopped again");

    fake.lock().get("ch-1b").keep_running = true;
    assert_eq!(rules(stop(&fake, "ch-1b").await), ["stop-protection"]);
}

/// The SDK asks six times by itself, so this has to be more.
#[tokio::test(start_paused = true)]
async fn a_stop_without_an_answer_is_seen_on_the_machine() {
    let fake = Fake::with_cluster();
    fake.lose_answers("StopInstances", 20);
    stop(&fake, "ch-1a").await.unwrap();
    assert_eq!(fake.lock().get("ch-1a").state, "stopped");
    fake.lock().forget_faults();
    fake.fail("StopInstances", 1, "UnauthorizedOperation");
    let error = error(stop(&fake, "ch-1b").await);
    assert!(error.contains("StopInstances") && error.contains("UnauthorizedOperation"), "{error}");
}

/// AWS lists it for about an hour, without its disks.
#[tokio::test(start_paused = true)]
async fn a_terminated_machine_is_not_there_to_be_stopped_or_copied() {
    let fake = Fake::with_cluster();
    let copy = super::contract::request(&fake);
    fake.lock().get("ch-1a").state = "terminated";
    let stopped = fake.aws().stop(&copy.like, LONG).await;
    assert!(matches!(stopped, Err(Error::NotFound(_))), "{stopped:?}");
    let copied = fake.aws().launch(&copy).await;
    assert!(matches!(&copied, Err(Error::NotFound(what)) if what.contains("should be copied")), "{copied:?}");
    assert_eq!(fake.changes(), [""; 0]);
}

/// Nobody can say what such a machine would lose.
#[tokio::test(start_paused = true)]
async fn a_machine_whose_disks_aws_does_not_describe_is_not_stopped() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").kind = "secret.large".into();
    let ghost = ("/dev/sdg".into(), "vol-ghost".into(), false);
    fake.lock().get("ch-1b").disks.push(ghost);
    for (name, why) in [("ch-1a", "disks of its own"), ("ch-1b", "vol-ghost")] {
        let result = stop(&fake, name).await;
        assert!(result.as_ref().is_err_and(|e| e.to_string().contains(why)), "{result:?}");
        assert_eq!(rules(result), ["unknown-disks"]);
    }
    assert_eq!(fake.changes(), [""; 0]);
}

#[tokio::test(start_paused = true)]
async fn a_disk_is_detached_only_from_a_stopped_machine_and_never_the_root_disk() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await.id;
    let (root, data) = (fake.disk("ch-1a", "/dev/xvda"), fake.disk("ch-1a", "/dev/sdf"));
    assert_eq!(rules(fake.aws().detach_disk(&node, &data, LONG).await), ["machine-not-stopped"]);
    // A machine that is about to stop may still write.
    fake.lock().get("ch-1a").state = "stopping";
    assert_eq!(rules(fake.aws().detach_disk(&node, &data, LONG).await), ["machine-not-stopped"]);
    fake.lock().get("ch-1a").state = "stopped";
    assert_eq!(rules(fake.aws().detach_disk(&node, &root, LONG).await), ["root-disk"]);
    assert_eq!(rules(fake.aws().detach_disk(&node, "instance-store", LONG).await), ["local-disk"]);
    assert_eq!(fake.changes(), [""; 0]);

    fake.aws().detach_disk(&node, &data, LONG).await.unwrap();
    fake.aws().detach_disk(&node, &data, LONG).await.unwrap();
    assert_eq!(fake.changes(), ["DetachVolume"]);
}

#[tokio::test(start_paused = true)]
async fn a_disk_that_does_not_come_off_is_a_timeout_that_says_so() {
    let fake = Fake::with_cluster();
    stop(&fake, "ch-1a").await.unwrap();
    let node = fake.node("ch-1a").await.id;
    let data = {
        let mut state = fake.lock();
        let (data, disk) = state.disk_of("ch-1a", "/dev/sdf");
        disk.stuck = true;
        data
    };
    let result = fake.aws().detach_disk(&node, &data, LONG).await;
    assert!(matches!(&result, Err(Error::Timeout { what, .. }) if what.contains("detaching")), "{result:?}");
}

/// `ch-1a` is stopped and gave its disk away. Returns both nodes and the disk.
async fn free_disk(fake: &Fake) -> (Node, Node, String) {
    stop(fake, "ch-1a").await.unwrap();
    let (from, to) = (fake.node("ch-1a").await, fake.node("ch-1b").await);
    let disk = fake.disk("ch-1a", "/dev/sdf");
    fake.aws().detach_disk(&from.id, &disk, LONG).await.unwrap();
    fake.lock().calls.clear();
    (from, to, disk)
}

/// EC2 attaches a disk so that it is deleted together with the machine.
#[tokio::test(start_paused = true)]
async fn an_attached_disk_outlives_its_machine() {
    let fake = Fake::with_cluster();
    let (from, to, disk) = free_disk(&fake).await;
    fake.aws().attach_disk(&to.id, &disk, LONG).await.unwrap();
    assert_eq!(fake.changes(), ["AttachVolume", "ModifyInstanceAttribute"]);
    assert_eq!(fake.calls("AttachVolume")[0].fields["Device"], "/dev/sdg", "/dev/sdf is taken");
    assert!(!fake.lock().get("ch-1b").disks.last().expect("a disk").2);
    fake.aws().attach_disk(&to.id, &disk, LONG).await.unwrap();
    // An operation that is run again begins with the old machine.
    fake.aws().detach_disk(&from.id, &disk, LONG).await.unwrap();
    assert_eq!(fake.changes().len(), 2, "all done already");
}

/// The old run died between the two requests.
#[tokio::test(start_paused = true)]
async fn an_attach_that_crashed_in_the_middle_is_finished() {
    let fake = Fake::with_cluster();
    let (_, to, disk) = free_disk(&fake).await;
    fake.lock().hold(to.id.as_str(), "/dev/sdg", &disk, true);
    fake.aws().attach_disk(&to.id, &disk, LONG).await.unwrap();
    assert_eq!(fake.changes(), ["ModifyInstanceAttribute"]);
    assert!(!fake.lock().get("ch-1b").disks.last().expect("a disk").2);
}

#[tokio::test(start_paused = true)]
async fn a_disk_that_cannot_be_attached_is_refused() {
    let fake = Fake::with_cluster();
    let to = fake.node("ch-1b").await.id;
    let taken = fake.disk("ch-1a", "/dev/sdf");
    assert_eq!(rules(fake.aws().attach_disk(&to, &taken, LONG).await), ["disk-in-use"]);
    let (_, _, disk) = free_disk(&fake).await;
    fake.lock().disks.get_mut(&disk).unwrap().zone = "eu-west-1b";
    assert_eq!(rules(fake.aws().attach_disk(&to, &disk, LONG).await), ["other-zone"]);
    fake.lock().disks.get_mut(&disk).unwrap().zone = "eu-west-1a";
    fake.fail("AttachVolume", 1, "UnauthorizedOperation");
    let error = error(fake.aws().attach_disk(&to, &disk, LONG).await);
    assert!(error.contains("AttachVolume") && error.contains("UnauthorizedOperation"), "{error}");
}

/// The first request works and its answer gets lost, so the second one fails: the disk is moving.
#[tokio::test(start_paused = true)]
async fn moves_whose_answers_get_lost_are_seen_on_the_disk() {
    let fake = Fake::with_cluster();
    let (from, to, disk) = free_disk(&fake).await;
    // Much longer than an error is doubted. And at first AWS still shows the disk where it was.
    fake.lock().disk_moves_for = Some(90);
    fake.lock().disk_moves_unseen_for = 6;
    fake.lose_answers("AttachVolume", 1);
    fake.fail("AttachVolume", 10, "VolumeInUse");
    fake.aws().attach_disk(&to.id, &disk, LONG).await.unwrap();
    stop(&fake, "ch-1b").await.unwrap();
    fake.lose_answers("DetachVolume", 1);
    fake.fail("DetachVolume", 10, "IncorrectState");
    fake.aws().detach_disk(&to.id, &disk, LONG).await.unwrap();
    assert!(fake.lock().disks[&disk].holder.is_none());
    fake.aws().detach_disk(&from.id, &disk, LONG).await.unwrap();
}

/// The same error when nothing moves is real, and nobody waits two minutes for it.
#[tokio::test(start_paused = true)]
async fn a_move_that_failed_is_soon_an_error() {
    let fake = Fake::with_cluster();
    let (_, to, disk) = free_disk(&fake).await;
    fake.fail("AttachVolume", 10, "VolumeInUse");
    stop(&fake, "ch-1b").await.unwrap();
    let own = fake.disk("ch-1b", "/dev/sdf");
    fake.fail("DetachVolume", 10, "IncorrectState");
    for limit in [LONG, Duration::from_secs(3)] {
        let started = Instant::now();
        let attach = error(fake.aws().attach_disk(&to.id, &disk, limit).await);
        assert!(attach.contains("AttachVolume") && attach.contains("VolumeInUse"), "{attach}");
        let detach = error(fake.aws().detach_disk(&to.id, &own, limit).await);
        assert!(detach.contains("DetachVolume") && detach.contains("IncorrectState"), "{detach}");
        assert!(started.elapsed() < Duration::from_secs(40), "{:?}", started.elapsed());
    }
}

/// The caller goes on to use the disk.
#[tokio::test(start_paused = true)]
async fn a_disk_that_is_still_attaching_is_not_attached() {
    let fake = Fake::with_cluster();
    let (_, to, disk) = free_disk(&fake).await;
    fake.lock().disk_moves_for = Some(60);
    let result = fake.aws().attach_disk(&to.id, &disk, Duration::from_secs(30)).await;
    assert!(matches!(&result, Err(Error::Timeout { what, .. }) if what.contains("attaching")), "{result:?}");
    fake.aws().attach_disk(&to.id, &disk, LONG).await.unwrap();
    assert_eq!(fake.lock().disks[&disk].holder.as_ref().map(|h| h.2), Some("attached"));
}

#[tokio::test(start_paused = true)]
async fn a_disk_that_several_machines_can_have_is_not_moved() {
    let fake = Fake::with_cluster();
    stop(&fake, "ch-1a").await.unwrap();
    let (from, to, disk) = (fake.id("ch-1a"), fake.id("ch-1b"), fake.disk("ch-1a", "/dev/sdf"));
    fake.lock().disks.get_mut(&disk).unwrap().shared = true;
    assert_eq!(rules(fake.aws().detach_disk(&from, &disk, LONG).await), ["shared-disk"]);
    assert_eq!(rules(fake.aws().attach_disk(&to, &disk, LONG).await), ["shared-disk"]);
    assert_eq!(fake.changes(), ["StopInstances"]);
}

/// AWS frees its disks by itself, and nobody can stop it any more.
#[tokio::test(start_paused = true)]
async fn the_disk_of_a_machine_that_is_being_terminated_comes_off_by_itself() {
    let fake = Fake::with_cluster();
    let (node, disk) = (fake.node("ch-1a").await, fake.disk("ch-1a", "/dev/sdf"));
    fake.aws().terminate(permit(&node)).await.unwrap();
    assert!(fake.lock().disks[&disk].holder.is_some());
    fake.aws().detach_disk(&node.id, &disk, LONG).await.unwrap();
    assert!(fake.lock().disks[&disk].holder.is_none());
    assert_eq!(fake.changes(), ["TerminateInstances"]);
    let onto = fake.aws().attach_disk(&node.id, &disk, LONG).await;
    assert!(matches!(onto, Err(Error::NotFound(_))), "{onto:?}");
    assert_eq!(fake.changes(), ["TerminateInstances"]);
}

#[tokio::test(start_paused = true)]
async fn terminating_turns_protection_off_only_after_everything_was_checked() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    let protect = |on: bool| {
        let mut state = fake.lock();
        let machine = state.get("ch-1a");
        (machine.keep_existing, machine.keep_running) = (on, on);
    };
    protect(true);
    fake.lock().calls.clear();
    // Refused: a permit that is too old, another cluster, an Auto Scaling group.
    assert_eq!(rules(fake.aws().terminate(stale_permit(&node)).await), ["stale-observation"]);
    let elsewhere = Node { cluster: ClusterName::new("staging"), ..node.clone() };
    assert_eq!(rules(fake.aws().terminate(permit(&elsewhere)).await), ["wrong-cluster"]);
    fake.lock().get("ch-1a").tags.insert("aws:autoscaling:groupName".into(), "ch".into());
    assert_eq!(rules(fake.aws().terminate(permit(&node)).await), ["auto-scaling-group"]);
    fake.lock().get("ch-1a").tags.remove("aws:autoscaling:groupName");
    // The tag on the machine counts, not the one that the node had when it was read.
    fake.lock().get("ch-1a").tags.insert("keephouse:cluster".into(), "staging".into());
    assert_eq!(rules(fake.aws().terminate(permit(&node)).await), ["wrong-cluster"]);
    fake.lock().get("ch-1a").tags.insert("keephouse:cluster".into(), "prod".into());
    assert_eq!(fake.changes(), [""; 0]);

    fake.aws().terminate(permit(&node)).await.unwrap();
    let one = ["TerminateInstances", "ModifyInstanceAttribute"];
    assert_eq!(fake.changes(), [one[0], one[1], one[0], one[1], one[0]]);
    let state = fake.lock();
    assert_eq!(state.machines[node.id.as_str()].state, "shutting-down");
    assert!(state.machines.values().filter(|m| m.state == "running").count() == 1, "only that machine");
}

/// EC2 shows a change of protection to its own calls only after a moment.
#[tokio::test(start_paused = true)]
async fn terminating_waits_until_protection_is_really_off() {
    for (seconds, works) in [(5, true), (600, false)] {
        let fake = Fake::with_cluster();
        let node = fake.node("ch-1a").await;
        fake.lock().get("ch-1a").keep_existing = true;
        fake.lock().protects_for = seconds;
        let result = fake.aws().terminate(permit(&node)).await;
        assert_eq!(result.is_ok(), works, "{seconds}: {result:?}");
        assert_eq!(fake.calls("ModifyInstanceAttribute").len(), 2, "each protection is turned off once");
        if let Err(error) = result {
            assert!(error.to_string().contains("OperationNotPermitted"), "{error}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn terminating_says_when_it_did_not_work() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    fake.fail("TerminateInstances", 1, "UnauthorizedOperation");
    let error = error(fake.aws().terminate(permit(&node)).await);
    assert!(error.contains("TerminateInstances") && error.contains(node.id.as_str()), "{error}");

    fake.aws().terminate(permit(&node)).await.unwrap();
    tokio::time::sleep(LONG).await;
    let gone = fake.aws().terminate(permit(&node)).await;
    assert!(matches!(gone, Err(Error::NotFound(_))), "{gone:?}");
}

/// Whoever reads the error has to know that the machine is easier to lose now.
#[tokio::test(start_paused = true)]
async fn an_error_after_protection_was_turned_off_says_so() {
    let protected = async || {
        let fake = Fake::with_cluster();
        let node = fake.node("ch-1a").await;
        let mut state = fake.lock();
        (state.get("ch-1a").keep_existing, state.get("ch-1a").keep_running) = (true, true);
        drop(state);
        (fake, node)
    };
    let off = "kh turned off its termination protection";
    // AWS refuses to turn the second protection off.
    let (fake, node) = protected().await;
    let second = |_: &crate::fake::State, call: &crate::fake::Call| call.fields.contains_key("DisableApiStop.Value");
    fake.fail_when("ModifyInstanceAttribute", 1, "UnauthorizedOperation", second);
    let text = error(fake.aws().terminate(permit(&node)).await);
    assert!(text.contains("to turn off stop protection") && text.contains(&format!("{off}. Turn it on")), "{text}");
    // The same without a clear answer.
    let (fake, node) = protected().await;
    fake.fail_when("ModifyInstanceAttribute", 20, "InternalError", second);
    let text = error(fake.aws().terminate(permit(&node)).await);
    assert!(text.contains(&format!("{off} and perhaps stop protection")), "{text}");
    // Both are off, and then the termination fails.
    let (fake, node) = protected().await;
    let both_off = |state: &crate::fake::State, _: &crate::fake::Call| {
        state.calls.iter().filter(|c| c.action == "ModifyInstanceAttribute").count() == 2
    };
    fake.fail_when("TerminateInstances", 1, "UnauthorizedOperation", both_off);
    let text = error(fake.aws().terminate(permit(&node)).await);
    assert!(text.contains("TerminateInstances") && text.contains(&format!("{off} and stop protection")), "{text}");
    // The machine stays although AWS agreed.
    let (fake, node) = protected().await;
    fake.lock().terminates_unseen_for = 1000;
    let text = error(fake.aws().terminate(permit(&node)).await);
    assert!(text.contains("to go away") && text.contains(&format!("{off} and stop protection")), "{text}");
}

#[tokio::test(start_paused = true)]
async fn terminating_waits_until_the_machine_goes() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    fake.lock().terminates_unseen_for = 20;
    fake.lose_answers("TerminateInstances", 1);
    fake.aws().terminate(permit(&node)).await.unwrap();
    assert_eq!(fake.lock().machines[node.id.as_str()].state, "shutting-down");
}

/// What AWS said about the termination is worth more than that the machine cannot be seen.
#[tokio::test(start_paused = true)]
async fn the_reason_against_a_termination_is_not_lost() {
    let refused = |state: &crate::fake::State, _: &crate::fake::Call| {
        state.calls.iter().any(|c| c.action == "TerminateInstances")
    };
    for look in ["RequestLimitExceeded", "UnauthorizedOperation"] {
        let fake = Fake::with_cluster();
        let node = fake.node("ch-1a").await;
        fake.fail("TerminateInstances", 1, "OptInRequired");
        fake.fail_when("DescribeInstances", 1000, look, refused);
        let text = error(fake.aws().terminate(permit(&node)).await);
        assert!(text.contains("TerminateInstances") && text.contains("OptInRequired"), "{look}: {text}");
    }
}
