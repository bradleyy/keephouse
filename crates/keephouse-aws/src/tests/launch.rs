//! Launching a copy.

use std::collections::BTreeMap;
use std::time::Duration;

use aws_sdk_ec2::types as ec2;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use keephouse_core::cloud::{Cloud as _, LaunchRequest};
use keephouse_core::{Error, Node, NodeState, Result};

use super::{error, rules};
use crate::fake::{Fake, Fields};
use crate::launch::blockers;
use crate::machine::Machine;

fn request(fake: &Fake) -> LaunchRequest {
    let tags = [
        ("keephouse:replica", "c"),
        ("keephouse:keeper-id", "3"),
        ("keephouse:host", "ch-1c.prod.internal"),
        ("keephouse-op:phase", "joining"),
        ("keephouse-op:id", "op-1"),
    ];
    LaunchRequest {
        like: fake.id("ch-1a"),
        name: "ch-1c".into(),
        tags: tags.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        user_data: "#!/bin/bash\n".into(),
        new_data_disk: true,
        image: None,
        idempotency_token: "op-1".into(),
    }
}

async fn launch(fake: &Fake, change: impl FnOnce(&mut LaunchRequest)) -> Result<Node> {
    let mut request = request(fake);
    change(&mut request);
    fake.aws().launch(&request).await
}

/// How many machines there are, dead ones included.
fn count(fake: &Fake) -> usize {
    fake.lock().machines.len()
}

/// Fields under a name of its own, so that the order of a list does not matter.
fn part(fields: &Fields, prefix: &str) -> BTreeMap<String, String> {
    let inside = fields.iter().filter_map(|(k, v)| Some((k.strip_prefix(prefix)?.to_owned(), v.clone())));
    inside.collect()
}

fn text(list: &[(&str, &str)]) -> BTreeMap<String, String> {
    list.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
}

/// The whole request, field by field, so that nothing gets lost or added unnoticed.
#[tokio::test(start_paused = true)]
async fn the_request_describes_a_true_copy() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").keep_existing = true;
    {
        let mut state = fake.lock();
        let (_, data) = state.disk_of("ch-1a", "/dev/sdf");
        data.key = Some("arn:aws:kms:eu-west-1:123456789012:key/k1");
    }
    for of_the_old_machine in ["keephouse-op:replaces", "keephouse-op:launched-by"] {
        fake.lock().get("ch-1a").tags.insert(of_the_old_machine.into(), "x".into());
    }
    launch(&fake, |_| {}).await.unwrap();

    let calls = fake.calls("RunInstances");
    assert_eq!(calls.len(), 1);
    let mut fields = calls[0].fields.clone();
    let tags = |n: i32, kind: &str| -> BTreeMap<String, String> {
        assert_eq!(fields[&format!("TagSpecification.{n}.ResourceType")], kind);
        let of = |i: i32, what: &str| fields.get(&format!("TagSpecification.{n}.Tag.{i}.{what}")).cloned();
        (1..).map_while(|i| Some((of(i, "Key")?, of(i, "Value")?))).collect()
    };
    let mut on_machine = tags(1, "instance");
    let mark = on_machine.remove("keephouse-op:launch").expect("the mark of the launch");
    assert!(mark.ends_with(" /dev/xvda=other /dev/sdf=data"), "{mark}");
    assert_eq!(
        on_machine,
        text(&[
            ("Name", "ch-1c"),
            ("keephouse:cluster", "prod"),
            ("keephouse:roles", "server+keeper"),
            ("keephouse:shard", "1"),
            ("keephouse:replica", "c"),
            ("keephouse:keeper-id", "3"),
            ("keephouse:host", "ch-1c.prod.internal"),
            ("keephouse-op:phase", "joining"),
            ("keephouse-op:id", "op-1"),
            ("team", "data & <web>"),
        ])
    );
    let on_others = text(&[("Name", "ch-1c"), ("keephouse:cluster", "prod"), ("team", "data & <web>")]);
    let mut on_disks = tags(2, "volume");
    assert_eq!(
        on_disks.remove("keephouse-op:launch").as_deref(),
        mark.split(' ').next(),
        "the disks name their launch"
    );
    assert_eq!(on_disks, on_others);
    assert_eq!(tags(3, "network-interface"), on_others);

    fields.retain(|key, _| !key.starts_with("TagSpecification."));
    let expected = text(&[
        ("Action", "RunInstances"),
        ("Version", "2016-11-15"),
        ("ClientToken", "op-1"),
        ("MinCount", "1"),
        ("MaxCount", "1"),
        ("ImageId", "ami-1"),
        ("InstanceType", "m7g.2xlarge"),
        ("KeyName", "ops"),
        ("EbsOptimized", "true"),
        ("Monitoring.Enabled", "true"),
        ("UserData", &BASE64_STANDARD.encode("#!/bin/bash\n")),
        ("DisableApiTermination", "true"),
        ("DisableApiStop", "false"),
        ("IamInstanceProfile.Arn", "arn:aws:iam::123456789012:instance-profile/ch"),
        ("NetworkInterface.1.DeviceIndex", "0"),
        ("NetworkInterface.1.SubnetId", "subnet-a"),
        ("NetworkInterface.1.SecurityGroupId.1", "sg-1"),
        ("NetworkInterface.1.SecurityGroupId.2", "sg-2"),
        ("NetworkInterface.1.AssociatePublicIpAddress", "true"),
        ("NetworkInterface.1.DeleteOnTermination", "true"),
        ("MetadataOptions.HttpTokens", "required"),
        ("MetadataOptions.HttpEndpoint", "enabled"),
        ("MetadataOptions.HttpPutResponseHopLimit", "2"),
        ("MaintenanceOptions.AutoRecovery", "disabled"),
        ("PrivateDnsNameOptions.HostnameType", "ip-name"),
        ("PrivateDnsNameOptions.EnableResourceNameDnsARecord", "true"),
        ("BlockDeviceMapping.1.DeviceName", "/dev/sdf"),
        ("BlockDeviceMapping.1.Ebs.VolumeSize", "500"),
        ("BlockDeviceMapping.1.Ebs.VolumeType", "gp3"),
        ("BlockDeviceMapping.1.Ebs.Iops", "6000"),
        ("BlockDeviceMapping.1.Ebs.Throughput", "250"),
        ("BlockDeviceMapping.1.Ebs.Encrypted", "true"),
        ("BlockDeviceMapping.1.Ebs.KmsKeyId", "arn:aws:kms:eu-west-1:123456789012:key/k1"),
        ("BlockDeviceMapping.1.Ebs.DeleteOnTermination", "false"),
        ("BlockDeviceMapping.2.DeviceName", "/dev/xvda"),
        ("BlockDeviceMapping.2.Ebs.VolumeSize", "500"),
        ("BlockDeviceMapping.2.Ebs.VolumeType", "gp3"),
        ("BlockDeviceMapping.2.Ebs.Iops", "6000"),
        ("BlockDeviceMapping.2.Ebs.Throughput", "250"),
        ("BlockDeviceMapping.2.Ebs.DeleteOnTermination", "true"),
    ]);
    assert_eq!(fields, expected);
}

/// Everything about a machine that is not ordinary and that the request can repeat.
#[tokio::test(start_paused = true)]
async fn special_settings_are_copied() {
    let fake = Fake::with_cluster();
    {
        let mut state = fake.lock();
        let machine = state.get("ch-1a");
        machine.keep_running = true;
        machine.kind = "t4g.2xlarge".into();
        machine.also = "<cpuOptions><coreCount>4</coreCount><threadsPerCore>1</threadsPerCore></cpuOptions>\
             <metadataOptions><httpTokens>optional</httpTokens><httpPutResponseHopLimit>3</httpPutResponseHopLimit>\
             <instanceMetadataTags>enabled</instanceMetadataTags><httpProtocolIpv6>enabled</httpProtocolIpv6>\
             </metadataOptions>\
             <networkPerformanceOptions><bandwidthWeighting>ebs-1</bandwidthWeighting></networkPerformanceOptions>\
             <networkInterfaceSet><item><subnetId>subnet-a</subnetId><attachment><deviceIndex>0</deviceIndex></attachment>\
             <ipv6AddressesSet><item><ipv6Address>::1</ipv6Address></item><item><ipv6Address>::2</ipv6Address></item>\
             </ipv6AddressesSet></item></networkInterfaceSet>"
            .into();
    }
    launch(&fake, |_| {}).await.unwrap();
    let fields = &fake.calls("RunInstances")[0].fields;
    for (key, value) in [
        ("DisableApiStop", "true"),
        ("CreditSpecification.CpuCredits", "unlimited"),
        ("CpuOptions.CoreCount", "4"),
        ("CpuOptions.ThreadsPerCore", "1"),
        ("MetadataOptions.HttpTokens", "required"),
        ("MetadataOptions.HttpPutResponseHopLimit", "3"),
        ("MetadataOptions.InstanceMetadataTags", "enabled"),
        ("MetadataOptions.HttpProtocolIpv6", "enabled"),
        ("NetworkPerformanceOptions.BandwidthWeighting", "ebs-1"),
        ("NetworkInterface.1.Ipv6AddressCount", "2"),
        ("NetworkInterface.1.AssociatePublicIpAddress", "false"),
    ] {
        assert_eq!(fields.get(key).map(String::as_str), Some(value), "{key}");
    }
}

/// Such a disk cannot be detached, so a machine without a disk of its own would never get one.
#[tokio::test(start_paused = true)]
async fn data_on_the_root_disk_can_be_copied_but_not_moved() {
    let fake = Fake::with_cluster();
    fake.lock().disk_of("ch-1a", "/dev/xvda").1.tags.insert("keephouse:disk".into(), "data".into());
    assert_eq!(rules(launch(&fake, |r| r.new_data_disk = false).await), ["root-disk"]);
    assert_eq!(fake.changes(), [""; 0]);
    launch(&fake, |_| {}).await.unwrap();
    let mut state = fake.lock();
    assert_eq!(state.disk_of("ch-1c", "/dev/xvda").1.tags["keephouse:disk"], "data");
    assert!(state.get("ch-1c").disks.iter().all(|(.., dies)| !dies), "data outlives the machine");
}

/// EC2 reports a speed for these types and refuses it in a request.
#[tokio::test(start_paused = true)]
async fn speeds_are_sent_only_where_they_can_be_chosen() {
    for (kind, iops, throughput) in [("gp2", false, false), ("st1", false, false), ("io2", true, false)] {
        let fake = Fake::with_cluster();
        fake.lock().disk_of("ch-1a", "/dev/sdf").1.kind = kind;
        launch(&fake, |_| {}).await.unwrap();
        let disk = part(&fake.calls("RunInstances")[0].fields, "BlockDeviceMapping.1.Ebs.");
        assert_eq!(
            (disk.contains_key("Iops"), disk.contains_key("Throughput")),
            (iops, throughput),
            "{kind}: {disk:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_new_disks_are_labelled() {
    let fake = Fake::with_cluster();
    let node = launch(&fake, |_| {}).await.unwrap();
    assert_eq!(node.data_disks.map(|d| d.len()), Some(1));
    let mut state = fake.lock();
    assert_eq!(state.disk_of("ch-1c", "/dev/sdf").1.tags["keephouse:disk"], "data");
    assert_eq!(state.disk_of("ch-1c", "/dev/xvda").1.tags["keephouse:disk"], "other");
}

#[tokio::test(start_paused = true)]
async fn a_machine_for_a_disk_that_moves_gets_none_of_its_own() {
    let fake = Fake::with_cluster();
    let node = launch(&fake, |r| r.new_data_disk = false).await.unwrap();
    assert_eq!(node.data_disks, Some(vec![]));
    let disks = part(&fake.calls("RunInstances")[0].fields, "BlockDeviceMapping.");
    assert!(disks.values().any(|v| v == "/dev/xvda") && !disks.values().any(|v| v == "/dev/sdf"), "{disks:?}");
}

#[tokio::test(start_paused = true)]
async fn a_disk_that_cannot_move_is_refused_before_the_launch() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").keep_running = true;
    assert_eq!(rules(launch(&fake, |r| r.new_data_disk = false).await), ["stop-protection"]);
    assert_eq!(fake.changes(), [""; 0]);
    // This one only serves as a model for a node without data.
    let keeper = |r: &mut LaunchRequest| {
        r.new_data_disk = false;
        r.tags.insert("keephouse:roles".into(), "keeper".into());
        r.tags.remove("keephouse:replica");
    };
    launch(&fake, keeper).await.unwrap();
}

/// Another image may name its root disk differently, need a larger one, and bring extra disks.
#[tokio::test(start_paused = true)]
async fn another_image_keeps_the_disks_of_the_old_machine() {
    let fake = Fake::with_cluster();
    fake.lock().disk_of("ch-1a", "/dev/xvda").1.size = 30;
    let node = launch(&fake, |r| r.image = Some("ami-ubuntu".into())).await.unwrap();
    assert_eq!((node.image.as_deref(), node.data_disks.map(|d| d.len())), (Some("ami-ubuntu"), Some(1)));
    let fields = fake.calls("RunInstances")[0].fields.clone();
    let devices = [1, 2, 3].map(|n| part(&fields, &format!("BlockDeviceMapping.{n}.")));
    assert_eq!((&*devices[0]["DeviceName"], &*devices[0]["Ebs.VolumeSize"]), ("/dev/sda1", "80"));
    assert_eq!(devices[1], text(&[("DeviceName", "/dev/sdb"), ("NoDevice", "")]));
    assert_eq!(devices[2]["DeviceName"], "/dev/sdf");

    let missing = launch(&fake, |r| {
        r.image = Some("ami-gone".into());
        r.idempotency_token = "op-2".into();
    });
    assert!(matches!(missing.await, Err(Error::NotFound(what)) if what.contains("ami-gone")));
}

/// A stopped machine has no public address, which says nothing about whether it should have one.
#[tokio::test(start_paused = true)]
async fn a_stopped_machine_leaves_the_public_address_to_the_subnet() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").state = "stopped";
    launch(&fake, |_| {}).await.unwrap();
    let card = part(&fake.calls("RunInstances")[0].fields, "NetworkInterface.1.");
    assert!(!card.contains_key("AssociatePublicIpAddress"), "{card:?}");
}

/// Tags of a server do not fit a machine that is only a Keeper.
#[tokio::test(start_paused = true)]
async fn a_copy_with_other_roles_drops_the_tags_that_do_not_fit() {
    let fake = Fake::with_cluster();
    let keeper = |r: &mut LaunchRequest| {
        r.tags.insert("keephouse:roles".into(), "keeper".into());
        r.tags.remove("keephouse:replica");
        r.tags.remove("keephouse:replica");
    };
    let node = launch(&fake, keeper).await.unwrap();
    assert_eq!((node.shard, node.replica, node.keeper_id), (None, None, Some(3)));
}

#[tokio::test(start_paused = true)]
async fn nothing_is_launched_with_odd_tags_or_a_bad_token() {
    let fake = Fake::with_cluster();
    let odd = launch(&fake, |r| drop(r.tags.insert("keephouse:keeper-id".into(), "three".into()))).await;
    assert_eq!(rules(odd), ["identity-tags"]);
    for token in ["", "with space", &"x".repeat(65)] {
        let result = launch(&fake, |r| r.idempotency_token = token.into()).await;
        assert!(matches!(result, Err(Error::Config(_))), "{token}: {result:?}");
    }
    fake.lock().disk_of("ch-1a", "/dev/sdf").1.tags.clear();
    assert_eq!(rules(launch(&fake, |_| {}).await), ["unknown-disks"]);
    assert_eq!(fake.changes(), [""; 0]);
}

/// The old run died after the launch and before it labelled the disks.
#[tokio::test(start_paused = true)]
async fn a_machine_of_a_crashed_run_is_adopted_and_finished() {
    let fake = Fake::with_cluster();
    let first = tokio::time::timeout(Duration::from_secs(2), launch(&fake, |_| {})).await;
    assert!(first.is_err(), "the machine is not even listed yet");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!fake.lock().disk_of("ch-1c", "/dev/sdf").1.tags.contains_key("keephouse:disk"));
    let new = fake.id("ch-1c");

    // It has changed since, so EC2 would refuse the same token.
    fake.lock().get("ch-1a").kind = "m8g.2xlarge".into();
    let request = request(&fake);
    let node = fake.aws().launch(&request).await.unwrap();
    assert_eq!((&node.id, node.data_disks.map(|d| d.len())), (&new, Some(1)));

    // The old machine may even be gone.
    fake.lock().get("ch-1a").state = "terminated";
    assert_eq!(fake.aws().launch(&request).await.unwrap().id, new);
    assert_eq!((fake.calls("RunInstances").len(), count(&fake)), (1, 3));
}

/// Such a disk may be full of data.
#[tokio::test(start_paused = true)]
async fn a_disk_that_the_launch_did_not_make_is_not_labelled() {
    let fake = Fake::with_cluster();
    launch(&fake, |r| r.new_data_disk = false).await.unwrap();
    let stranger = fake.lock().disk(&[]);
    let new = fake.id("ch-1c");
    fake.lock().hold(new.as_str(), "/dev/sdf", &stranger, true);
    assert!(launch(&fake, |r| r.new_data_disk = false).await.is_err());
    assert!(fake.lock().disks[&stranger].tags.is_empty());

    // It has the place of a disk that the launch did make, and the tags that every disk here has.
    let fake = Fake::with_cluster();
    let node = launch(&fake, |_| {}).await.unwrap();
    let stranger = {
        let mut state = fake.lock();
        let stranger = state.disk(&[("keephouse:cluster", "prod"), ("keephouse-op:launch", "another")]);
        state.get("ch-1c").disks.retain(|(device, ..)| device != "/dev/sdf");
        state.hold(node.id.as_str(), "/dev/sdf", &stranger, false);
        stranger
    };
    let ready = fake.aws().wait_ready(&node.id, Duration::from_secs(300)).await.unwrap();
    assert_eq!(ready.data_disks, None, "nobody knows what it holds");
    assert!(!fake.lock().disks[&stranger].tags.contains_key("keephouse:disk"));
}

/// The operator knows better.
#[tokio::test(start_paused = true)]
async fn a_label_that_somebody_changed_stays() {
    let fake = Fake::with_cluster();
    let node = launch(&fake, |_| {}).await.unwrap();
    fake.lock().disk_of("ch-1c", "/dev/sdf").1.tags.insert("keephouse:disk".into(), "other".into());
    launch(&fake, |_| {}).await.unwrap();
    fake.aws().wait_ready(&node.id, Duration::from_secs(300)).await.unwrap();
    assert_eq!(fake.lock().disk_of("ch-1c", "/dev/sdf").1.tags["keephouse:disk"], "other");
}

/// The run that launched it died before it could say what the disks hold. The next run finds the
/// machine by its name and does not launch, but it does wait for it.
#[tokio::test(start_paused = true)]
async fn waiting_for_a_machine_finishes_its_launch() {
    let fake = Fake::with_cluster();
    let first = tokio::time::timeout(Duration::from_secs(2), launch(&fake, |_| {})).await;
    assert!(first.is_err());
    let node = fake.id("ch-1c");
    // The disks appear one after the other, and can be tagged only after that.
    let later = |seconds| tokio::time::Instant::now() + Duration::from_secs(seconds);
    for (nth, device) in (1..).zip(["/dev/xvda", "/dev/sdf"]) {
        let mut state = fake.lock();
        let disk = state.disk_of("ch-1c", device).1;
        (disk.listed_at, disk.known_at) = (later(50 * nth), later(50 * nth + 20));
    }
    let ready = fake.aws().wait_ready(&node, Duration::from_secs(300)).await.unwrap();
    assert_eq!(ready.data_disks.map(|d| d.len()), Some(1));
    let mut state = fake.lock();
    assert_eq!(state.disk_of("ch-1c", "/dev/sdf").1.tags["keephouse:disk"], "data");
    assert_eq!(state.disk_of("ch-1c", "/dev/xvda").1.tags["keephouse:disk"], "other");
}

/// A machine without its data disk looks like one that needs none.
#[tokio::test(start_paused = true)]
async fn a_launch_waits_until_every_disk_is_there() {
    let fake = Fake::with_cluster();
    let first = tokio::time::timeout(Duration::from_secs(2), launch(&fake, |_| {})).await;
    assert!(first.is_err());
    let later = tokio::time::Instant::now() + Duration::from_secs(60);
    fake.lock().disk_of("ch-1c", "/dev/sdf").1.mapped_at = later;
    let node = launch(&fake, |_| {}).await.unwrap();
    assert_eq!(node.data_disks.map(|d| d.len()), Some(1));
    assert!(tokio::time::Instant::now() >= later);
}

/// AWS keeps tokens for each zone, so the same one can launch twice.
#[tokio::test(start_paused = true)]
async fn two_machines_with_one_token_are_an_error_that_names_both() {
    let fake = Fake::with_cluster();
    let node = launch(&fake, |_| {}).await.unwrap();
    let twin = fake.lock().machines[node.id.as_str()].clone();
    fake.lock().machines.insert("i-2".into(), twin);
    let text = error(launch(&fake, |_| {}).await);
    assert!(text.contains(node.id.as_str()) && text.contains("i-2") && text.contains("Terminate the one"), "{text}");
    assert_eq!(fake.calls("RunInstances").len(), 1);
}

/// The other run launched so recently that EC2 does not list its machine yet.
#[tokio::test(start_paused = true)]
async fn a_machine_that_is_not_listed_yet_is_found_after_a_mismatch() {
    let fake = Fake::with_cluster();
    let first = tokio::time::timeout(Duration::from_secs(1), launch(&fake, |_| {})).await;
    assert!(first.is_err());
    fake.lock().get("ch-1a").kind = "m8g.2xlarge".into();
    let node = launch(&fake, |_| {}).await.unwrap();
    assert_eq!(node.machine_type.as_deref(), Some("m7g.2xlarge"));
    assert_eq!((fake.calls("RunInstances").len(), count(&fake)), (2, 3));
}

#[tokio::test(start_paused = true)]
async fn a_launch_without_an_answer_is_found() {
    let fake = Fake::with_cluster();
    fake.lose_answers("RunInstances", 100);
    let node = launch(&fake, |_| {}).await.unwrap();
    assert_eq!((node.name.as_str(), count(&fake)), ("ch-1c", 3));
}

#[tokio::test(start_paused = true)]
async fn a_launch_that_aws_refuses_is_an_error() {
    let fake = Fake::with_cluster();
    fake.fail("RunInstances", 100, "InsufficientInstanceCapacity");
    let error = error(launch(&fake, |_| {}).await);
    assert!(error.contains("InsufficientInstanceCapacity"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn the_same_token_for_something_else_is_an_error() {
    let fake = Fake::with_cluster();
    launch(&fake, |_| {}).await.unwrap();
    for change in [
        (|r| r.name = "ch-1d".into()) as fn(&mut LaunchRequest),
        |r| r.new_data_disk = false,
        |r| r.user_data = "#!/bin/sh\n".into(),
        |r| r.image = Some("ami-ubuntu".into()),
        |r| drop(r.tags.insert("team".into(), "x".into())),
    ] {
        let result = launch(&fake, change).await;
        assert!(matches!(&result, Err(Error::Config(why)) if why.contains("op-1")), "{result:?}");
    }
    assert_eq!(count(&fake), 3);
}

/// The caller has to see that it is dead, and start again under a new token.
#[tokio::test(start_paused = true)]
async fn a_token_whose_machine_is_terminated_gives_the_terminated_machine() {
    let fake = Fake::with_cluster();
    let node = launch(&fake, |_| {}).await.unwrap();
    fake.lock().get("ch-1c").state = "terminated";
    let again = launch(&fake, |_| {}).await.unwrap();
    assert_eq!((again.id, again.state), (node.id.clone(), NodeState::Terminated));
    // Later, AWS takes the tags away.
    fake.lock().get_terminated("ch-1c").tags.retain(|key, _| key == "Name");
    let error = error(launch(&fake, |_| {}).await);
    assert!(error.contains(node.id.as_str()) && error.contains("is terminated"), "{error}");
    assert_eq!(fake.calls("RunInstances").len(), 1);
}

/// After an hour, EC2 does not list the machine any more, but still knows the token.
#[tokio::test(start_paused = true)]
async fn a_token_whose_machine_is_forgotten_is_an_error() {
    let fake = Fake::with_cluster();
    fake.fail("RunInstances", 1, "IdempotentInstanceTerminated");
    let error = error(launch(&fake, |_| {}).await);
    assert!(error.contains("IdempotentInstanceTerminated") && error.contains("under a new id"), "{error}");
}

/// EC2 accepts a launch and gives up on it later, for example when it may not use the disk's key.
#[tokio::test(start_paused = true)]
async fn waiting_for_a_machine_that_dies_gives_the_reason() {
    let fake = Fake::with_cluster();
    fake.lock().launch_fails = Some(("Client.InternalError", "Client error on launch"));
    let node = launch(&fake, |_| {}).await.unwrap();
    let started = tokio::time::Instant::now();
    let error = error(fake.aws().wait_ready(&node.id, Duration::from_secs(600)).await);
    assert!(error.contains("Client error on launch (Client.InternalError)"), "{error}");
    assert!(started.elapsed() < Duration::from_secs(60), "it waited for nothing: {:?}", started.elapsed());
}

/// Running is not enough: the SSM agent of the fake answers 30 seconds later.
#[tokio::test(start_paused = true)]
async fn a_machine_is_ready_when_it_takes_commands() {
    let fake = Fake::with_cluster();
    let node = launch(&fake, |_| {}).await.unwrap();
    let error = error(fake.aws().wait_ready(&node.id, Duration::from_secs(45)).await);
    assert!(error.contains("take commands") && error.contains("AmazonSSMManagedInstanceCore"), "{error}");
    let node = fake.aws().wait_ready(&node.id, Duration::from_secs(60)).await.unwrap();
    assert_eq!(node.state, NodeState::Running);
}

fn card() -> ec2::builders::InstanceNetworkInterfaceBuilder {
    ec2::InstanceNetworkInterface::builder()
        .network_interface_id("eni-1")
        .attachment(ec2::InstanceNetworkInterfaceAttachment::builder().device_index(0).build())
        .association(
            ec2::InstanceNetworkInterfaceAssociation::builder().ip_owner_id("amazon").public_ip("54.0.0.1").build(),
        )
        .private_ip_addresses(ec2::InstancePrivateIpAddress::builder().private_ip_address("10.0.0.1").build())
        .source_dest_check(true)
        .interface_type("interface")
}

fn instance() -> ec2::builders::InstanceBuilder {
    ec2::Instance::builder()
        .instance_id("i-1")
        .instance_type(ec2::InstanceType::M7g2xlarge)
        .state(ec2::InstanceState::builder().name(ec2::InstanceStateName::Running).build())
        .root_device_name("/dev/xvda")
        .placement(ec2::Placement::builder().tenancy(ec2::Tenancy::Default).group_name("").build())
        .capacity_reservation_specification(
            ec2::CapacityReservationSpecificationResponse::builder()
                .capacity_reservation_preference(ec2::CapacityReservationPreference::Open)
                .build(),
        )
        .enclave_options(ec2::EnclaveOptions::builder().enabled(false).build())
}

fn rules_against(instance: ec2::Instance) -> Vec<String> {
    let kind = ec2::InstanceTypeInfo::builder().instance_storage_supported(true).build();
    let machine = Machine { instance, volumes: BTreeMap::new(), kind: Some(kind) };
    blockers(&machine).into_iter().map(|refusal| refusal.rule).collect()
}

#[test]
fn whatever_a_copy_would_miss_is_a_blocker() {
    let with = |card: ec2::builders::InstanceNetworkInterfaceBuilder| instance().network_interfaces(card.build());
    let plain = || with(card());
    assert_eq!(rules_against(plain().build()), [""; 0], "an ordinary machine");

    let elastic = ec2::InstanceNetworkInterfaceAssociation::builder().ip_owner_id("123456789012").public_ip("3.3.3.3");
    let second = ec2::InstanceNetworkInterfaceAttachment::builder().device_index(1).build();
    let placement = ec2::Placement::builder;
    let reservation = ec2::CapacityReservationSpecificationResponse::builder;
    let target = ec2::CapacityReservationTargetResponse::builder().capacity_reservation_id("cr-1").build();
    let only = ec2::CapacityReservationPreference::CapacityReservationsOnly;
    let group = ec2::Tag::builder().key("aws:autoscaling:groupName").value("ch").build();
    let address = ec2::InstancePrivateIpAddress::builder().private_ip_address("10.0.0.2").build();
    let prefix = ec2::InstanceIpv4Prefix::builder().ipv4_prefix("10.0.0.16/28").build();
    let secure = ec2::CpuOptions::builder().amd_sev_snp(ec2::AmdSevSnpSpecification::Enabled).build();
    for (rule, builder) in [
        ("elastic-ip", with(card().association(elastic.build()))),
        ("extra-interface", plain().network_interfaces(card().attachment(second).build())),
        ("extra-addresses", with(card().private_ip_addresses(address))),
        ("extra-addresses", with(card().ipv4_prefixes(prefix))),
        ("no-address-check", with(card().source_dest_check(false))),
        ("special-interface", with(card().interface_type("efa"))),
        ("auto-scaling-group", plain().tags(group)),
        ("spot", plain().instance_lifecycle(ec2::InstanceLifecycleType::Spot)),
        ("spot", plain().instance_lifecycle(ec2::InstanceLifecycleType::CapacityBlock)),
        ("placement", plain().placement(placement().group_name("spread").build())),
        ("placement", plain().placement(placement().host_id("h-1").build())),
        ("tenancy", plain().placement(placement().tenancy(ec2::Tenancy::Dedicated).build())),
        (
            "capacity-reservation",
            plain().capacity_reservation_specification(reservation().capacity_reservation_target(target).build()),
        ),
        (
            "capacity-reservation",
            plain().capacity_reservation_specification(reservation().capacity_reservation_preference(only).build()),
        ),
        ("special-option", plain().enclave_options(ec2::EnclaveOptions::builder().enabled(true).build())),
        ("special-option", plain().hibernation_options(ec2::HibernationOptions::builder().configured(true).build())),
        ("special-option", plain().licenses(ec2::LicenseConfiguration::builder().build())),
        ("special-option", plain().cpu_options(secure)),
    ] {
        assert_eq!(rules_against(builder.build()), [rule], "{rule}");
    }
}
