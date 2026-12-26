//! The same requests against moto, a simulator of AWS that others wrote. The fake in this crate shares every mistake
//! that kh makes about AWS; moto makes its own.
//!
//! moto runs no machines and no SSM commands, its machines change their state at once, and it ignores the token of a
//! launch. So this shows that requests and answers are understood, and no more. It leaves out
//! `a_node_that_can_be_copied_has_no_blockers`: moto names the caller as the owner of every public address, where EC2
//! says `amazon`.

use std::process::Command;
use std::time::Duration;

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_ec2::config::{Credentials, SharedCredentialsProvider};
use aws_sdk_ec2::types as ec2;
use aws_sdk_elasticloadbalancingv2::types as elb;
use aws_sdk_ssm::types::ParameterType;
use keephouse_core::cloud::{Cloud as _, LaunchRequest};
use keephouse_core::{ClusterName, NodeId};
use keephouse_testkit::contract::cloud as suite;
use secrecy::ExposeSecret as _;

use crate::Aws;
use crate::machine::tag;

const MOTO: &str = "motoserver/moto:5.2.7@sha256:9d6a02f85c40484818cece7a5f54cb27ca4a5eabcfe395c8da1462dcd4997219";
/// moto keeps the token of a launch and has no filter for it.
const START: &str = r#"sed -i 's/^    "key-name": "key_name",/&"client-token": "client_token",/' /moto/moto/ec2/utils.py
exec moto_server -H 0.0.0.0"#;
const LONG: Duration = Duration::from_secs(20);

/// A container that is removed at the end of the test.
struct Moto(String);

impl Drop for Moto {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.0]).output();
    }
}

fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().expect("the docker command");
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).expect("text").trim().to_owned()
}

impl Moto {
    fn start() -> (Self, SdkConfig) {
        let name = format!("kh-test-moto-{}", uuid::Uuid::new_v4().simple());
        let run = ["run", "-d", "--rm", "--name", &name, "--memory=1g", "-p", "127.0.0.1::5000", "--entrypoint", "sh"];
        docker(&[&run[..], &[MOTO, "-c", START]].concat());
        let moto = Self(name);
        let address = docker(&["port", &moto.0, "5000/tcp"]);
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("eu-west-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new("test", "test", None, None, "test")))
            .http_client(aws_smithy_http_client::Builder::new().build_http())
            .endpoint_url(format!("http://{address}"))
            .build();
        (moto, config)
    }
}

/// One node with a root disk and a data disk, behind a load balancer. Returns its id.
async fn cluster(aws: &Aws) -> NodeId {
    let images = loop {
        // moto takes a few seconds to start.
        match aws.ec2.describe_images().owners("amazon").send().await {
            Ok(found) => break found.images.unwrap(),
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    };
    let is_ours = |i: &&ec2::Image| i.architecture() == Some(&ec2::ArchitectureValues::X8664) && i.platform().is_none();
    let image = images.iter().find(is_ours).unwrap();
    let subnets = aws.ec2.describe_subnets().send().await.unwrap().subnets.unwrap();
    let tags = [
        ("Name", "ch-1a"),
        ("keephouse:cluster", "prod"),
        ("keephouse:roles", "server+keeper"),
        ("keephouse:shard", "1"),
        ("keephouse:replica", "a"),
        ("keephouse:keeper-id", "1"),
        ("keephouse:host", "ch-1a.prod.internal"),
    ];
    // moto makes the root disk only when it is asked for.
    let disks = [image.root_device_name().unwrap(), "/dev/sdf"].map(|device| {
        let disk = ec2::EbsBlockDevice::builder().volume_size(20).volume_type(ec2::VolumeType::Gp3).build();
        ec2::BlockDeviceMapping::builder().device_name(device).ebs(disk).build()
    });
    let made = aws
        .ec2
        .run_instances()
        .image_id(image.image_id().unwrap())
        .instance_type(ec2::InstanceType::T3Small)
        .min_count(1)
        .max_count(1)
        .subnet_id(subnets[0].subnet_id().unwrap())
        .set_block_device_mappings(Some(disks.into()))
        .tag_specifications(
            ec2::TagSpecification::builder()
                .resource_type(ec2::ResourceType::Instance)
                .set_tags(Some(tags.map(|(k, v)| tag(k, v)).into()))
                .build(),
        )
        .send()
        .await
        .unwrap();
    let id = NodeId::new(made.instances()[0].instance_id().unwrap());
    let instance = aws.instance(&id).await.unwrap();
    for mapping in instance.block_device_mappings() {
        let disk = mapping.ebs().unwrap().volume_id().unwrap();
        let holds = if mapping.device_name() == Some("/dev/sdf") { "data" } else { "other" };
        aws.ec2.create_tags().resources(disk).tags(tag("keephouse:disk", holds)).send().await.unwrap();
    }

    let group = aws.elb.create_target_group().name("http").protocol(elb::ProtocolEnum::Tcp).port(8123);
    let group = group.vpc_id(instance.vpc_id().unwrap()).target_type(elb::TargetTypeEnum::Instance);
    let group = group.tags(elb::Tag::builder().key("keephouse:cluster").value("prod").build());
    let group = group.send().await.unwrap().target_groups()[0].target_group_arn().unwrap().to_owned();
    let balancer = aws.elb.create_load_balancer().name("prod").r#type(elb::LoadBalancerTypeEnum::Network);
    let balancer = balancer.subnets(subnets[0].subnet_id().unwrap()).send().await.unwrap();
    let forward = elb::Action::builder().r#type(elb::ActionTypeEnum::Forward).target_group_arn(&group).build();
    let listener = aws.elb.create_listener().protocol(elb::ProtocolEnum::Tcp).port(8123).default_actions(forward);
    let balancer = balancer.load_balancers()[0].load_balancer_arn().unwrap();
    listener.load_balancer_arn(balancer).send().await.unwrap();
    id
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn another_simulator_understands_the_requests_too() {
    let (_moto, config) = Moto::start();
    let aws = Aws::new(&config, Some("prod.internal"));
    let like = cluster(&aws).await;
    aws.route53.create_hosted_zone().name("prod.internal").caller_reference("test").send().await.unwrap();
    let prod = ClusterName::new("prod");
    let request = LaunchRequest {
        like: like.clone(),
        name: "ch-1c".into(),
        tags: [
            ("keephouse:replica".to_owned(), "c".to_owned()),
            ("keephouse:keeper-id".to_owned(), "3".to_owned()),
            ("keephouse:host".to_owned(), "ch-1c.prod.internal".to_owned()),
        ]
        .into(),
        user_data: "#!/bin/bash\necho hello\n".into(),
        new_data_disk: true,
        image: None,
        idempotency_token: "op-1".into(),
    };

    suite::topology_keeps_clusters_apart(&aws, &prod).await;
    suite::launching_like_an_unknown_machine_fails(&aws, &request).await;
    let node = suite::launching_twice_gives_one_machine(&aws, &prod, &request).await;
    suite::a_used_token_with_another_request_fails(&aws, &node, &request).await;
    suite::tags_are_added_to_the_others(&aws, &node).await;
    suite::the_operation_tags_are_read_back(&aws, &node).await;
    suite::traffic_can_be_switched_twice(&aws, &node).await;
    suite::a_name_can_be_pointed_twice(&aws, &node).await;
    suite::attaching_the_disk_of_a_machine_makes_it_stay(&aws, &node).await;
    let disk = node.data_disks.as_ref().unwrap()[0].id.clone();
    aws.stop(&node.id, LONG).await.unwrap();
    for _ in ["once", "twice"] {
        aws.detach_disk(&node.id, &disk, LONG).await.unwrap();
    }
    for _ in ["once", "twice"] {
        aws.attach_disk(&like, &disk, LONG).await.unwrap();
    }
    let topology = aws.topology(&prod).await.unwrap();
    let disks = |id: &NodeId| topology.find(id.as_str()).unwrap().data_disks.as_ref().unwrap().len();
    assert_eq!((disks(&like), disks(&node.id)), (2, 0), "the disk has moved");
    suite::terminate_takes_only_that_machine(&aws, &node, &like).await;
    suite::the_token_of_a_terminated_machine_gives_no_other(&aws, &node, &request).await;

    let stored = aws.ssm.put_parameter().name("/prod/password").value("p").r#type(ParameterType::SecureString);
    stored.send().await.unwrap();
    assert_eq!(aws.parameter("/prod/password").await.unwrap().expose_secret(), "p");
    assert!(aws.parameter("/prod/other").await.is_err());
    aws.secrets.create_secret().name("prod").secret_string(r#"{"password":"q"}"#).send().await.unwrap();
    assert_eq!(aws.secret("prod").await.unwrap().expose_secret(), "q");
    assert!(aws.secret("other").await.is_err());
}
