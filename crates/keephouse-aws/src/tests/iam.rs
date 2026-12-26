//! The policies in `docs/iam` against the requests that are sent.

use std::collections::BTreeSet;
use std::time::Duration;

use keephouse_core::exec::{NodeExec as _, Script};
use keephouse_core::{ClusterName, tags};
use keephouse_testkit::contract;
use serde_json::{Value, json};

use crate::Aws;
use crate::fake::{CLUSTER, Call, Fake, Shell};

/// Needed by EC2 in the name of the caller, and never sent.
const BEHIND_THE_SCENES: [&str; 7] = [
    "iam:PassRole",
    "kms:CreateGrant",
    "kms:Decrypt",
    "kms:DescribeKey",
    "kms:GenerateDataKeyWithoutPlaintext",
    "kms:ReEncryptFrom",
    "kms:ReEncryptTo",
];

/// All statements of the policies in the files of docs/iam whose name begins so.
fn statements(prefix: &str) -> Vec<Value> {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/iam");
    let files = std::fs::read_dir(folder).expect("docs/iam").map(|entry| entry.expect("a file").path());
    let ours = files.filter(|file| file.file_name().is_some_and(|name| name.to_string_lossy().starts_with(prefix)));
    let policies = ours.map(|file| serde_json::from_slice(&std::fs::read(file).expect("a policy")).expect("JSON"));
    policies.flat_map(|p: Value| p["Statement"].as_array().expect("statements").clone()).collect()
}

fn actions(statements: &[Value]) -> BTreeSet<String> {
    let of = |s: &Value| match &s["Action"] {
        Value::Array(list) => list.iter().filter_map(|a| a.as_str().map(Into::into)).collect(),
        one => vec![one.as_str().expect("an action").to_owned()],
    };
    statements.iter().flat_map(of).collect()
}

fn permission(call: &Call) -> String {
    let action = match call.action.split('/').collect::<Vec<_>>()[..] {
        ["GET ", "hostedzonesbyname"] => "ListHostedZonesByName",
        ["GET ", "hostedzone", _] => "GetHostedZone",
        ["GET ", "hostedzone", _, "rrset"] => "ListResourceRecordSets",
        ["POST ", "hostedzone", _, "rrset"] => "ChangeResourceRecordSets",
        ["GET ", "change", _] => "GetChange",
        _ => &call.action,
    };
    format!("{}:{action}", call.service)
}

#[tokio::test(start_paused = true)]
async fn the_policies_allow_what_is_sent_and_nothing_else() {
    let fake = Fake::with_cluster();
    // Copying such a machine takes one request more.
    fake.lock().get("ch-1a").kind = "t4g.2xlarge".into();
    let aws = fake.aws();
    contract::cloud::all(&aws, &ClusterName::new(CLUSTER), &super::contract::request(&fake)).await;
    // What the suite has no reason to do.
    let _ = (aws.parameter("x").await, aws.secret("x").await);
    let _ = Aws::new(&fake.config(), Some("Z1")).move_name("x.prod.internal", &fake.id("ch-1a")).await;
    fake.lock().shell = Shell::Says("InProgress", "InProgress", -1, "");
    let script = Script::new("x", "true").with_timeout(Duration::from_secs(1));
    let _ = aws.run(&fake.node("ch-1a").await, &script).await;

    let sent: BTreeSet<_> = fake.lock().calls.iter().map(permission).collect();
    let mut allowed = actions(&statements("operator-"));
    for action in BEHIND_THE_SCENES {
        assert!(allowed.remove(action), "{action} is missing");
    }
    assert_eq!(allowed, sent);
}

/// The tags in the conditions are the real ones, and the new disks get no other tag than the policy
/// allows.
#[tokio::test(start_paused = true)]
async fn the_policies_name_the_real_tags() {
    let statements = statements("operator-");
    let condition = |sid: &str| {
        let found = statements.iter().find(|s| s["Sid"] == sid);
        found.unwrap_or_else(|| panic!("no statement {sid}"))["Condition"].clone()
    };
    let ours = json!({ format!("aws:ResourceTag/{}", tags::CLUSTER): "CLUSTER" });
    for sid in ["StopAndMoveDisks", "KeepDisksAndUnprotect", "TerminateClusterNodes", "MoveNodesInAndOut"] {
        assert_eq!(condition(sid)["StringEquals"], ours, "{sid}");
    }
    // AWS's reference names both for these actions, and a request about a disk may be checked against both.
    for sid in ["StopAndMoveDisks", "KeepDisksAndUnprotect"] {
        let statement = statements.iter().find(|s| s["Sid"] == sid).expect("checked above");
        assert_eq!(
            statement["Resource"],
            json!(["instance/*", "volume/*"].map(|r| format!("arn:aws:ec2:REGION:ACCOUNT:{r}")))
        );
    }
    let keys = |sid: &str, test: &str| condition(sid)[test]["aws:TagKeys"].clone();
    assert_eq!(keys("WriteOnlyOperationTags", "ForAllValues:StringLike"), json!(format!("{}*", tags::OP_PREFIX)));
    assert_eq!(keys("LabelNewDisks", "ForAllValues:StringEquals"), json!(tags::DISK));
    // Who may write those could otherwise move a machine into another cluster.
    assert!(!tags::CLUSTER.starts_with(tags::OP_PREFIX));

    let fake = Fake::with_cluster();
    contract::cloud::all(&fake.aws(), &ClusterName::new(CLUSTER), &super::contract::request(&fake)).await;
    let labels = fake.calls("CreateTags").into_iter().filter(|c| c.fields["ResourceId.1"].starts_with("vol-"));
    let labels: Vec<_> = labels.map(|c| (c.fields["Tag.1.Key"].clone(), c.fields.contains_key("Tag.2.Key"))).collect();
    assert!(!labels.is_empty() && labels.iter().all(|l| *l == (tags::DISK.to_owned(), false)), "{labels:?}");
}

/// A new node reads the secrets of the cluster with its own role, in a script of keephouse-bootstrap.
#[test]
fn the_nodes_may_read_the_secrets_of_the_cluster_and_no_others() {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../keephouse-bootstrap/files/lib/secrets");
    let script = std::fs::read_to_string(script).expect("the script");
    let asked = script.split("X-Amz-Target: AmazonSSM.").skip(1);
    let asked: BTreeSet<_> = asked.map(|rest| format!("ssm:{}", rest.split('\'').next().expect("a name"))).collect();
    assert!(!asked.is_empty(), "the script asks in another way now");

    let ours = [statements("node.json"), statements("node-secrets.json")].concat();
    let (agent, own): (Vec<_>, _) = ours.into_iter().partition(|s| s["Sid"] == "TakeCommands");
    assert_eq!(agent.len(), 1);
    let (always, optional): (Vec<_>, _) = own.into_iter().partition(|s| s["Sid"] == "ReadTheClusterSecrets");
    assert_eq!(actions(&always), asked);
    assert_eq!(actions(&optional), ["kms:Decrypt", "secretsmanager:GetSecretValue"].map(Into::into).into());
    for resource in always.iter().chain(&optional).map(|s| s["Resource"].to_string()) {
        assert!(!resource.contains('*'), "{resource}");
    }
}
