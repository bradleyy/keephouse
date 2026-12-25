use std::collections::VecDeque;
use std::sync::Mutex;

use keephouse_core::exec::{Output, Script};
use keephouse_core::keeper::MemberRole;
use keephouse_core::lease::LEASE_TTL;
use keephouse_core::{Error, Refusal};
use keephouse_testkit::SimCluster;

use super::*;

/// Gives prepared answers in turn, and keeps whom it asked what.
#[derive(Default)]
struct Scripted {
    answers: Mutex<VecDeque<Output>>,
    asked: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl NodeExec for Scripted {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        self.asked.lock().unwrap().push((node.host.clone(), script.body.clone()));
        Ok(self.answers.lock().unwrap().pop_front().expect("one question too many"))
    }
    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!()
    }
}

fn printed(lines: &[(&str, &str)]) -> Output {
    let stdout = lines.iter().map(|(name, value)| format!("{name} {}\n", hex::encode(value))).collect();
    Output { status: 0, stdout, stderr: String::new(), truncated: false }
}

/// keeper-client ended with this.
fn query(status: &str, out: &str, err: &str) -> Output {
    printed(&[("query.status", status), ("query.out", out), ("query.err", err), ("end", "")])
}

fn node() -> Node {
    Node { keeper_id: Some(1), ..SimCluster::shape(1, 1).build().node("s1r1") }
}

fn client(answers: impl IntoIterator<Item = Output>) -> (KeeperClient, Arc<Scripted>) {
    let exec = Arc::new(Scripted { answers: Mutex::new(answers.into_iter().collect()), ..Scripted::default() });
    (KeeperClient::new(exec.clone()), exec)
}

async fn set(answer: Output) -> Result<bool> {
    client([answer]).0.set(&node(), "/k", "v", 3).await
}

fn error_of(result: Result<impl std::fmt::Debug>) -> KeeperError {
    KeeperError::of(&result.unwrap_err()).expect("a Keeper error").clone()
}

#[tokio::test]
async fn a_change_is_reported_only_on_proof() {
    assert!(set(query("0", "1\n", "")).await.unwrap());
    for lost in ["Bad version", "No node"] {
        assert!(!set(query("0", "", &format!("Coordination error: {lost}, path /k\n"))).await.unwrap());
    }
    // Another key's message, or one with more in it, is not an answer about this change.
    for odd in [
        query("0", "", ""),
        query("0", "0\n", ""),
        query("1", "1\n", ""),
        query("0", "1", ""),
        query("0", "", "Coordination error: Connection loss, path /k\n"),
        query("0", "", "Coordination error: Operation timeout, path /k\n"),
        query("124", "", ""),
        query("143", "", "Coordination error: Bad version, path /k\n"),
        query("0", "", "something new\n"),
    ] {
        let shown = odd.stdout.clone();
        let error = error_of(set(odd).await);
        assert!(matches!(error, KeeperError::Unknown { .. }), "{shown}: {error}");
    }
    let other = error_of(set(query("0", "", "Coordination error: Bad version, path /other\n")).await);
    assert!(matches!(other, KeeperError::Refused { .. }), "{other}");
}

#[tokio::test]
async fn a_script_that_did_not_finish_proves_nothing() {
    let good = query("0", "1\n", "");
    let cut = Output { truncated: true, ..good.clone() };
    let killed = Output { status: 137, ..good.clone() };
    let half = Output { stdout: good.stdout.replace("end \n", ""), ..good.clone() };
    let noise = Output { stdout: format!("Last login: today\n{}", good.stdout), ..good.clone() };
    for output in [cut, killed, half, noise] {
        assert!(matches!(error_of(set(output).await), KeeperError::Unknown { .. }));
    }
    let nothing_asked = printed(&[("problem", "no ClickHouse Keeper or server process is running"), ("end", "")]);
    assert!(matches!(error_of(set(nothing_asked).await), KeeperError::Unreachable { .. }));
    let no_client = "Coordination::Exception: All connection tries failed while connecting to ZooKeeper. nodes: x\n";
    assert!(matches!(error_of(set(query("70", "", no_client)).await), KeeperError::Unreachable { .. }));
}

#[tokio::test]
async fn what_keeper_would_misread_is_never_sent() {
    let (keeper, exec) = client([]);
    let (keeper, node) = (&keeper, &node());
    // Keeper takes version -1 for "any".
    for version in [-1, i64::MIN, i64::from(i32::MAX) + 1] {
        assert!(matches!(keeper.set(node, "/k", "v", version).await, Err(Error::Config(_))));
        assert!(matches!(keeper.remove(node, "/k", version).await, Err(Error::Config(_))));
    }
    assert!(matches!(keeper.set(node, "/k", "", 0).await, Err(Error::Config(_))));
    assert!(matches!(keeper.create(node, "/k", "").await, Err(Error::Config(_))));
    for path in ["", "/", "k", "/k/", "//k", "/a//b", "/a/../b", "/..", "/./a", "/a/."] {
        assert!(matches!(keeper.get(node, path).await, Err(Error::Config(_))), "{path}");
        assert!(matches!(keeper.create(node, path, "v").await, Err(Error::Config(_))), "{path}");
    }
    for host in ["", "k 4", "k4;learner", "$(reboot)", "k4:1", "../x"] {
        let member = Member { id: 4, host: host.into(), raft_port: 9234, votes: true };
        let joiner = Node { host: host.into(), ..joiner() };
        assert!(matches!(keeper.request_add(node, &member, &joiner).await, Err(Error::Config(_))), "{host}");
    }
    assert!(exec.asked.lock().unwrap().is_empty());
}

fn list(ids: &[u32]) -> String {
    ids.iter().map(|id| format!("server.{id}=k{id}:9234;participant;1\n")).collect()
}

fn members(ids: &[u32]) -> Output {
    query("0", &format!("/\n{}", list(ids)), "")
}

/// What the member asked finds at the joiner's raft port and client port.
fn probe(raft: (&str, &str), mntr: (&str, &str, &str)) -> Output {
    printed(&[
        ("raft.status", raft.0),
        ("raft.out", ""),
        ("raft.err", raft.1),
        ("mntr.status", mntr.0),
        ("mntr.out", mntr.1),
        ("mntr.err", mntr.2),
        ("end", ""),
    ])
}

const CLOSED: (&str, &str, &str) = ("1", "", "bash: connect: Connection refused\n");

const IDLE: (&str, &str, &str) = ("0", "This instance is not currently serving requests\n", "");
const LEADS: (&str, &str, &str) = ("0", "zk_version\tv26.12\nzk_server_state\tstandalone\nzk_followers\t0\n", "");

/// What a new node says about itself, with objections if there are any.
fn itself(mntr: (&str, &str, &str), id: &str, listed: &str, objections: &[(&str, &str)]) -> Output {
    let mut lines = vec![("mntr.status", mntr.0), ("mntr.out", mntr.1), ("mntr.err", mntr.2)];
    lines.extend([("id", id), ("members", listed)]);
    lines.extend(objections);
    lines.push(("end", ""));
    printed(&lines)
}

/// A machine for member 4.
fn joiner() -> Node {
    Node { keeper_id: Some(4), host: "k4".into(), name: "new".into(), ..node() }
}

fn fourth() -> Member {
    Member { id: 4, host: "k4".into(), raft_port: 9234, votes: true }
}

fn refusal(result: Result<()>) -> Refusal {
    match result {
        Err(Error::Refused(mut refusals)) => refusals.remove(0),
        other => panic!("not refused: {other:?}"),
    }
}

/// Add member 4 to members 1 and 2. The answers come from the member asked, the new node, the member asked
/// for the way to the new node, and then for the add itself. Also tells whether the add was sent.
async fn add(answers: impl IntoIterator<Item = Output>) -> (Result<()>, bool) {
    let (keeper, exec) = client([members(&[1, 2])].into_iter().chain(answers));
    let result = keeper.request_add(&node(), &fourth(), &joiner()).await;
    let asked = exec.asked.lock().unwrap();
    assert!(asked.iter().enumerate().all(|(n, (host, _))| (host == "k4") == (n == 1)), "{asked:?}");
    (result, asked.iter().any(|(_, script)| script.contains("reconfig add")))
}

fn fit() -> Output {
    itself(CLOSED, "4", "1 2 4 ", &[])
}

fn open() -> Output {
    probe(("0", ""), CLOSED)
}

fn added() -> Output {
    query("0", &format!("{}server.4=k4:9234;participant;1\n", list(&[1, 2])), "")
}

#[tokio::test]
async fn a_member_is_added_only_after_its_own_node_was_asked() {
    // From another node it is a hint that its client port is closed, and none that it is filtered.
    let filtered = probe(("0", ""), ("124", "", ""));
    for (own, way) in [(fit(), open()), (itself(IDLE, "4", "1 2 4", &[]), open()), (fit(), filtered)] {
        let (result, sent) = add([own, way, added()]).await;
        assert!(result.is_ok() && sent, "{result:?}");
    }
    for (own, reason) in [
        (itself(LEADS, "4", "1 2 4", &[]), "calls itself standalone"),
        (itself(CLOSED, "4", "1 2 4", &[("earlier", "/var/lib/k/snapshots/snapshot_9.bin.zstd")]), "snapshot_9"),
        (itself(CLOSED, "4", "1 2 4", &[("fixed", "false")]), "enable_reconfiguration is false"),
        (itself(CLOSED, "5", "1 2 5", &[]), "server_id is 5"),
        (itself(CLOSED, "4", "1 2", &[]), "does not list itself"),
        (itself(CLOSED, "4", "1 4", &[]), "current members [2]"),
    ] {
        let (result, sent) = add([own]).await;
        let no = refusal(result);
        assert!(no.rule == "keeper-joiner" && no.reason.contains(reason) && !sent, "{no}");
        // Only data is a reason to delete anything.
        let has_data = reason.contains("standalone") || reason.contains("snapshot");
        assert_eq!(no.fix.unwrap().contains("delete"), has_data, "{reason}");
    }
    // What cannot be found out is no refusal, and no yes either.
    let starting = printed(&[("problem", "there is no log in /var/lib/k/logs"), ("end", "")]);
    for unknown in [starting, itself(("124", "", ""), "4", "1 2 4", &[]), itself(CLOSED, "", "1 2 4", &[])] {
        let (result, sent) = add([unknown]).await;
        assert!(matches!(error_of(result), KeeperError::Unreachable { .. }) && !sent);
    }
}

#[tokio::test]
async fn a_member_is_added_only_when_the_others_reach_it() {
    let nameless = "bash: line 1: k4: Name or service not known\nbash: line 1: /dev/tcp/k4/9234: Invalid argument\n";
    for (way, reason) in [
        (("1", "bash: connect: Connection refused\n"), "Connection refused"),
        (("124", ""), "no answer within"),
        (("1", nameless), "no address for this name: Name or service not known"),
    ] {
        // It may still be starting, or the name may be new. That is no reason to give up.
        let (result, sent) = add([fit(), probe(way, CLOSED)]).await;
        let error = error_of(result);
        assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains(reason)) && !sent, "{error}");
    }
    // The name leads to another machine than the one that was asked.
    let (result, sent) = add([fit(), probe(("0", ""), LEADS)]).await;
    assert!(refusal(result).reason.contains("calls itself standalone") && !sent);
    // Keeper's plan without the new member is no yes.
    let (result, _) = add([fit(), open(), query("0", &list(&[1, 2]), "")]).await;
    assert!(matches!(error_of(result), KeeperError::Unknown { .. }));
}

/// Asking one machine and adding another would prove nothing.
#[tokio::test]
async fn the_new_member_runs_on_the_machine_that_is_asked() {
    let other_id = Node { keeper_id: Some(5), ..joiner() };
    let other_host = Node { host: "k5".into(), ..joiner() };
    for machine in [other_id, other_host, Node { keeper_id: None, ..joiner() }] {
        let (keeper, exec) = client([members(&[1, 2])]);
        let no = refusal(keeper.request_add(&node(), &fourth(), &machine).await);
        assert!(no.rule == "keeper-joiner" && no.reason.contains("its tags say"), "{no}");
        assert_eq!(exec.asked.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn an_id_or_a_host_that_is_in_the_list_is_not_added_again() {
    for (id, host) in [(2, "k2"), (5, "k2"), (2, "k5")] {
        let (keeper, exec) = client([members(&[1, 2])]);
        let machine = Node { keeper_id: Some(id), host: host.into(), ..joiner() };
        let error =
            error_of(keeper.request_add(&node(), &Member { id, host: host.into(), ..fourth() }, &machine).await);
        assert!(matches!(&error, KeeperError::Refused { why, .. } if why.contains("member 2 at k2 is in")), "{error}");
        assert_eq!(exec.asked.lock().unwrap().len(), 1, "only the list is read");
    }
}

#[tokio::test]
async fn a_removal_needs_a_member_and_a_plan_without_it() {
    let remove = async |id, answers: &[Output]| client(answers.to_vec()).0.request_remove(&node(), id).await;
    remove(2, &[members(&[1, 2]), query("0", &list(&[1]), "")]).await.unwrap();
    let unchanged = remove(2, &[members(&[1, 2]), query("0", &list(&[1, 2]), "")]).await;
    assert!(matches!(error_of(unchanged), KeeperError::Unknown { .. }));
    // One answer: nothing is sent after the list.
    assert!(matches!(error_of(remove(3, &[members(&[1, 2])]).await), KeeperError::Refused { .. }));
}

#[tokio::test]
async fn a_request_to_lead_that_keeper_turns_down_is_an_error() {
    let ask = async |said| {
        let answer = printed(&[("rqld.status", "0"), ("rqld.out", said), ("rqld.err", ""), ("end", "")]);
        client([answer]).0.request_leadership(&node()).await
    };
    ask("Sent leadership request to leader.").await.unwrap();
    assert!(matches!(error_of(ask("Failed to send leadership request to leader.").await), KeeperError::Refused { .. }));
}

/// Members 4 and 5 are new and list each other: with member 1 alone they could elect one of them.
#[tokio::test]
async fn new_members_must_not_be_a_majority_among_themselves() {
    let ask = async |current: &[u32], listed| {
        let (keeper, _) = client([members(current), itself(CLOSED, "4", listed, &[]), open(), added()]);
        keeper.request_add(&node(), &fourth(), &joiner()).await
    };
    assert!(refusal(ask(&[1], "1 4 5").await).reason.contains("[4, 5]"));
    ask(&[1], "1 4").await.unwrap();
    ask(&[1, 2, 3], "1 2 3 4 5").await.unwrap();
}

/// Takes the command and never answers, whatever it was told about the time.
struct Hung;

#[async_trait]
impl NodeExec for Hung {
    async fn run(&self, _: &Node, _: &Script) -> Result<Output> {
        std::future::pending().await
    }
    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!()
    }
}

/// The lock lives for [`keephouse_core::lease::LEASE_TTL`] and is renewed after a quarter of it.
#[tokio::test(start_paused = true)]
async fn a_hung_node_leaves_time_to_renew_the_lock_through_another() {
    let start = tokio::time::Instant::now();
    let error = error_of(KeeperClient::new(Arc::new(Hung)).set(&node(), "/k", "v", 3).await);
    assert!(matches!(error, KeeperError::Unknown { .. }), "{error}");
    assert!(start.elapsed() + LEASE_TTL / 4 < LEASE_TTL * 3 / 4, "{:?}", start.elapsed());
}

/// Without the note nobody can tell later what Keeper started with, so whoever changes a file has to hear of it.
#[tokio::test(start_paused = true)]
async fn a_note_that_was_not_written_is_an_error() {
    let slow = || Output { status: 143, ..printed(&[]) };
    let remember = async |answers: Vec<Output>| {
        let (client, exec) = client(answers);
        let result = client.remember_settings(&node()).await;
        assert!(exec.answers.lock().unwrap().is_empty(), "it was not asked again");
        result
    };
    remember(vec![slow(), slow(), printed(&[("end", "")])]).await.unwrap();
    assert!(matches!(error_of(remember(vec![slow(), slow(), slow()]).await), KeeperError::Unknown { .. }));
    remember(vec![printed(&[("problem", "no ClickHouse Keeper or server process is running"), ("end", "")])])
        .await
        .unwrap();
}

#[tokio::test]
async fn an_unreadable_member_list_is_an_error() {
    for answer in [query("0", "/\n", ""), query("0", &list(&[1]), ""), query("124", &format!("/\n{}", list(&[1])), "")]
    {
        client([answer]).0.members(&node()).await.unwrap_err();
    }
    assert_eq!(client([members(&[1, 2])]).0.members(&node()).await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_missing_key_differs_from_an_unreadable_one() {
    let gone = "Can't get data for node '/k': node doesn't exist\n";
    let get = async |answer| client([answer]).0.get(&node(), "/k").await;
    assert_eq!(get(query("0", "/k\n", gone)).await.unwrap(), None);
    // Without the answer to `sync` this may be an old view of a follower.
    get(query("0", "", gone)).await.unwrap_err();
    get(query("0", "/k\n", "Coordination error: Session expired\n")).await.unwrap_err();
    get(query("0", "/k\n", &gone.replace("/k", "/other"))).await.unwrap_err();
}

/// The answers to the words that make a status.
fn status(mntr: &str, conf: &str) -> Output {
    let envi = "Environment:\nclickhouse.keeper.version=v26.12.5.12-stable-ed34b36b\n";
    let words = [("mntr", mntr), ("conf", conf), ("envi", envi), ("lgif", "last_committed_log_idx\t7\n")];
    let mut lines = vec![("reconfiguration".to_owned(), "true"), ("end".to_owned(), "")];
    for (word, text) in words {
        lines
            .extend([("status", "0"), ("out", text), ("err", "")].map(|(part, text)| (format!("{word}.{part}"), text)));
    }
    printed(&lines.iter().map(|(name, text)| (name.as_str(), *text)).collect::<Vec<_>>())
}

#[tokio::test]
async fn a_status_is_what_the_process_says() {
    let follows = "zk_version\tv26.12.5.12\nzk_server_state\tfollower\n";
    let ask = async |answer| client([answer]).0.status(&node()).await;
    let seen = ask(status(follows, "server_id=1\n")).await.unwrap();
    assert_eq!((seen.role, seen.server_id, seen.last_committed), (MemberRole::Follower, Some(1), 7));
    // The node is tagged with 1. Whoever compares them has to see the difference.
    assert_eq!(ask(status(follows, "server_id=2\n")).await.unwrap().server_id, Some(2));
    let idle = "This instance is not currently serving requests\n";
    let seen = ask(status(idle, idle)).await.unwrap();
    assert_eq!((seen.role, seen.server_id, seen.version.as_str()), (MemberRole::Waiting, None, "26.12.5.12"));
    // Not on the list of allowed commands.
    assert!(matches!(error_of(ask(status("", "server_id=1\n")).await), KeeperError::Unreachable { .. }));
}
