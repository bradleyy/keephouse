//! Commands through SSM.

use std::io::Write as _;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_smithy_http_client::test_util::{NeverClient, StaticReplayClient};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use keephouse_core::exec::{NodeExec as _, Output, Script};
use keephouse_core::{Error, Result};

use crate::Aws;
use crate::fake::{Fake, Shell, unwrap};
use crate::frame;
use crate::seal::{self, tests::NodeKey};

const PASSWORD: &str = "correct horse battery staple";

/// The images of the supported releases. The plain one of 26.12 has no shell.
pub const IMAGES: [&str; 3] = ["26.3", "26.8", "26.12-ubuntu"];

/// How long a test may take with one image. The commands in it that hang end with their container.
const PATIENCE: Duration = Duration::from_secs(600);

/// Run a test with each image, one after the other.
pub async fn on_every_image(test: impl AsyncFn(&str)) {
    for image in IMAGES {
        let done = tokio::time::timeout(PATIENCE, test(image)).await;
        done.unwrap_or_else(|_| panic!("{image}: not done after {PATIENCE:?}"));
    }
}

/// A container that is removed at the end of the test.
pub struct Container {
    pub name: String,
    image: String,
}

impl Container {
    pub fn start(image: &str) -> Self {
        Self::with(image, &[])
    }

    fn with(image: &str, options: &[&str]) -> Self {
        let name = format!("kh-test-aws-{}", uuid::Uuid::new_v4().simple());
        let image = format!("clickhouse/clickhouse-server:{image}");
        let run = ["run", "-d", "--rm", "--name", &name, "--memory=1500m", "--cpus=2", "--entrypoint", "sleep"];
        docker(&[&run, options, &[&image, "600"]].concat());
        Self { name, image }
    }

    fn sh(&self, script: &str) -> String {
        docker(&["exec", "-u", "0", &self.name, "bash", "-c", script])
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let _ = writeln!(std::io::stderr(), "this happened with {}", self.image);
        }
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.name]).output();
    }
}

fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().expect("the docker command");
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).expect("text")
}

async fn run(fake: &Fake, script: &Script) -> Result<Output> {
    let node = fake.node("ch-1a").await;
    fake.aws().run(&node, script).await
}

fn says(status: &'static str, details: &'static str, code: i32, stderr: &'static str) -> Fake {
    let fake = Fake::with_cluster();
    fake.lock().shell = Shell::Says(status, details, code, stderr);
    fake
}

/// Whether anything was sent, as far as the error says, and its text.
fn failure(result: Result<Output>) -> (String, String) {
    match result {
        Err(Error::NotSent { node, message }) => {
            assert_eq!(node, "ch-1a");
            ("not sent".into(), message)
        }
        Err(Error::Exec { node, status, stderr }) => {
            assert_eq!(node, "ch-1a");
            (status, stderr)
        }
        other => panic!("expected an exec error, not {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn the_command_carries_the_script_byte_for_byte() {
    let fake = Fake::with_cluster();
    let nasty = "echo 'é {{ global:DATE }}' \"$HOME\"\r\n\ttrailing \\\nKEEPHOUSE\n";
    let seen = Arc::new(Mutex::new(String::new()));
    let store = seen.clone();
    fake.lock().shell = Shell::plays(move |script, _| {
        *store.lock().unwrap() = script.into();
        (3, b"out\n".into(), "err\n".into())
    });
    let output = run(&fake, &Script::new("say hello", nasty).with_timeout(Duration::from_secs(90))).await.unwrap();
    assert_eq!(output, Output { status: 3, stdout: "out\n".into(), stderr: "err\n".into(), truncated: false });
    assert_eq!(*seen.lock().unwrap(), nasty);

    let sent = &fake.calls("SendCommand")[0].fields;
    let limit = |key: &str| sent[key].parse::<u64>().unwrap();
    assert!(limit("Parameters.executionTimeout.1") > 90, "SSM must not stop the script before the wrapper does");
    assert!(sent["Comment"].ends_with("say hello"));
}

/// Nothing ran, and the caller may rely on that.
#[tokio::test(start_paused = true)]
async fn a_script_that_never_started_is_told_apart() {
    let script = Script::new("x", "true");
    let (status, text) = failure(run(&says("Failed", "Undeliverable", -1, ""), &script).await);
    assert!(status == "not sent" && text.contains("Undeliverable"), "{status}: {text}");
    let (status, text) =
        failure(run(&says("Failed", "Failed", 90, "keephouse: cannot store the script"), &script).await);
    assert!(status == "not sent" && text.contains("cannot store"), "{status}: {text}");
    let large = Script::new("x", "#".repeat(100_000));
    let (status, text) = failure(run(&Fake::with_cluster(), &large).await);
    assert!(status == "not sent" && text.contains("too large"), "{status}: {text}");

    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").state = "stopped";
    let (status, text) = failure(run(&fake, &script).await);
    assert!(status == "not sent" && text.contains("AmazonSSMManagedInstanceCore"), "{status}: {text}");

    let fake = Fake::with_cluster();
    fake.fail("SendCommand", 100, "AccessDeniedException");
    let (status, text) = failure(run(&fake, &script).await);
    assert!(status == "not sent" && text.contains("docs/iam.md"), "{status}: {text}");
    assert_eq!(fake.calls("SendCommand").len(), 1);

    let fake = Fake::with_cluster();
    fake.fail("SendCommand", 100, "ThrottlingException");
    let (status, text) = failure(run(&fake, &script).await);
    assert!(status == "not sent" && text.contains("ThrottlingException"), "{status}: {text}");
}

/// An earlier copy may have arrived, and nothing is known about it.
#[tokio::test(start_paused = true)]
async fn one_copy_that_never_started_proves_nothing_about_another() {
    for (details, code) in [("Undeliverable", -1), ("Failed", 90)] {
        let fake = says("Failed", details, code, "keephouse: cannot store the script");
        fake.lose_answers("SendCommand", 1);
        let (status, text) = failure(run(&fake, &Script::new("x", "true")).await);
        assert_eq!((&*status, fake.calls("SendCommand").len()), ("outcome unknown", 2), "{details} {code}: {text}");
    }
    // Throttled is not sent.
    let fake = says("Failed", "Undeliverable", -1, "");
    fake.fail("SendCommand", 1, "ThrottlingException");
    assert_eq!(failure(run(&fake, &Script::new("x", "true")).await).0, "not sent");
}

/// SSM shows `Pending` for the commands of a node that is frozen, for as long as anybody asks.
#[tokio::test(start_paused = true)]
async fn a_node_that_does_not_take_a_command_is_soon_noticed() {
    for status in ["Pending", "Delayed"] {
        let fake = says(status, status, -1, "");
        let started = tokio::time::Instant::now();
        let stop = Script::new("stop the server", "true").with_timeout(Duration::from_secs(20 * 60));
        let (outcome, text) = failure(run(&fake, &stop).await);
        assert!(outcome == "outcome unknown" && text.contains("SSM agent does not answer"), "{outcome}: {text}");
        assert!(started.elapsed() < Duration::from_secs(180), "{:?}", started.elapsed());
        assert_eq!(fake.calls("CancelCommand").len(), 1);
    }
    // Once the node has the command, it gets all of its time.
    let fake = says("InProgress", "InProgress", -1, "");
    let started = tokio::time::Instant::now();
    let slow = Script::new("stop the server", "true").with_timeout(Duration::from_secs(20 * 60));
    assert_eq!(failure(run(&fake, &slow).await).0, "outcome unknown");
    assert!(started.elapsed() > Duration::from_secs(20 * 60), "{:?}", started.elapsed());
}

/// The script goes on meanwhile.
#[tokio::test(start_paused = true)]
async fn an_outage_while_a_script_runs_does_not_matter() {
    let fake = Fake::with_cluster();
    fake.fail("GetCommandInvocation", 20, "InternalServerError");
    assert!(run(&fake, &Script::new("x", "true")).await.unwrap().success());
    fake.fail("GetCommandInvocation", 1, "AccessDeniedException");
    let (status, text) = failure(run(&fake, &Script::new("x", "true")).await);
    assert!(status == "outcome unknown" && text.contains("AccessDenied"), "{status}: {text}");
}

#[test]
fn a_reply_that_is_not_whole_or_not_ours_is_an_error() {
    let id = uuid::Uuid::new_v4();
    let parse = |reply: &str| frame::parse(id, &reply.replace("ID", &id.to_string()));
    let whole = parse("@@keephouse ID 3 2 1 yes\nb2s=\neA==.\n").unwrap();
    assert_eq!(
        (whole.status, &*whole.stdout, &*whole.stderr, whole.disk_full),
        (Some(3), &b"ok"[..], &b"x"[..], false)
    );
    assert!(parse("@@keephouse ID 0 2 0 no\nb2s=\n.\n").unwrap().disk_full);
    assert_eq!(parse("@@keephouse ID timeout 0 0 yes\n\n.\n").unwrap().status, None);
    let other = uuid::Uuid::new_v4();
    for (reply, why) in [
        ("@@keephouse ID killed 0 0 yes\n\n.\n", "memory"),
        ("@@keephouse ID killed 0 0 no\n\n.\n", "the disk of the node is full"),
        ("@@keephouse ID 0 2 0 yes\nb2s=\n", "cut short"),
        ("@@keephouse ID 0 2 0 yes\nb2s=\neA==\n", "cut short"),
        ("@@keephouse ID  2 0 yes\nb2s=\n.\n", "no exit status"),
        ("ok\n", "does not begin"),
        (&format!("@@keephouse {other} 0 0 0 yes\n\n.\n"), "another script"),
    ] {
        let seen = parse(reply).expect_err(reply);
        assert!(seen.contains(why), "{reply}: {seen}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_script_without_a_result_has_an_unknown_outcome() {
    for (status, details, code) in [
        ("TimedOut", "DeliveryTimedOut", -1),
        // As the documentation spells it.
        ("TimedOut", "Delivery Timed Out", -1),
        ("TimedOut", "ExecutionTimedOut", 137),
        ("Cancelled", "Cancelled", -1),
        ("Failed", "Failed", 91),
        ("Failed", "Failed", 137),
        // Success without a frame: something else printed or cut it.
        ("Success", "Success", 0),
    ] {
        let (outcome, text) = failure(run(&says(status, details, code, ""), &Script::new("x", "true")).await);
        assert_eq!(outcome, "outcome unknown", "{status} {details} {code}: {text}");
    }
}

/// `SendCommand` takes no token, so what makes the repetition safe is the id inside the command.
#[tokio::test(start_paused = true)]
async fn a_lost_answer_is_followed_by_the_same_command() {
    let fake = Fake::with_cluster();
    fake.lose_answers("SendCommand", 2);
    assert!(run(&fake, &Script::new("x", "true")).await.unwrap().success());
    let sent = fake.calls("SendCommand");
    let ids: Vec<_> = sent.iter().map(|c| unwrap(&c.fields["Parameters.commands.1"]).unwrap().0).collect();
    assert!(ids.len() == 3 && ids.iter().all(|id| *id == ids[0]), "{ids:?}");
    run(&fake, &Script::new("x", "true")).await.unwrap();
    let next = unwrap(&fake.calls("SendCommand")[3].fields["Parameters.commands.1"]).unwrap().0;
    assert_ne!(next, ids[0], "another script has another id");

    // One attempt may have arrived, so a refusal later does not prove that nothing ran.
    for code in ["AccessDeniedException", "InvalidInstanceId"] {
        let fake = Fake::with_cluster();
        fake.lose_answers("SendCommand", 1);
        fake.fail("SendCommand", 100, code);
        assert_eq!(failure(run(&fake, &Script::new("x", "true")).await).0, "outcome unknown", "{code}");
        assert_eq!(fake.calls("SendCommand").len(), 2);
    }
}

/// Nobody knows whether SSM got the command.
#[tokio::test(start_paused = true)]
async fn a_command_without_an_answer_may_have_been_sent() {
    let script = Script::new("x", "true");
    let fake = Fake::with_cluster();
    fake.lose_answers("SendCommand", 100);
    assert_eq!(failure(run(&fake, &script).await).0, "outcome unknown");
    let fake = Fake::with_cluster();
    fake.fail("SendCommand", 100, "InternalServerError");
    let (status, text) = failure(run(&fake, &script).await);
    assert!(status == "outcome unknown" && text.contains("InternalServerError"), "{status}: {text}");

    let node = fake.node("ch-1a").await;
    let silent = fake.config().into_builder().http_client(NeverClient::new()).build();
    // Without a recording, every connection breaks.
    let broken = fake.config().into_builder().http_client(StaticReplayClient::new(vec![])).build();
    for (config, why) in [(silent, "timeout"), (broken, "cannot be reached")] {
        // No fake counts the calls here.
        let aws = Aws::new(&config, None);
        let result = tokio::time::timeout(Duration::from_secs(600), aws.run(&node, &script)).await;
        let (status, text) = failure(result.expect("it gives up by itself"));
        assert!(status == "outcome unknown" && text.contains(why), "{status}: {text}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_command_that_gives_no_answer_is_cancelled() {
    let fake = says("InProgress", "InProgress", -1, "");
    let started = tokio::time::Instant::now();
    let (status, _) = failure(run(&fake, &Script::new("x", "true").with_timeout(Duration::from_secs(10))).await);
    assert_eq!(status, "outcome unknown");
    let cancelled = fake.calls("CancelCommand");
    assert!(cancelled.len() == 1 && cancelled[0].fields.contains_key("InstanceIds.1"), "{cancelled:?}");
    assert!(started.elapsed() < Duration::from_secs(150), "{:?}", started.elapsed());
}

#[tokio::test(start_paused = true)]
async fn output_that_cannot_be_fetched_is_marked() {
    let fake = Fake::with_cluster();
    fake.lock().shell = Shell::plays(|_, _| (7, vec![b'x'; 20_000], String::new()));
    let output = run(&fake, &Script::new("x", "true")).await.unwrap();
    assert!(output.truncated && output.status == 7 && output.stdout.len() == 13_500, "{}", output.stdout.len());
    fake.lock().calls.clear();
    // Too long to be worth it.
    fake.lock().shell = Shell::plays(|_, _| (0, vec![b'x'; 2_000_000], String::new()));
    assert!(run(&fake, &Script::new("x", "true")).await.unwrap().truncated);
    assert_eq!(fake.calls("SendCommand").len(), 1);
    // Both outputs count.
    fake.lock().shell = Shell::plays(|_, _| (0, vec![b'x'; 600_000], "x".repeat(600_000)));
    assert!(run(&fake, &Script::new("x", "true")).await.unwrap().truncated);
    assert_eq!(fake.calls("SendCommand").len(), 2);
}

/// Everything that AWS got to see, in every form that this crate uses.
fn history(fake: &Fake) -> String {
    let mut seen = String::new();
    for call in &fake.lock().calls {
        seen += &call.body;
        for word in call.fields.values().flat_map(|v| v.split_whitespace()) {
            seen += word;
            let inner = BASE64_STANDARD.decode(word).unwrap_or_default();
            seen += &String::from_utf8_lossy(&inner);
            for word in String::from_utf8_lossy(&inner).split_whitespace() {
                seen += &String::from_utf8_lossy(&BASE64_STANDARD.decode(word).unwrap_or_default());
            }
        }
    }
    seen
}

/// What a node reads in the data of a script that writes a file.
pub fn opened(key: &NodeKey, script: &str, data: &[u8]) -> Vec<u8> {
    let ours = script.split_once("printf %s ").and_then(|(_, rest)| rest.split(' ').next()).expect("our public key");
    key.open(&BASE64_STANDARD.decode(ours).expect("base64"), data)
}

/// SSM keeps the commands for 30 days. All that a reader finds there is two public keys and a text
/// that only the node can open.
#[tokio::test(start_paused = true)]
async fn the_contents_of_a_file_are_not_in_the_command_history() {
    let fake = Fake::with_cluster();
    let key = NodeKey::new();
    let public = BASE64_STANDARD.encode(&key.public);
    let written = Arc::new(Mutex::new(None));
    let store = written.clone();
    fake.lock().shell = Shell::plays(move |script, data| {
        if script.contains("genpkey") {
            return (0, public.clone().into(), String::new());
        }
        *store.lock().unwrap() = Some((script.to_owned(), opened(&key, script, &data)));
        (0, vec![], String::new())
    });
    let node = fake.node("ch-1a").await;
    let contents = format!("<password>{PASSWORD}</password>");
    fake.aws().put_file(&node, "/etc/x y.xml", contents.as_bytes(), 0o640, "root:clickhouse").await.unwrap();

    let (script, opened) = written.lock().unwrap().take().expect("a file was written");
    assert_eq!(opened, contents.as_bytes(), "the node can open it");
    for part in ["path='/etc/x y.xml'", "chown -- 'root:clickhouse'", "chmod 640"] {
        assert!(script.contains(part), "{part} is not in {script}");
    }
    let seen = history(&fake);
    assert!(seen.contains("/etc/x y.xml") || seen.contains("genpkey"), "the search looks inside the commands");
    assert!(!seen.contains("horse") && !seen.contains(&BASE64_STANDARD.encode(contents.as_bytes())), "{seen}");
}

#[tokio::test(start_paused = true)]
async fn a_file_that_was_not_written_is_an_error() {
    let fake = Fake::with_cluster();
    fake.lock().shell = Shell::plays(|_, _| (1, vec![], "the openssl command is missing on this node".into()));
    let node = fake.node("ch-1a").await;
    let put = async |path: &str| fake.aws().put_file(&node, path, PASSWORD.as_bytes(), 0o600, "root:root").await;
    let text = super::error(put("/etc/x").await);
    assert!(text.contains("openssl") && !text.contains("horse"), "{text}");
    fake.lock().calls.clear();
    for path in ["etc/x", "/etc/", "/etc/a\nb"] {
        assert!(put(path).await.is_err(), "{path:?}");
    }
    assert!(fake.calls("SendCommand").is_empty());
}

/// What the contract suite cannot ask for, because it is about SSM.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_wrapper_works_in_a_real_shell() {
    on_every_image(wrapper_works).await;
}

async fn wrapper_works(image: &str) {
    let container = Container::start(image);
    let fake = Fake::with_cluster();
    fake.lock().shell = Shell::Docker(container.name.clone());

    // Longer than one answer of SSM can be, with bytes that are not text.
    let script = Script::new("x", "head -c 60000 /dev/zero | tr '\\0' x; printf '\\377end'; seq 1 3000 >&2; exit 5");
    let output = run(&fake, &script).await.unwrap();
    assert!(!output.truncated && output.status == 5);
    assert_eq!(output.stdout, format!("{}\u{fffd}end", "x".repeat(60_000)));
    assert!(output.stderr.starts_with("1\n2\n") && output.stderr.ends_with("\n3000\n"));

    let umask = run(&fake, &Script::new("x", "umask; pwd; echo \"$0\" | grep -c ops")).await.unwrap().stdout;
    assert_eq!(umask, "0022\n/\n1\n", "files that a script makes are readable, as they are without the wrapper");

    // The statuses that SSM would act on.
    for status in [137, 168, 169, 194] {
        assert_eq!(run(&fake, &Script::new("x", format!("exit {status}"))).await.unwrap().status, status);
    }
    assert_eq!(run(&fake, &Script::new("x", "kill -9 $$")).await.unwrap().status, 137);
    // SSM would wait for a process that still has the output open.
    let started = std::time::Instant::now();
    assert!(run(&fake, &Script::new("x", "sleep 60 &")).await.unwrap().success());
    assert!(started.elapsed() < Duration::from_secs(20), "{:?}", started.elapsed());
    let slow = run(&fake, &Script::new("x", "sleep 60").with_timeout(Duration::from_secs(1))).await;
    assert!(matches!(slow, Err(Error::Timeout { .. })), "{slow:?}");

    // Three copies of one command: one run, and the same answer for all.
    fake.lose_answers("SendCommand", 2);
    let once = Script::new("x", "echo ran >>/tmp/runs; sleep 1; wc -l </tmp/runs");
    assert_eq!(run(&fake, &once).await.unwrap().stdout.trim(), "1");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(container.sh("wc -l </tmp/runs").trim(), "1");

    // A script that was damaged on its way must not run at all: here, four letters of it are gone.
    let script = "touch /tmp/ran; echo this is the end of the script";
    let wrapped = frame::wrap(uuid::Uuid::new_v4(), script, b"", Duration::from_secs(5)).unwrap();
    let damaged = wrapped.replacen(&BASE64_STANDARD.encode(script.as_bytes())[60..], "", 1);
    assert_ne!(damaged, wrapped);
    let seen = container.sh(&format!("bash -c {} 2>&1; echo $?; ls /tmp/ran 2>&1; true", frame::quote(&damaged)));
    assert!(seen.contains("\n90\n") && seen.contains("No such file"), "{seen}");
    let seen = container.sh(&format!("bash -c {} | head -1; ls /tmp/ran", frame::quote(&wrapped)));
    assert!(seen.contains(" 0 30 0 yes\n/tmp/ran"), "whole, it does run: {seen}");

    // A file with a password leaves nothing else behind on the node.
    let node = fake.node("ch-1a").await;
    let contents = format!("password={PASSWORD}\n");
    fake.aws().put_file(&node, "/etc/new folder/users.conf", contents.as_bytes(), 0o600, "daemon:root").await.unwrap();
    assert_eq!(container.sh("cat '/etc/new folder/users.conf'"), contents);
    let found = container
        .sh("grep -rl 'horse battery' /etc /var /run /tmp /root 2>/dev/null; ls /run | grep -c keephouse; true");
    assert_eq!(found, "/etc/new folder/users.conf\n0\n");
    assert_eq!(
        container.sh("stat -c '%a %U:%G' '/etc/new folder/users.conf' '/etc/new folder'"),
        "600 daemon:root\n755 root:root\n"
    );
    let seen = history(&fake);
    assert!(!seen.contains("horse") && !seen.contains(&BASE64_STANDARD.encode(contents.as_bytes())));

    // One damaged byte, and the old file stays.
    let id = uuid::Uuid::new_v4();
    let key = fake.aws().run_script(&node, &seal::key_script(id)).await.unwrap().stdout;
    let mut sealed = seal::seal(&BASE64_STANDARD.decode(key.trim()).unwrap(), b"password=x\n").unwrap();
    *sealed.contents.last_mut().unwrap() ^= 1;
    let script = seal::open_script(id, &sealed, "/etc/new folder/users.conf", 0o600, "root:root");
    let damaged = fake.aws().run_with(&node, &script, &sealed.contents).await.unwrap();
    assert!(damaged.status == 1 && damaged.stderr.contains("arrived damaged"), "{damaged:?}");
    assert_eq!(
        container.sh("cat /etc/new\\ folder/*; ls -A '/etc/new folder' /run | grep -c keephouse; true"),
        format!("{contents}0\n")
    );
}

/// The wrapper keeps its files on the root disk of a database server.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_wrapper_copes_with_a_full_disk_and_cleans_up() {
    on_every_image(wrapper_copes).await;
}

async fn wrapper_copes(image: &str) {
    // Smaller than the longest output that is fetched.
    let container = Container::with(image, &["--tmpfs", "/var/lib/keephouse:size=600k,nr_inodes=60"]);
    let fake = Fake::with_cluster();
    fake.lock().shell = Shell::Docker(container.name.clone());
    let kept = || container.sh("du -sk /var/lib/keephouse | cut -f1").trim().parse::<u32>().unwrap();

    // It ends by itself, and its status counts. What it printed is not whole.
    let output = run(&fake, &Script::new("x", "head -c 5000000 /dev/zero | tr '\\0' x; exit 7")).await.unwrap();
    assert!(output.status == 7 && output.truncated && output.stdout.starts_with("xxx"), "{output:?}");
    assert!(kept() < 100, "{} KB are left behind", kept());
    let fill = "head -c 5000000 /dev/zero >/var/lib/keephouse/junk; exit 3";
    let output = run(&fake, &Script::new("x", fill)).await.unwrap();
    assert!(output.status == 3 && output.truncated, "{output:?}");
    let (status, text) = failure(run(&fake, &Script::new("x", "touch /tmp/ran")).await);
    assert!(status == "not sent" && text.contains("is the disk full?"), "{status}: {text}");
    container.sh("! [ -e /tmp/ran ] && rm /var/lib/keephouse/junk");
    // Room for data, but not for one more file.
    container.sh("cd /var/lib/keephouse; i=0; while touch junk$i 2>/dev/null; do i=$((i+1)); done");
    let (status, text) = failure(run(&fake, &Script::new("x", "touch /tmp/ran")).await);
    assert!(status == "not sent" && text.contains("cannot create"), "{status}: {text}");
    container.sh("! [ -e /tmp/ran ] && rm /var/lib/keephouse/junk*");
    let output = run(&fake, &Script::new("x", "echo fine")).await.unwrap();
    assert!(output.stdout == "fine\n" && !output.truncated, "{output:?}");

    // Older scripts. The one without a result may still run.
    container.sh(
        "cd /var/lib/keephouse/ops; rm -rf *; mkdir done-new done-old open-new open-old; touch done-{new,old}/result
         touch -d '50 minutes ago' done-new/result; touch -d '70 minutes ago' done-old/result
         touch -d '49 hours ago' done-* open-new; touch -d '73 hours ago' open-old",
    );
    run(&fake, &Script::new("x", "true")).await.unwrap();
    assert_eq!(container.sh("cd /var/lib/keephouse/ops; ls -d done-* open-*"), "done-new\nopen-new\n");

    // Nobody fetches 3 MB, so they do not stay.
    let container = Container::start(image);
    fake.lock().shell = Shell::Docker(container.name.clone());
    let output = run(&fake, &Script::new("x", "head -c 3000000 /dev/zero | tr '\\0' x")).await.unwrap();
    assert!(output.truncated && output.status == 0 && output.stdout.len() == 13_500, "{}", output.stdout.len());
    let kept = container.sh("du -sk /var/lib/keephouse | cut -f1");
    assert!(kept.trim().parse::<u32>().unwrap() < 100, "{kept} KB are left behind");
}
