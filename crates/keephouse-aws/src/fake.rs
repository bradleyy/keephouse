//! A small AWS for the tests. It speaks the wire format, so the real SDK is part of every test:
//! what counts is the requests that leave the process and the answers that come in.
//!
//! It is as unpleasant as the real one: lists come in pages of two, new machines are unknown for a
//! while, and changes take time. Time is tokio's clock, which the tests pause. Then a wait that never ends would
//! never end in the test either, so the fake stops answering after a number of calls that no test needs.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_ec2::config::http::HttpResponse;
use aws_sdk_ec2::config::{Credentials, SharedCredentialsProvider};
use aws_smithy_http_client::test_util::infallible_client_fn;
use keephouse_core::cloud::Cloud as _;
use keephouse_core::{ClusterName, Node, NodeId};
use serde_json::Value;
use tokio::time::Instant;

use crate::{Aws, client};

mod ec2;
mod node;
mod others;

pub use ec2::{Disk, Machine};
pub use node::{Shell, unwrap};
pub use others::{Group, Target};

pub const CLUSTER: &str = "prod";
/// How many entries one page has.
const PAGE: usize = 2;
/// How many calls one fake answers. The longest test makes about a tenth of this.
const PATIENCE: usize = 5_000;

pub type Fields = BTreeMap<String, String>;

#[derive(Clone, Debug)]
pub struct Call {
    /// `ec2`, or whatever else the host name begins with.
    pub service: String,
    /// `RunInstances`, or for Route 53 the method and the path.
    pub action: String,
    /// The parameters by their names on the wire. JSON is flattened to `Parameters.commands.1`.
    pub fields: Fields,
    pub body: String,
}

impl Call {
    fn get(&self, key: &str) -> Option<&str> {
        self.fields.get(key).map(String::as_str)
    }

    fn need(&self, key: &str) -> &str {
        self.get(key).unwrap_or_else(|| panic!("{} was sent without {key}: {:?}", self.action, self.fields))
    }

    /// The values of a list such as `InstanceId.1`, `InstanceId.2`.
    fn list(&self, key: &str) -> Vec<&str> {
        (1..).map_while(|n| self.get(&format!("{key}.{n}"))).collect()
    }

    /// The pairs of a list of tags or filters.
    fn pairs(&self, list: &str, key: &str, value: &str) -> Vec<(&str, &str)> {
        let nth = |n: i32| Some((self.get(&format!("{list}.{n}.{key}"))?, self.need(&format!("{list}.{n}.{value}"))));
        (1..).map_while(nth).collect()
    }
}

/// Something that goes wrong with the next calls.
struct Fault {
    action: String,
    times: usize,
    wrong: Wrong,
    when: Box<When>,
}

type When = dyn Fn(&State, &Call) -> bool + Send;

#[derive(Clone)]
enum Wrong {
    /// AWS refuses with this error code.
    Code(String),
    /// The call works, and only its answer is lost.
    Lost,
    /// Status and body of an answer from somewhere else.
    Answer(u16, String),
}

pub enum Answer {
    Good(String),
    /// Error code and message.
    Bad(&'static str, String),
}

pub fn bad(code: &'static str, message: impl Into<String>) -> Answer {
    Answer::Bad(code, message.into())
}

#[derive(Default)]
pub struct State {
    pub calls: Vec<Call>,
    /// Unlike `calls`, no test clears this.
    answered: usize,
    born: Option<Instant>,
    faults: Vec<Fault>,
    /// How many seconds it takes to attach or detach a disk, when not 5.
    pub disk_moves_for: Option<u64>,
    /// For how many of these seconds the disk still looks as it did before.
    pub disk_moves_unseen_for: u64,
    /// How many seconds protection still holds after it was turned off.
    pub protects_for: u64,
    /// How many seconds a machine still looks as if it ran after it was terminated.
    pub terminates_unseen_for: u64,
    pub machines: BTreeMap<String, Machine>,
    pub disks: BTreeMap<String, Disk>,
    /// A new machine is unknown to other calls for this long.
    pub hidden_for: Duration,
    /// Why machines die while they start.
    pub launch_fails: Option<(&'static str, &'static str)>,
    pub groups: Vec<Group>,
    /// Zone id and name.
    pub zones: Vec<(&'static str, &'static str)>,
    /// Name with a dot at the end, type, time to live, and everything after that in the record.
    pub records: Vec<(String, String, String)>,
    /// Name to type and value.
    pub parameters: BTreeMap<&'static str, (&'static str, &'static str)>,
    pub secrets: BTreeMap<&'static str, Value>,
    pub shell: Shell,
    commands: BTreeMap<String, node::Command>,
    ids: u32,
}

#[derive(Clone, Default)]
pub struct Fake(Arc<Mutex<State>>);

impl Fake {
    pub fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("no test panics while it holds the fake")
    }

    pub fn config(&self) -> SdkConfig {
        let state = self.0.clone();
        let http = infallible_client_fn(move |request| {
            let body = String::from_utf8(request.body().bytes().unwrap_or_default().to_vec()).expect("a text body");
            let target = request.headers().get("x-amz-target").and_then(|t| t.to_str().ok());
            let service = request.uri().host().and_then(|host| host.split('.').next()).unwrap_or_default();
            let call = read(service, request.method().as_str(), &request.uri().to_string(), target, body);
            let (status, body) = state.lock().expect("the fake did not panic before").answer(call);
            let mut response = HttpResponse::new(status.try_into().expect("a status"), body.into());
            response.headers_mut().insert("x-amzn-requestid", "fake");
            response.try_into_http1x().expect("a response")
        });
        SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("eu-west-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new("AKIDFAKE", "x", None, None, "fake")))
            .http_client(http)
            .retry_config(client::retries())
            .timeout_config(client::timeouts())
            .build()
    }

    /// A client of this AWS that manages the names in `prod.internal`.
    pub fn aws(&self) -> Aws {
        Aws::new(&self.config(), Some("prod.internal"))
    }

    /// An AWS with one cluster that has a load balancer and a DNS zone.
    pub fn with_cluster() -> Self {
        let fake = Self::default();
        let mut state = fake.lock();
        state.hidden_for = Duration::from_secs(3);
        state.machine("ch-1a", &[("keephouse:shard", "1"), ("keephouse:replica", "a"), ("keephouse:keeper-id", "1")]);
        state.machine("ch-1b", &[("keephouse:shard", "1"), ("keephouse:replica", "b"), ("keephouse:keeper-id", "2")]);
        let native = Group { port: "9000", ..Group::new("native", "ip", true) };
        state.groups = vec![Group::new("http", "instance", true), native];
        state.zones = vec![("Z1", "prod.internal.")];
        drop(state);
        fake
    }

    /// The machine with this name. Unlike `lock()`, this and [`Fake::disk`] hold no lock afterwards.
    pub fn id(&self, name: &str) -> NodeId {
        NodeId::new(self.lock().named(name))
    }

    /// The disk of a machine at this device.
    pub fn disk(&self, name: &str, device: &str) -> String {
        self.lock().disk_of(name, device).0
    }

    /// The node of a machine with this name.
    pub async fn node(&self, name: &str) -> Node {
        let topology = self.aws().topology(&ClusterName::new(CLUSTER)).await.expect("a topology");
        topology.find(name).cloned().unwrap_or_else(|| panic!("no node {name}"))
    }

    /// Let the next calls of this action fail.
    pub fn fail(&self, action: &str, times: usize, code: &str) {
        self.fail_when(action, times, code, |_, _| true);
    }

    /// Let the next calls of this action fail that `when` is true of. It sees what happened before.
    pub fn fail_when(
        &self,
        action: &str,
        times: usize,
        code: &str,
        when: impl Fn(&State, &Call) -> bool + Send + 'static,
    ) {
        self.go_wrong(action, times, Wrong::Code(code.into()), Box::new(when));
    }

    /// Give this answer to the next calls of this action, in place of one from AWS.
    pub fn answer(&self, action: &str, times: usize, status: u16, body: &str) {
        self.go_wrong(action, times, Wrong::Answer(status, body.into()), Box::new(|_, _| true));
    }

    fn go_wrong(&self, action: &str, times: usize, wrong: Wrong, when: Box<When>) {
        self.lock().faults.push(Fault { action: action.into(), times, wrong, when });
    }

    /// Let the next calls of this action work, and lose their answers.
    pub fn lose_answers(&self, action: &str, times: usize) {
        self.go_wrong(action, times, Wrong::Lost, Box::new(|_, _| true));
    }

    pub fn calls(&self, action: &str) -> Vec<Call> {
        self.lock().calls.iter().filter(|c| c.action == action).cloned().collect()
    }

    /// Everything that was sent and that changes something, in order.
    pub fn changes(&self) -> Vec<String> {
        let reads = ["Describe", "Get", "List", "GET"];
        let state = self.lock();
        let actions = state.calls.iter().map(|c| c.action.clone());
        actions.filter(|a| !reads.iter().any(|read| a.starts_with(read))).collect()
    }
}

/// Take a request apart.
fn read(service: &str, method: &str, uri: &str, target: Option<&str>, body: String) -> Call {
    let service = service.to_owned();
    let mut fields = Fields::new();
    let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
    if let Some(target) = target {
        flatten("", &serde_json::from_str(&body).expect("a JSON body"), &mut fields);
        return Call { service, action: target.rsplit('.').next().unwrap_or_default().into(), fields, body };
    }
    let is_form = method == "POST" && body.contains("Action=");
    let form = if is_form { &body } else { query };
    fields.extend(url::form_urlencoded::parse(form.as_bytes()).into_owned());
    let action = fields.get("Action").cloned();
    let action = action.unwrap_or_else(|| format!("{method} {}", path.split_once("/2013-04-01").expect("a path").1));
    Call { service, action, fields, body }
}

fn flatten(name: &str, value: &Value, fields: &mut Fields) {
    let below = |key: String| if name.is_empty() { key } else { format!("{name}.{key}") };
    match value {
        Value::Object(map) => map.iter().for_each(|(key, v)| flatten(&below(key.clone()), v, fields)),
        Value::Array(list) => (1..).zip(list).for_each(|(n, v)| flatten(&below(n.to_string()), v, fields)),
        Value::String(text) => drop(fields.insert(name.into(), text.clone())),
        other => drop(fields.insert(name.into(), other.to_string())),
    }
}

impl State {
    pub fn forget_faults(&mut self) {
        self.faults.clear();
    }

    fn id(&mut self, kind: &str) -> String {
        self.ids += 1;
        format!("{kind}-{:017x}", self.ids)
    }

    /// The time of the first machine is `2026-01-02T03:04:05Z`.
    fn now(&mut self) -> jiff::Timestamp {
        let now = Instant::now();
        let since = now - *self.born.get_or_insert(now);
        "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().expect("a time") + since
    }

    /// Status and body.
    fn answer(&mut self, call: Call) -> (u16, String) {
        self.answered += 1;
        assert!(self.answered <= PATIENCE, "{} was sent after {PATIENCE} other calls: a wait has no end", call.action);
        let service = call.service.clone();
        self.calls.push(call.clone());
        self.pass_time();
        let next = self.faults.iter().position(|f| f.action == call.action && f.times > 0 && (f.when)(self, &call));
        let wrong = next.map(|n| {
            self.faults[n].times -= 1;
            self.faults[n].wrong.clone()
        });
        let answer = match &wrong {
            Some(Wrong::Code(code)) => {
                let status = match code.as_str() {
                    "HealthUnavailable" | "InternalServerError" => 500,
                    "ServiceUnavailable" => 503,
                    code if code.contains("Limit") => 503,
                    _ => 400,
                };
                return (status, error(&service, code, "a fault from the test"));
            }
            Some(Wrong::Answer(status, body)) => return (*status, body.clone()),
            Some(Wrong::Lost) | None => match service.as_str() {
                "ec2" => self.ec2(&call),
                "elasticloadbalancing" => self.elb(&call),
                "route53" => self.route53(&call),
                "ssm" => self.ssm(&call),
                "secretsmanager" => self.secret(&call),
                other => panic!("the fake has no service {other}"),
            },
        };
        match answer {
            _ if wrong.is_some() => (502, "<html>Bad Gateway</html>".into()),
            Answer::Good(body) => (200, body),
            Answer::Bad(code, message) => (400, error(&service, code, &message)),
        }
    }
}

fn error(service: &str, code: &str, message: &str) -> String {
    match service {
        "ec2" => format!(
            "<Response><Errors><Error><Code>{code}</Code><Message>{message}</Message></Error></Errors>\
             <RequestID>fake</RequestID></Response>"
        ),
        "ssm" | "secretsmanager" => serde_json::json!({ "__type": code, "message": message }).to_string(),
        _ => format!(
            "<ErrorResponse><Error><Type>Sender</Type><Code>{code}</Code><Message>{message}</Message></Error>\
             <RequestId>fake</RequestId></ErrorResponse>"
        ),
    }
}

/// One page of a list, and the token for the next.
fn page<T>(all: Vec<T>, token: Option<&str>) -> (Vec<T>, Option<String>) {
    let start = token.map_or(0, |t| t.strip_prefix("page-").and_then(|n| n.parse().ok()).expect("a token of ours"));
    let next = (start + PAGE < all.len()).then(|| format!("page-{}", start + PAGE));
    (all.into_iter().skip(start).take(PAGE).collect(), next)
}

fn xml(name: &str, value: impl std::fmt::Display) -> String {
    let value = value.to_string();
    // Nested elements are passed as they are.
    let value = if value.starts_with('<') { value } else { value.replace('&', "&amp;").replace('<', "&lt;") };
    format!("<{name}>{value}</{name}>")
}

fn xml_list(name: &str, item: &str, values: impl IntoIterator<Item = String>) -> String {
    xml(name, values.into_iter().map(|v| xml(item, v)).collect::<String>())
}

fn xml_tags(name: &str, item: &str, [key, value]: [&str; 2], tags: &Fields) -> String {
    xml_list(name, item, tags.iter().map(|(k, v)| xml(key, k) + &xml(value, v)))
}

fn xml_time(name: &str, at: jiff::Timestamp) -> String {
    xml(name, format!("{at:.3}"))
}

fn after(seconds: u64) -> Instant {
    Instant::now() + Duration::from_secs(seconds)
}
