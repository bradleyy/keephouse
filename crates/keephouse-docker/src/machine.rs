//! Making, starting and destroying the containers that stand for machines.

use std::time::Duration;

use keephouse_core::cloud::LaunchRequest;
use keephouse_core::identity::Identity;
use keephouse_core::{Error, Node, NodeId, Refusal, Result, tags};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use uuid::Uuid;

use crate::command::{Finished, POLL, USUAL, failure, has_lost_its_disk, is_refused, remove, run};
use crate::container::{
    BASE, Container, DATA, HostConfig, NAMES, REQUEST, RESERVED, SEEN, SLOT, Seen, TAGS, TOKEN, Tags, list, one, other,
};
use crate::{disk, engine, image, notes};

/// systemd is up after half a second. A busy computer takes longer.
pub(crate) const BOOT: Duration = Duration::from_secs(180);

/// Where the first boot finds the user data.
const BOOT_FILES: &str = "/var/lib/kh-local/boot";

pub(crate) struct NewContainer<'a> {
    pub base: &'a str,
    /// What comes after `base` in the container's name.
    pub name: &'a str,
    pub token: &'a str,
    pub image: &'a str,
    pub limits: HostConfig,
    pub tags: Tags,
    /// Whether the name in [`tags::HOST`] leads to it from the start.
    pub named: bool,
    pub disk: NewDisk,
    /// One more label that is not a tag.
    pub label: (&'a str, &'a str),
    pub user_data: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NewDisk {
    Network,
    Local,
    None,
}

pub(crate) async fn find(base: &str, token: &str) -> Result<Option<Container>> {
    Ok(list(&format!("{TOKEN}={token}")).await?.into_iter().find(|c| c.base() == base))
}

/// Make a machine like another one, or find the one that this request made before. It boots on its own.
pub(crate) async fn launch(request: &LaunchRequest) -> Result<Node> {
    if request.idempotency_token.is_empty() {
        return Err(Error::Config("a launch needs an idempotency token".into()));
    }
    let token = digest(&[&request.idempotency_token]);
    let mark = fingerprint(request)?;
    if let Some(node) = launched(&token, &mark, request).await? {
        return Ok(node);
    }
    let like = one(&request.like).await?;
    let image = request.image.as_deref().unwrap_or(&like.config.image);
    image::check(image).await?;
    let tags = new_tags(like.look().await?.tags, request);
    // Nobody could read the topology with such a node in it.
    let identity = Identity::read(&tags);
    let host =
        identity.map_err(|why| Error::Config(format!("the new node would be no node: {}", why.join("; "))))?.host;
    check_host(&host)?;
    let container = make(NewContainer {
        base: like.base(),
        // Only the token, because Docker gives a name out once: that is what makes two launches at
        // the same time end in one machine, whatever else they ask for.
        name: &token[..12],
        token: &token,
        image,
        limits: like.host_config,
        tags,
        // A name that leads to another node stays there until `point_name` moves it.
        named: !neighbours(like.base()).await?.iter().any(|(_, seen)| seen.names().contains(&host)),
        disk: match (like.slot(), request.new_data_disk) {
            (None, _) => NewDisk::Local,
            (Some(_), true) => NewDisk::Network,
            (Some(_), false) => NewDisk::None,
        },
        label: (REQUEST, &mark),
        user_data: &request.user_data,
    })
    .await?;
    same_request(&container.config.labels, &mark, request, &container.id)?;
    boot(&container).await
}

/// The machine that this token made, also when it is terminated.
async fn launched(token: &str, mark: &str, request: &LaunchRequest) -> Result<Option<Node>> {
    let label = format!("{TOKEN}={token}");
    if let Some(made) = list(&label).await?.iter().find(|c| c.config.labels.contains_key(REQUEST)) {
        same_request(&made.config.labels, mark, request, &made.id)?;
        return boot(made).await.map(Some);
    }
    let Some(note) = notes::read(&label).await?.pop() else { return Ok(None) };
    same_request(&note.labels, mark, request, note.node.id.as_str())?;
    Ok(Some(note.node))
}

fn same_request(labels: &Tags, mark: &str, request: &LaunchRequest, id: &str) -> Result<()> {
    if labels.get(REQUEST).is_some_and(|label| label == mark) {
        return Ok(());
    }
    Err(Error::Config(format!(
        "launch token {} was used for container {id} with other settings. Start the operation again under a new id",
        request.idempotency_token
    )))
}

/// Of the request only. What is copied from the other node may change between two tries. The user data
/// can hold secrets, and the token in front of it keeps anybody from trying out guesses on the label.
fn fingerprint(request: &LaunchRequest) -> Result<String> {
    let LaunchRequest { like, name, tags, user_data, new_data_disk, image, idempotency_token } = request;
    let whole = serde_json::to_string(&(idempotency_token, like, name, tags, user_data, new_data_disk, image));
    Ok(digest(&[&whole.map_err(other)?]))
}

/// The tags of the new node: those of the old one, then those of the request.
fn new_tags(mut tags: Tags, request: &LaunchRequest) -> Tags {
    // The marks of an operation belong to the old node.
    tags.retain(|key, _| !key.starts_with(RESERVED) && !key.starts_with(tags::OP_PREFIX));
    tags.insert(tags::NAME.into(), request.name.clone());
    tags.extend(request.tags.clone());
    let roles = tags.get(tags::ROLES).cloned().unwrap_or_default();
    // A Keeper-only copy of a server must not claim the server's shard, and the other way round.
    for (role, keys) in [("server", &[tags::SHARD, tags::REPLICA][..]), ("keeper", &[tags::KEEPER_ID])] {
        if !roles.split('+').any(|r| r == role) {
            tags.retain(|key, _| !keys.contains(&key.as_str()) || request.tags.contains_key(key));
        }
    }
    tags
}

/// Names end up in configuration files, in scripts and in Docker's name server.
pub(crate) fn check_host(host: &str) -> Result<()> {
    let fits = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    if host.starts_with(|c: char| c.is_ascii_alphanumeric()) && host.chars().all(fits) {
        return Ok(());
    }
    Err(Error::Config(format!("{host:?} is not a host name: use letters, digits, `.`, `_` and `-`")))
}

/// Make a node's container, or find the one that a simultaneous call with the same name made.
pub(crate) async fn make(mut new: NewContainer<'_>) -> Result<Container> {
    if let Some(key) = new.tags.keys().find(|k| k.starts_with(RESERVED)) {
        return Err(Refusal::new("reserved-tag", format!("the tag {key} belongs to keephouse-docker")).into());
    }
    let host = new.tags.get(tags::HOST).filter(|_| new.named).cloned();
    new.tags.insert(NAMES.into(), host.clone().unwrap_or_default());
    let name = format!("{}-{}", new.base, new.name);
    // Never used before, so no node starts with files that an interrupted removal left behind.
    let slot = format!("{name}-{}", &Uuid::new_v4().simple().to_string()[..8]);
    let container = match prepare(&new, &slot).await {
        Ok(()) => {
            let made = create(&new, &name, host.as_deref(), &slot).await;
            let will_not_be = made.as_ref().is_ok_and(|made| is_refused(&made.stderr));
            match made_by(&new, &name, made).await {
                Ok(container) if container.folders() == Some(&slot) => return Ok(container),
                // It can still come to be, and would have this slot. `SWEEP` takes the user data later if it does not.
                Err(error) if !will_not_be => return Err(error),
                found => found,
            }
        }
        Err(error) => Err(error),
    };
    // What was prepared here belongs to nobody. A container that was found has its own.
    let tidied = disk::discard(new.base, new.image, &slot, Some(&disk::disk_volume(&slot))).await;
    let container = container?;
    tidied.map(|()| container)
}

/// Prepare the disk and the slot.
async fn prepare(new: &NewContainer<'_>, slot: &str) -> Result<()> {
    let own_disk = match new.disk {
        NewDisk::Network => Some(disk::new_network(new.base, slot).await?),
        NewDisk::Local => {
            disk::new_local(new.base, slot).await?;
            None
        }
        NewDisk::None => None,
    };
    disk::prepare(new.base, new.image, slot, own_disk.as_deref(), new.user_data).await
}

/// Ask Docker for the container.
async fn create(new: &NewContainer<'_>, name: &str, host: Option<&str>, slot: &str) -> Result<Finished> {
    let tags = serde_json::to_string(&new.tags).map_err(other)?;
    let labels = [
        format!("{BASE}={}", new.base),
        format!("{TOKEN}={}", new.token),
        format!("{TAGS}={tags}"),
        format!("{SLOT}={slot}"),
        format!("{}={}", new.label.0, new.label.1),
    ];
    let memory = new.limits.memory.to_string();
    let cpus = format!("{:.3}", new.limits.nano_cpus as f64 / 1e9);
    let slots = disk::slots_volume(new.base);
    let mut mounts =
        vec![format!("type=volume,source={slots},target={BOOT_FILES},volume-nocopy,volume-subpath=boot/{slot}")];
    if new.disk == NewDisk::Local {
        mounts.push(format!("type=volume,source={},target={DATA},volume-nocopy", disk::disk_volume(slot)));
    } else {
        mounts.push(format!("type=volume,source={slots},target={DATA},volume-nocopy,volume-subpath=links/{slot}"));
        mounts.push(format!("type=volume,source={slots},target={SEEN}/slot,readonly,volume-subpath=nodes/{slot}"));
    }
    // The host name is the container's own name, which leads to it in any case. Docker would also resolve
    // any other one, and then the name of the node could never move to another machine.
    let mut args = vec!["create", "--pull", "never", "--name", name, "--hostname", name, "--network", new.base];
    if let Some(host) = host {
        args.extend(["--network-alias", host]);
    }
    args.extend(["--memory", &memory, "--memory-swap", &memory, "--cpus", &cpus]);
    // What systemd needs to run without `--privileged`. With a terminal, `docker logs` shows the boot.
    args.extend(engine::own_cgroups().await?);
    args.push("--tty");
    args.extend(["--tmpfs", "/run", "--tmpfs", "/run/lock"]);
    // On a real machine root can see the limits and open files of the server, and `kh doctor` looks at them.
    args.extend(["--cap-add", "SYS_PTRACE"]);
    // Docker's own filter refuses `unshare` even to `docker exec --privileged`, and the trial of a new version needs it.
    args.extend(["--security-opt", "seccomp=unconfined"]);
    // Room for a clean shutdown before Docker pulls the plug.
    args.extend(["--stop-timeout", "120", "--publish", "127.0.0.1::8123", "--publish", "127.0.0.1::9000"]);
    for mount in &mounts {
        args.extend(["--mount", mount]);
    }
    for label in &labels {
        args.extend(["--label", label]);
    }
    args.push(new.image);
    run(&args, None, USUAL).await
}

/// The container that `docker create` made, or that stood in its way. Without a clear answer from Docker it is there or
/// not, so this looks.
async fn made_by(new: &NewContainer<'_>, name: &str, made: Result<Finished>) -> Result<Container> {
    let is_final = |made: &Finished| made.ok || is_refused(&made.stderr) && !made.stderr.contains("already in use");
    // Docker reserves the name a moment before it lists the container.
    let patience = if made.as_ref().is_ok_and(is_final) { Duration::ZERO } else { Duration::from_secs(10) };
    let deadline = Instant::now() + patience;
    loop {
        if let Some(container) = find(new.base, new.token).await? {
            return Ok(container);
        }
        if Instant::now() >= deadline {
            return Err(failure(&["create"], format!("{name}: {}", made?.stderr)));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Start a container that [`make`] made, unless that was done before. So a launch that was interrupted
/// anywhere is continued by repeating it.
async fn boot(container: &Container) -> Result<Node> {
    // A machine that ran before and was stopped stays stopped.
    if waits_for_start(container) {
        switch_on(container).await?;
    }
    node(&NodeId::new(&container.id)).await
}

async fn switch_on(container: &Container) -> Result<()> {
    let args = ["start", &container.id];
    let started = run(&args, None, USUAL).await?;
    if started.ok {
        return Ok(());
    }
    let mut why = format!("{}: {}", container.config.hostname, started.stderr);
    if has_lost_its_disk(&started.stderr) {
        why += &format!(". Its disk is gone, so it cannot start again: {}", container.removal());
    }
    Err(failure(&args, why))
}

/// Whether the launch of a machine ended before the machine ever ran. It has all it needs.
pub(crate) fn waits_for_start(container: &Container) -> bool {
    container.state.status == "created" || never_booted(container)
}

pub(crate) async fn node(id: &NodeId) -> Result<Node> {
    let container = one(id).await?;
    let mut node = container.node(&container.look().await?)?;
    disk::describe(std::slice::from_mut(&mut node)).await?;
    Ok(node)
}

/// The nodes in the same network, whatever cluster their tags name.
pub(crate) async fn neighbours(base: &str) -> Result<Vec<(Container, Seen)>> {
    let containers = list(&format!("{BASE}={base}")).await?.into_iter().map(|container| async {
        match container.look().await {
            Ok(seen) => Ok(Some((container, seen))),
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    });
    Ok(futures_util::future::try_join_all(containers).await?.into_iter().flatten().collect())
}

/// systemd gives up with this status before it starts anything.
fn never_booted(container: &Container) -> bool {
    container.state.status == "exited" && container.state.exit_code == 255
}

/// Start the machine, unless it runs, and wait until it takes commands.
pub(crate) async fn start(container: &Container) -> Result<()> {
    switch_on(container).await?;
    wait_up(&NodeId::new(&container.id), BOOT).await
}

/// Wait until the machine takes commands. One that was launched comes up by itself, and one that was stopped
/// does not.
pub(crate) async fn wait_up(id: &NodeId, timeout: Duration) -> Result<()> {
    // `None` is further away than the clock can count.
    let deadline = Instant::now().checked_add(timeout);
    let mut hint = "";
    loop {
        let now = one(id).await?;
        let name = &now.config.hostname;
        // The second question is for whoever looks at it next: until then the machine would look as if it still starts.
        if now.running() && is_up(&now.id).await? && now.has_booted(&now.look().await?) {
            return Ok(());
        }
        if now.stopped() {
            let last = run(&["logs", "--tail", "5", &now.id], None, USUAL).await?;
            let last = String::from_utf8_lossy(&last.stdout).trim().to_owned();
            // Every systemd needs a few of them, and Linux gives all containers together 128. Others give
            // theirs back, so it is worth another try. Nothing else gets better by itself.
            if !(never_booted(&now) && last.contains("Too many open files")) {
                let what = format!("{name} is {} and takes no commands. Its log ends with: {last}", now.state.status);
                return Err(failure(&["start"], what));
            }
            hint = ". Its log says `Too many open files`: raise fs.inotify.max_user_instances where Docker runs";
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        if deadline.is_some_and(|at| Instant::now() >= at) {
            let what = format!("{name} to run and take commands{hint}");
            return Err(Error::Timeout { what, after: timeout });
        }
        // The one who launched it may have died before that. On EC2 the machine would come up all the same.
        if waits_for_start(&now) {
            switch_on(&now).await?;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// The machine has booted and says which disk it has.
pub(crate) async fn is_up(id: &str) -> Result<bool> {
    Ok(run(&["exec", id, "test", "-e", "/run/kh-local/up"], None, USUAL).await?.ok)
}

/// Destroy the machine `id`, which is `container`, and the disk that dies with it. `any_disk` also takes one
/// that would outlive it. Callers have checked that they may go.
pub(crate) async fn destroy(id: &NodeId, container: &Container, seen: &Seen, any_disk: bool) -> Result<()> {
    remove(&["rm", "--force"], &[id.as_str()]).await?;
    let Some(slot) = container.folders() else { return Ok(()) };
    let in_slot = seen.slot.as_ref().filter(|slot| any_disk || !slot.keep).and_then(|slot| slot.disk.as_deref());
    disk::discard(container.base(), &container.image, slot, container.local_disk().or(in_slot)).await
}

pub(crate) fn digest(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part);
    }
    hex::encode(hash.finalize())
}
