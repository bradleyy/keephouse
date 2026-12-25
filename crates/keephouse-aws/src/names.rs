//! Moving a node's host name to another machine, in Route 53.

use std::time::Duration;

use aws_sdk_ec2::error::ProvideErrorMetadata as _;
use aws_sdk_route53::error::BuildError;
use aws_sdk_route53::types::{
    Change, ChangeAction, ChangeBatch, ChangeStatus, ResourceRecord, ResourceRecordSet, RrType,
};
use keephouse_core::cloud::NameUpdate;
use keephouse_core::{Error, NodeId, NodeState, Result};

use crate::Aws;
use crate::client::{failed, no_machine};
use crate::machine::state;
use crate::wait::Wait;

/// For a name that has no record yet. An existing record keeps its own.
const TTL_SECONDS: i64 = 60;

/// Lower case and without the dot at the end, so that names compare.
fn plain(name: &str) -> String {
    name.trim_end_matches('.').to_ascii_lowercase()
}

impl Aws {
    /// Returns once Route 53's own servers agree. Resolvers may give out the old address until the
    /// record's time to live is over.
    pub(crate) async fn move_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        let instance = self.instance(id).await?;
        if state(&instance) == Some(NodeState::Terminated) {
            return Err(no_machine(id));
        }
        let Some(address) = instance.private_ip_address() else {
            return Err(Error::NotFound(format!("the private address of machine {id}")));
        };
        let host = plain(host);
        let Some(zone) = self.zone_of(&host).await? else { return Ok(NameUpdate::NotManaged) };

        let request = self.route53.list_resource_record_sets().hosted_zone_id(&zone).start_record_name(&host);
        let found = request.send().await.map_err(|e| failed(format!("ListResourceRecordSets for {host}"), &e))?;
        // Other records with this name, such as a mail record, do not get in the way.
        let addresses: Vec<_> = found
            .resource_record_sets()
            .iter()
            .filter(|r| plain(r.name()) == host && matches!(r.r#type(), RrType::A | RrType::Aaaa | RrType::Cname))
            .collect();
        let ttl = match addresses[..] {
            [] => TTL_SECONDS,
            [record]
                if *record.r#type() == RrType::A && record.set_identifier().is_none() && record.ttl().is_some() =>
            {
                if record.resource_records().iter().map(ResourceRecord::value).eq([address]) {
                    return Ok(NameUpdate::Updated);
                }
                record.ttl().unwrap_or(TTL_SECONDS)
            }
            _ => {
                tracing::warn!(
                    host,
                    zone,
                    "the DNS record is not a single plain A record, so it has to be moved by hand"
                );
                return Ok(NameUpdate::NotManaged);
            }
        };
        let change = point(&host, address, ttl).map_err(|e| Error::Other(Box::new(e)))?;
        let request = self.route53.change_resource_record_sets().hosted_zone_id(&zone).change_batch(change);
        let done =
            request.send().await.map_err(|e| failed(format!("ChangeResourceRecordSets {host} to {address}"), &e))?;
        let Some(change) = done.change_info().map(|c| c.id().to_owned()) else { return Ok(NameUpdate::Updated) };
        let mut wait = Wait::new(format!("Route 53 to spread the new address of {host}"), Duration::from_secs(300));
        loop {
            let seen = self.route53.get_change().id(&change).send().await;
            let seen = seen.map_err(|e| failed(format!("GetChange {change}"), &e))?;
            if seen.change_info().map(|c| c.status()) == Some(&ChangeStatus::Insync) {
                return Ok(NameUpdate::Updated);
            }
            wait.again("the change is on its way").await?;
        }
    }

    /// Id of the configured zone, or `None` when there is none or it does not hold this name.
    async fn zone_of(&self, host: &str) -> Result<Option<String>> {
        let Some(wanted) = self.dns_zone.as_deref() else { return Ok(None) };
        let holds = |zone: &str| host.strip_suffix(zone).is_some_and(|rest| rest.is_empty() || rest.ends_with('.'));
        if !wanted.contains('.') {
            let found = self.route53.get_hosted_zone().id(wanted).send().await.map_err(|e| match e.code() {
                Some("NoSuchHostedZone") => Error::NotFound(format!("Route 53 zone {wanted}")),
                _ => failed(format!("GetHostedZone {wanted}"), &e),
            })?;
            let name = found.hosted_zone().map(|z| plain(z.name())).unwrap_or_default();
            return Ok(holds(&name).then(|| wanted.to_owned()));
        }
        let wanted = plain(wanted);
        if !holds(&wanted) {
            return Ok(None);
        }
        let found = self.route53.list_hosted_zones_by_name().dns_name(&wanted).send().await;
        let found = found.map_err(|e| failed(format!("ListHostedZonesByName {wanted}"), &e))?;
        let zones: Vec<_> = found.hosted_zones().iter().filter(|z| plain(z.name()) == wanted).collect();
        match zones[..] {
            [] => Err(Error::NotFound(format!("Route 53 zone {wanted}"))),
            [zone] => Ok(Some(zone.id().trim_start_matches("/hostedzone/").to_owned())),
            _ => {
                let ids: Vec<_> = zones.iter().map(|z| z.id().trim_start_matches("/hostedzone/")).collect();
                Err(Error::Config(format!(
                    "there are several Route 53 zones called {wanted}. Set dns_zone to the id of the right one: {}",
                    ids.join(", ")
                )))
            }
        }
    }
}

fn point(host: &str, address: &str, ttl: i64) -> Result<ChangeBatch, BuildError> {
    let record = ResourceRecord::builder().value(address).build()?;
    let set = ResourceRecordSet::builder().name(host).r#type(RrType::A).ttl(ttl).resource_records(record).build()?;
    let change = Change::builder().action(ChangeAction::Upsert).resource_record_set(set).build()?;
    ChangeBatch::builder().comment("keephouse").changes(change).build()
}
