//! Host names in Route 53.

use keephouse_core::cloud::{Cloud as _, NameUpdate};
use keephouse_core::{Error, Result};

use crate::Aws;
use crate::fake::Fake;

const HOST: &str = "ch-1a.prod.internal";

async fn point(fake: &Fake, host: &str, zone: Option<&str>) -> Result<NameUpdate> {
    let node = fake.id("ch-1b");
    Aws::new(&fake.config(), zone).point_name(host, &node).await
}

fn record(fake: &Fake, name: &str, kind: &str, rest: &str) {
    fake.lock().records.push((name.into(), kind.into(), rest.into()));
}

fn a_record(address: &str, ttl: i32) -> String {
    let value = format!("<ResourceRecord><Value>{address}</Value></ResourceRecord>");
    format!("<TTL>{ttl}</TTL><ResourceRecords>{value}</ResourceRecords>")
}

#[tokio::test(start_paused = true)]
async fn a_name_moves_to_the_machine_and_keeps_its_time_to_live() {
    let fake = Fake::with_cluster();
    let address = fake.lock().get("ch-1b").address.clone();
    record(&fake, "ch-1a.prod.internal.", "A", &a_record("10.9.9.9", 300));
    record(&fake, "ch-1a.prod.internal.", "TXT", "<TTL>5</TTL>");
    record(&fake, "ch-1b.prod.internal.", "A", &a_record("10.8.8.8", 300));
    for zone in ["prod.internal", "Prod.Internal.", "Z1"] {
        assert_eq!(point(&fake, HOST, Some(zone)).await.unwrap(), NameUpdate::Updated, "{zone}");
    }
    let state = fake.lock();
    let moved: Vec<_> = state.records.iter().filter(|r| r.1 == "A").map(|r| (&*r.0, &*r.2)).collect();
    let (new, old) = (a_record(&address, 300), a_record("10.8.8.8", 300));
    assert_eq!(moved, [("ch-1a.prod.internal.", &*new), ("ch-1b.prod.internal.", &*old)]);
    drop(state);
    assert_eq!(fake.changes(), ["POST /hostedzone/Z1/rrset"], "it is right after the first time");
    assert_eq!(fake.calls("GET /change/C1").len(), 3, "it waits until all servers have the change");
}

#[tokio::test(start_paused = true)]
async fn a_name_without_a_record_gets_one() {
    let fake = Fake::with_cluster();
    let address = fake.lock().get("ch-1b").address.clone();
    assert_eq!(point(&fake, HOST, Some("prod.internal")).await.unwrap(), NameUpdate::Updated);
    assert_eq!(fake.lock().records, [("ch-1a.prod.internal.".into(), "A".into(), a_record(&address, 60))]);
}

#[tokio::test(start_paused = true)]
async fn a_name_that_is_not_ours_is_left_alone() {
    let fake = Fake::with_cluster();
    for (host, zone) in [(HOST, None), ("ch-1a.other.internal", Some("prod.internal")), ("xprod.internal", Some("Z1"))]
    {
        assert_eq!(point(&fake, host, zone).await.unwrap(), NameUpdate::NotManaged, "{host} {zone:?}");
    }
    let weighted = format!("<SetIdentifier>one</SetIdentifier><Weight>1</Weight>{}", a_record("10.9.9.9", 60));
    let alias = "<AliasTarget><HostedZoneId>Z9</HostedZoneId><DNSName>lb.</DNSName>\
                 <EvaluateTargetHealth>false</EvaluateTargetHealth></AliasTarget>";
    for (kind, rest) in [("CNAME", "<TTL>5</TTL>"), ("AAAA", "<TTL>5</TTL>"), ("A", &*weighted), ("A", alias)] {
        fake.lock().records.clear();
        record(&fake, "ch-1a.prod.internal.", kind, rest);
        assert_eq!(point(&fake, HOST, Some("Z1")).await.unwrap(), NameUpdate::NotManaged, "{kind} {rest}");
    }
    assert_eq!(fake.changes(), [""; 0]);
}

/// AWS tells its address for a while, and may give that to somebody else.
#[tokio::test(start_paused = true)]
async fn a_name_does_not_move_to_a_machine_that_is_going() {
    let fake = Fake::with_cluster();
    let node = fake.id("ch-1b");
    fake.lock().get("ch-1b").state = "shutting-down";
    let result = fake.aws().point_name(HOST, &node).await;
    assert!(matches!(result, Err(Error::NotFound(_))), "{result:?}");
    assert_eq!(fake.changes(), [""; 0]);
}

#[tokio::test(start_paused = true)]
async fn a_zone_that_is_missing_or_ambiguous_is_an_error() {
    let fake = Fake::with_cluster();
    fake.lock().zones.push(("Z2", "prod.internal."));
    let result = point(&fake, HOST, Some("prod.internal")).await;
    assert!(matches!(&result, Err(Error::Config(why)) if why.contains("Z1, Z2")), "{result:?}");
    // Asked for a name, Route 53 lists the zones from there on, which may all be others.
    fake.lock().zones = vec![("Z3", "prod2.internal.")];
    for zone in ["prod.internal", "Z1"] {
        let result = point(&fake, HOST, Some(zone)).await;
        assert!(matches!(result, Err(Error::NotFound(_))), "{result:?}");
    }
}
