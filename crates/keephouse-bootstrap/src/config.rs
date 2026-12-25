//! The parts of the ClickHouse and Keeper configuration that do not change while a node lives.

use std::fmt::Write as _;

use keephouse_core::Result;
use keephouse_core::config::SqlObjects;
use secrecy::{ExposeSecret as _, SecretString};

use crate::file::NodeFile;
use crate::quote::{plain, xml};
use crate::version::Version;

/// ClickHouse's HTTP interface for keephouse, on the node's loopback address only. `SYSTEM STOP LISTEN
/// HTTP` and `TCP` do not close it, so a node that was drained of clients can still be asked.
pub const ADMIN_HTTP_PORT: u16 = 8124;
/// The same for `clickhouse-client`, which speaks only the native protocol.
pub const ADMIN_TCP_PORT: u16 = 9001;
/// The account for keephouse. It works only from the node itself.
pub const ADMIN_USER: &str = "keephouse_admin";
/// `clickhouse-client --config-file` with this file connects as [`ADMIN_USER`] to [`ADMIN_TCP_PORT`].
/// Only root can read it. The password in it was made on the node and exists nowhere else.
pub const ADMIN_CLIENT_CONFIG: &str = "/etc/keephouse/client.xml";

/// Every log table of the packaged configuration, with the days to keep. Two exist to be left alone:
/// `crash_log`, which is tiny and wanted later, and `opentelemetry_span_log`, which needs more care.
///
/// The limits have to be there before the first start. When they change later, ClickHouse renames the
/// table to `query_log_0`, and what was written without a limit stays for ever.
const LOG_TABLES: [(&str, u32); 21] = [
    ("query_log", 30),
    ("query_views_log", 30),
    ("part_log", 30),
    ("error_log", 30),
    ("s3queue_log", 30),
    ("blob_storage_log", 30),
    ("backup_log", 90),
    ("query_thread_log", 7),
    ("query_metric_log", 7),
    ("trace_log", 7),
    ("text_log", 7),
    ("metric_log", 7),
    ("asynchronous_metric_log", 7),
    ("asynchronous_insert_log", 7),
    ("processors_profile_log", 7),
    ("background_schedule_pool_log", 7),
    ("instrumentation_trace_log", 7),
    ("iceberg_metadata_log", 7),
    ("delta_lake_metadata_log", 7),
    ("aggregated_zookeeper_log", 7),
    ("zookeeper_connection_log", 7),
];

/// The comments would not fit into user data. Only for text without values from outside.
fn without_comments(xml: &str) -> String {
    let mut parts = xml.split("<!--");
    let mut text = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        text.truncate(text.trim_end().len());
        text += part.split_once("-->").map_or("", |(_, rest)| rest);
    }
    let note = "<clickhouse>\n    <!-- The reasons for these settings are in keephouse's repository, in \
                crates/keephouse-bootstrap/src/config.rs. -->";
    text.replacen("<clickhouse>", note, 1)
}

pub(crate) fn server_file(objects: SqlObjects, metrics: bool) -> NodeFile {
    let (directories, elsewhere) = match objects {
        SqlObjects::InKeeper => (
            "<replicated>
            <zookeeper_path>/clickhouse/access</zookeeper_path>
        </replicated>",
            "
    <user_defined_zookeeper_path>/clickhouse/user_defined</user_defined_zookeeper_path>
    <named_collections_storage>
        <type>zookeeper</type>
        <path>/clickhouse/named_collections</path>
        <update_timeout_ms>5000</update_timeout_ms>
    </named_collections_storage>",
        ),
        SqlObjects::OnEachNode => (
            "<local_directory>
            <path>/var/lib/clickhouse/access/</path>
        </local_directory>",
            "",
        ),
    };
    let metrics = if metrics { metrics_section(9363) } else { String::new() };
    let text = format!(
        "<clickhouse>
    <!-- The security group decides who can connect. -->
    <listen_host>0.0.0.0</listen_host>
    <!-- The package opens these two. Nothing here uses them. -->
    <mysql_port remove=\"1\"/>
    <postgresql_port remove=\"1\"/>
    <!-- For keephouse, from this machine only. They stay open while clients are kept away with
         SYSTEM STOP LISTEN HTTP and SYSTEM STOP LISTEN TCP. -->
    <protocols>
        <keephouse_http>
            <type>http</type>
            <host>127.0.0.1</host>
            <port>{ADMIN_HTTP_PORT}</port>
        </keephouse_http>
        <keephouse_tcp>
            <type>tcp</type>
            <host>127.0.0.1</host>
            <port>{ADMIN_TCP_PORT}</port>
        </keephouse_tcp>
    </protocols>

    <!-- A stop lets running queries finish, and waits long enough for idle connections to close.
         When it does not, 26.3 cuts everything after 5 seconds and loses asynchronous inserts that
         it had already confirmed. These need a restart to change, so they cannot wait until a stop. -->
    <shutdown_wait_unfinished_queries>1</shutdown_wait_unfinished_queries>
    <shutdown_wait_unfinished>120</shutdown_wait_unfinished>

    <distributed_ddl>
        <path>/clickhouse/task_queue/ddl</path>
    </distributed_ddl>
    <!-- Without it a table definition cannot be copied to another node with its passwords, because
         they read as [HIDDEN]. Showing them still takes a grant that only administrators have. -->
    <display_secrets_in_show_and_select>1</display_secrets_in_show_and_select>

    <!-- Refuse new parts before the disk is full: that is much easier to recover from. -->
    <storage_configuration>
        <disks>
            <default>
                <keep_free_space_bytes>10737418240</keep_free_space_bytes>
            </default>
        </disks>
    </storage_configuration>

    <user_directories replace=\"1\">
        <users_xml>
            <path>users.xml</path>
        </users_xml>
        {directories}
    </user_directories>{elsewhere}

    <!-- No account without a password, neither from XML nor from SQL. -->
    <allow_plaintext_password>0</allow_plaintext_password>
    <allow_no_password>0</allow_no_password>
    <allow_implicit_no_password>0</allow_implicit_no_password>
    <!-- The package sends them to ClickHouse, Inc. -->
    <send_crash_reports>
        <enabled>false</enabled>
    </send_crash_reports>

    <!-- ClickHouse rotates its files itself. At most 200 MB * 11, twice. -->
    <logger>
        <level>information</level>
        <size>200M</size>
        <count>10</count>
    </logger>{metrics}
</clickhouse>
"
    );
    NodeFile::config("/etc/clickhouse-server/config.d/10-keephouse.xml", without_comments(&text))
}

/// Nothing asks for a password on this port, whoever connects.
fn metrics_section(port: u16) -> String {
    format!(
        "
    <prometheus>
        <endpoint>/metrics</endpoint>
        <port>{port}</port>
        <metrics>true</metrics>
        <events>true</events>
        <asynchronous_metrics>true</asynchronous_metrics>
    </prometheus>"
    )
}

/// Limits for the server's own log tables. Whole parts are dropped, one per day, so expiry costs no
/// merges.
pub(crate) fn log_tables_file() -> NodeFile {
    let mut text = String::from("<clickhouse>\n");
    for (table, days) in LOG_TABLES {
        let level = if table == "text_log" { "        <level>warning</level>\n" } else { "" };
        // A write to a String cannot fail.
        let _ = write!(
            text,
            "    <{table}>
        <partition_by>event_date</partition_by>
        <ttl>event_date + INTERVAL {days} DAY DELETE</ttl>
        <settings>ttl_only_drop_parts = 1</settings>
{level}    </{table}>
"
        );
    }
    text += "    <opentelemetry_span_log>
        <!-- Before 26.10 the package gives a whole <engine>, which excludes the other elements. -->
        <engine remove=\"1\"/>
        <partition_by>finish_date</partition_by>
        <order_by>finish_date, finish_time_us</order_by>
        <ttl>finish_date + INTERVAL 7 DAY DELETE</ttl>
        <settings>ttl_only_drop_parts = 1</settings>
    </opentelemetry_span_log>
</clickhouse>
";
    NodeFile::config("/etc/clickhouse-server/config.d/20-keephouse-logs.xml", without_comments(&text))
}

/// The package has a user `default` with no password, open to every address, that may create users.
pub(crate) fn users_file() -> NodeFile {
    let text = "<clickhouse>
    <users>
        <!-- No password, any address, and may create users. A dictionary that reads a local table
             must now name a user, because it used this one. -->
        <default remove=\"1\"/>
    </users>
    <profiles>
        <default>
            <!-- Keeper takes these to every node already. Without this, the same statement with
                 ON CLUSTER runs on each of them and fails, because the first one did the work. -->
            <ignore_on_cluster_for_replicated_access_entities_queries>1</ignore_on_cluster_for_replicated_access_entities_queries>
            <ignore_on_cluster_for_replicated_udf_queries>1</ignore_on_cluster_for_replicated_udf_queries>
            <ignore_on_cluster_for_replicated_named_collections_queries>1</ignore_on_cluster_for_replicated_named_collections_queries>
        </default>
    </profiles>
</clickhouse>
";
    NodeFile::config("/etc/clickhouse-server/users.d/10-keephouse.xml", without_comments(text))
}

pub(crate) fn keeper_file(server_id: u32, metrics: bool) -> NodeFile {
    let port = crate::layout::KEEPER_PORT;
    // 9363 belongs to the server on a node that runs both.
    let metrics = if metrics { metrics_section(9364) } else { String::new() };
    let text = format!(
        "<clickhouse>
    <listen_host>0.0.0.0</listen_host>
    <logger>
        <level>information</level>
        <size>100M</size>
        <count>5</count>
    </logger>
    <keeper_server>
        <tcp_port>{port}</tcp_port>
        <server_id>{server_id}</server_id>
        <!-- On the root disk. A member that loses its data can lose confirmed writes of the others, so
             it must not sit on a disk that a stop erases. -->
        <log_storage_path>/var/lib/clickhouse-keeper/logs</log_storage_path>
        <snapshot_storage_path>/var/lib/clickhouse-keeper/snapshots</snapshot_storage_path>
        <data_storage_path>/var/lib/clickhouse-keeper/data</data_storage_path>
        <!-- Read only at start, so it has to be there before the first member is replaced. Never turn it
             off: a new leader would then apply the member list of its file. -->
        <enable_reconfiguration>true</enable_reconfiguration>
        <!-- The usual list without rcvr, which forces a new quorum and asks nobody. -->
        <four_letter_word_white_list>conf,cons,crst,envi,ruok,srst,srvr,stat,wchs,dirs,mntr,isro,apiv,csnp,lgif,rqld,rclc,ydld</four_letter_word_white_list>
    </keeper_server>{metrics}
</clickhouse>
"
    );
    NodeFile::config("/etc/clickhouse-keeper/keeper_config.d/10-keephouse.xml", without_comments(&text))
}

/// The two secrets of a cluster, for a provider without a parameter store, or to change them.
///
/// On EC2 a node reads them itself. This file is marked secret: write it with `put_file`, never in
/// user data.
///
/// # Errors
/// When ClickHouse would read a value back differently, for example because it contains a line break.
/// The message does not repeat the value.
pub fn secrets_file(clickhouse_cluster: &str, interserver: &SecretString, cluster: &SecretString) -> Result<NodeFile> {
    let name = plain("cluster name", clickhouse_cluster, "_-")?;
    let text = format!(
        "<clickhouse>
    <interserver_http_credentials hide_in_preprocessed=\"1\">
        <user>interserver</user>
        <password>{}</password>
    </interserver_http_credentials>
    <remote_servers>
        <{name}>
            <secret hide_in_preprocessed=\"1\">{}</secret>
        </{name}>
    </remote_servers>
</clickhouse>
",
        xml("interserver password", interserver.expose_secret())?,
        xml("cluster secret", cluster.expose_secret())?,
    );
    Ok(NodeFile { secret: true, ..NodeFile::config("/etc/clickhouse-server/config.d/zz-keephouse-secrets.xml", text) })
}

/// The release line that calls the join algorithm `ie_join` `inequality`.
pub const RENAMED_JOIN: (u32, u32) = (26, 12);

/// The default join algorithms, less the one with two names.
pub const OLD_JOINS: &str = "direct,parallel_hash,hash";

/// The first patch of 26.3 that has the settings `http_max_request_header_size` and `http_headers_read_timeout`.
const HAS_HEADER_LIMITS: [u32; 4] = [26, 3, 10, 0];

/// Makes a newer server write data that `oldest` can still read, for as long as both are in one cluster.
///
/// Without it a 26.3 replica cannot fetch a part that a lightweight update wrote on 26.8, and keeps
/// answering with the old values. The file must be there **before** the new version starts for the
/// first time, and both adding and removing it take effect only at a restart. Remove it when every
/// server runs the new version, then restart them one at a time.
///
/// `profile` is the one that `<default_profile>` names. In any other, the pin does nothing for tables, although
/// queries report it. It works when `patch_parts_version` in `system.merge_tree_settings` is
/// `v1` on the newer server.
///
/// It does not cover column statistics: old servers cannot merge parts in which a newer one wrote them,
/// and catch up only when they are upgraded.
///
/// `pins_joins` is needed while servers from before [`RENAMED_JOIN`] and later ones share a cluster. `compatibility` makes
/// `join_algorithm` a changed setting, and servers tell each other those when they connect. Without the pin the old ones
/// meet a name that they do not know, and no query and no insert gets from one version to the other.
///
/// `reader` is the version that starts with this file next. A server that is given a setting it does not know goes on
/// with what it had, and does not start any more. So a server from before 26.3.10 gets fewer settings, and all of them
/// together with its new version.
#[must_use]
pub fn compatibility_pin(oldest: Version, profile: &str, pins_joins: bool, reader: Version) -> NodeFile {
    let header_limits = if reader.numbers() < HAS_HEADER_LIMITS {
        ""
    } else {
        "
            <http_max_request_header_size>10485760</http_max_request_header_size>
            <http_headers_read_timeout>30</http_headers_read_timeout>"
    };
    let joins = if pins_joins {
        format!(
            "
            <!-- 26.12 has another name for `ie_join`, which older servers do not know. -->
            <join_algorithm>{OLD_JOINS}</join_algorithm>"
        )
    } else {
        String::new()
    };
    let text = format!(
        "<clickhouse>
    <!-- Written by kh upgrade. It goes away when every server runs the new version. -->
    <profiles>
        <{profile}>
            <compatibility>{}</compatibility>
            <!-- Limits on requests, also from people who have not logged in. The line above would lift
                 them, although the old version had them too. -->
            <http_max_fields>1000</http_max_fields>
            <http_max_field_name_size>4096</http_max_field_name_size>{header_limits}{joins}
        </{profile}>
    </profiles>
</clickhouse>
",
        oldest.line()
    );
    NodeFile::config("/etc/clickhouse-server/users.d/zz-keephouse-compat.xml", text)
}

/// Makes a newer Keeper write snapshots that Keeper 26.3 can still read, for as long as an ensemble has
/// both.
///
/// Without it a 26.3 member that needs a snapshot from a 26.8 leader, because it was away or starts
/// empty, crashes and does not come back. Write it to each member **after** the new version is
/// installed there and before it starts: Keeper 26.3 does not know the setting and refuses to start with
/// it. From 26.8 on, Keeper follows the file without a restart, so it can also rescue a member that
/// crashed. Remove it when every member runs the new version, and before a member goes back to the old
/// one.
///
/// Keeper 26.8 does not start with it either when the feature flag `CREATE_TTL` or `CREATE_CONTAINER` is on,
/// because old snapshots cannot hold such nodes. `/keeper/feature_flags` lists the flags.
#[must_use]
pub fn keeper_compatibility_pin() -> NodeFile {
    let text = "<clickhouse>
    <!-- Written by kh upgrade. It goes away when every member runs the new version. -->
    <keeper_server>
        <coordination_settings>
            <write_snapshot_version>6</write_snapshot_version>
        </coordination_settings>
    </keeper_server>
</clickhouse>
";
    NodeFile::config("/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-compat.xml", text)
}
