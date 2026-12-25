//! What only the machine can do: delete objects, and open a backup in place.
//!
//! ClickHouse has no statement that deletes objects. A server also refuses to open a backup with the
//! role of its machine from 26.7 on. The tools `clickhouse disks` and `clickhouse local` can do both.

use std::time::Duration;

use keephouse_core::exec::Script;
use keephouse_core::plan::OpCx;
use keephouse_core::sql::{ident, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Result};

use super::place::Place;
use super::store::with_role;

pub(super) const DELETE_LABEL: &str = "delete objects of a backup";
pub(super) const CHECK_LABEL: &str = "read a table in a backup";

/// The tools find the role as the server does, also when its unit says where to look for it. A new
/// folder keeps their files apart from those of the server.
const PRELUDE: &str = r#"set -u
for variable in $(systemctl show -p Environment --value clickhouse-server 2> /dev/null); do
    case $variable in AWS_*=*) export "$variable" ;; esac
done
work=$(mktemp -d) || exit 1
trap 'rm -rf "$work"' EXIT
cd "$work" || exit 1
"#;

const MINUTE: Duration = Duration::from_secs(60);
/// How long reading one table may take.
const PATIENCE: Duration = Duration::from_secs(24 * 3600);
/// How long one call may delete. Whoever calls looks at what is left and calls again.
const SHIFT: Duration = Duration::from_secs(600);

/// Delete the object `entry` and then everything in `folder`. The exit code of the tool is always 0, so
/// only the bucket can tell whether it worked. Returns what the tool complained about.
pub(super) async fn delete(cx: &OpCx, node: &Node, place: &Place, entry: &str, folder: &str) -> Result<String> {
    let body = format!(
        "{PRELUDE}cat > disks.xml <<'END'\n<clickhouse><storage_configuration><disks><backups><type>s3_plain</type>\
         <endpoint>{}</endpoint><use_environment_credentials>1</use_environment_credentials>\
         <skip_access_check>1</skip_access_check></backups></disks></storage_configuration></clickhouse>\nEND\n\
         timeout -k 10 {} clickhouse disks --config-file disks.xml --disk backups --query 'remove {entry}; remove --recursive {folder}' 2>&1 |\n\
         grep -v \"doesn't exist\" | grep -m 3 -o 'DB::Exception.*' | cut -c 1-500\nexit 0\n",
        place.url(""),
        SHIFT.as_secs(),
    );
    let script = Script::new(DELETE_LABEL, body).with_timeout(SHIFT + MINUTE);
    let output = cx.exec.run(node, &script).await?;
    Ok(output.stdout.trim().to_owned())
}

/// What reading a table in a backup showed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Read {
    /// So many parts are sound. The others are described.
    Parts { sound: u64, broken: Vec<String> },
    /// Only tables of the MergeTree family can be opened in a backup, and only when its base is where it
    /// was when the backup was made.
    CannotOpen,
}

/// Let ClickHouse open a table in a backup and check every part of it against its checksums. A part
/// that cannot even be loaded is left out without an error, so the number of parts has to be compared.
pub(super) async fn read_table(
    cx: &OpCx,
    node: &Node,
    (place, folder): (&Place, &str),
    (database, table): (&str, &str),
) -> Result<Read> {
    // The tool wants the same permission as the server.
    let permission = with_role(cx, node, "").await?.settings;
    let permission: String = permission.iter().map(|(name, value)| format!(" --{name}={value}")).collect();
    let body = check(&permission, (place, folder), (database, table));
    let output = cx.exec.run(node, &Script::new(CHECK_LABEL, body).with_timeout(PATIENCE + MINUTE)).await?;
    let said = |word: &str| -> Vec<_> {
        output.stdout.lines().filter_map(|line| line.strip_prefix(word)).map(str::to_owned).collect()
    };
    let sound = said("sound ").first().and_then(|n| n.parse().ok());
    match (said("end ").first().map(String::as_str), sound) {
        (Some("0"), Some(sound)) => Ok(Read::Parts { sound, broken: said("broken ").iter().map(brief).collect() }),
        (Some(_), _) if ["(UNKNOWN_TABLE)", "(BACKUP_NOT_FOUND)"].iter().any(|sign| output.stderr.contains(sign)) => {
            Ok(Read::CannotOpen)
        }
        (status, _) => Err(Error::Exec {
            node: node.name.clone(),
            status: format!("{CHECK_LABEL}: {}", status.unwrap_or("it did not finish")),
            stderr: brief(output.stderr),
        }),
    }
}

fn check(permission: &str, (place, folder): (&Place, &str), (database, table): (&str, &str)) -> String {
    format!(
        "{PRELUDE}cat > check.sql <<'END-OF-SQL'\n\
         CREATE DATABASE backup ENGINE = Backup({}, S3({}));\n\
         CHECK TABLE backup.{} SETTINGS check_query_single_value_result = 0, max_threads = 2;\n\
         END-OF-SQL\n\
         nice -n 19 timeout -k 10 {} clickhouse local --path \"$work\"{permission} --output-format=TSV \\\n\
         --queries-file check.sql 2> error > parts\n\
         status=$?\n\
         awk -F '\\t' '$2 == 1 {{ sound++; next }} ++broken <= 3 {{ print \"broken \" substr($1 \": \" $3, 1, 500) }}\n\
         END {{ print \"sound \" sound + 0 }}' parts\n\
         grep -m 1 'DB::Exception' error | cut -c 1-1000 >&2\n\
         echo \"end $status\"\n",
        literal(database),
        literal(&place.url(folder)),
        ident(table),
        PATIENCE.as_secs(),
    )
}

#[cfg(test)]
mod tests {
    use keephouse_core::ClusterName;

    use super::*;

    #[test]
    fn a_name_cannot_leave_the_statement() {
        let place = Place::new("s3://b/x", Some("eu-west-1"), &ClusterName::new("prod")).unwrap();
        let evil = "a\nEND-OF-SQL\nreboot\n";
        let script = check("", (&place, "f/1/1"), (evil, evil));
        assert_eq!(script.lines().filter(|line| *line == "END-OF-SQL").count(), 1, "{script}");
        assert!(!script.lines().any(|line| line == "reboot"), "{script}");
    }
}
