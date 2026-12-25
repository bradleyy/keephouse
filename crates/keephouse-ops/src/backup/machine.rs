//! Deletes objects on a machine with `clickhouse disks`, because ClickHouse has no statement for it.

use std::time::Duration;

use keephouse_core::exec::Script;
use keephouse_core::plan::OpCx;
use keephouse_core::{Node, Result};

use super::place::Place;

pub(super) const DELETE_LABEL: &str = "delete objects of a backup";

/// The tool finds the role as the server does, also when its unit says where to look for it. A new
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
