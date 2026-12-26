#!/usr/bin/env bash
# Runs every command of kh against a throwaway cluster on real EC2. README.md says what it needs and costs.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
readonly here root
readonly HOURS=6
readonly NODES='ch-1-1,1,1 ch-1-2,1,2 ch-2-1,2,3 ch-2-2,2'
readonly OLD=26.3.84.3 NEW=26.8.74.6

usage() {
  echo 'usage: run.sh start ACCOUNT_ID [REGION]
       run.sh clean ACCOUNT_ID RUN_ID [REGION]' >&2
  exit 64
}
die() {
  echo "$*" >&2
  exit 1
}
agree() {
  local answer
  read -r -p "$1 Type yes: " answer || true
  [[ $answer == yes ]] || die 'Nothing was changed.'
}

# AWS, with the credentials of whoever started this

machines() { # query, more filters
  local query=$1
  shift
  aws ec2 describe-instances --query "$query" --output text --filters "Name=tag:keephouse-test,Values=$run" \
    'Name=instance-state-name,Values=pending,running,stopping,stopped' "$@"
}
machine() { machines 'Reservations[].Instances[].InstanceId' "Name=tag:Name,Values=$1"; }
names() {
  # shellcheck disable=SC2016
  machines 'Reservations[].Instances[].Tags[?Key==`Name`][].Value' "Name=tag:keephouse:cluster,Values=$run" |
    tr '\t' '\n' | sort
}
disks() { # query, more filters
  local query=$1
  shift
  aws ec2 describe-volumes --query "$query" --output text --filters "Name=tag:keephouse-test,Values=$run" "$@"
}
data_disk() {
  disks 'Volumes[].VolumeId' 'Name=tag:keephouse:disk,Values=data' "Name=attachment.instance-id,Values=$(machine "$1")"
}

# Run a script as root on a machine and print what it prints.
on() { # machine id, script
  local command seen parameters missed=0 end=$((SECONDS + ${patience:-1800}))
  [[ -n $1 ]] || return 1
  parameters=$(jq -n --arg script "$2" '{commands: [$script]}')
  until command=$(aws ssm send-command --instance-ids "$1" --document-name AWS-RunShellScript \
    --parameters "$parameters" --query Command.CommandId --output text 2>"$dir/error"); do
    # A new machine is unknown to Systems Manager until its agent has called.
    if ! grep -q InvalidInstanceId "$dir/error" || ((SECONDS > end)); then
      cat "$dir/error" >&2
      return 1
    fi
    sleep 5
  done
  while ((SECONDS <= end)); do
    sleep 1
    if ! seen=$(aws ssm get-command-invocation --command-id "$command" --instance-id "$1" --output json 2>"$dir/error"); then
      # AWS may not know a new command for a moment.
      if ((++missed > 12)); then
        cat "$dir/error" >&2
        return 1
      fi
      sleep 5
      continue
    fi
    case $(jq -r .Status <<<"$seen") in
      Pending | InProgress | Delayed) ;;
      Success)
        jq -r '.StandardOutputContent | rtrimstr("\n")' <<<"$seen"
        return 0
        ;;
      *)
        jq -r '.StatusDetails, .StandardOutputContent, .StandardErrorContent' <<<"$seen" >&2
        return 1
        ;;
    esac
  done
  echo "no answer from $1" >&2
  return 1
}
sql() { # node, SQL
  on "$(machine "$1")" "clickhouse-client --config-file=/etc/keephouse/client.xml --queries-file=/dev/stdin <<'SQL'
$2
SQL"
}

# kh, as its operator: with the role that has the policies of docs/iam.md and nothing else

as_operator() {
  local keys
  keys=$(aws sts assume-role --role-arn "arn:aws:iam::$account:role/$run-operator" --role-session-name "$run" \
    --query 'Credentials.[AccessKeyId,SecretAccessKey,SessionToken]' --output text) || exit 1
  read -r AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN <<<"$keys"
  export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN KH_CONFIG="$dir/kh.toml"
  unset AWS_PROFILE
  cd "$dir"
}
# In the background, because Ctrl-C lets kh finish its step first, and that can take long.
begin() {
  echo "\$ kh $*"
  (
    as_operator
    exec "$dir/bin/kh" "$@" </dev/null 2>&1
  ) &
  echo $! >"$dir/kh.pid"
}
kh() {
  local code=0
  begin "$@"
  wait $! || code=$?
  rm "$dir/kh.pid"
  return "$code"
}
# Kill kh some seconds after it has begun a step, as a crash would.
kill_at() { # seconds, text in the title of the step, command
  local after=$1 text=$2 said="$dir/killed.log" pid
  shift 2
  begin "$@" >"$said"
  pid=$!
  until grep -qF "$text" <(sed '1,/^Running /d' "$said"); do
    if ! kill -0 "$pid" 2>/dev/null; then
      cat "$said"
      die "kh ended before it came to: $text"
    fi
    sleep 0.2
  done
  sleep "$after"
  kill -9 "$pid"
  wait "$pid" 2>/dev/null || true
  rm "$dir/kh.pid"
  cat "$said"
  echo '[killed]'
}
goes_on() {
  kh "$@" | tee "$dir/goes_on.log"
  grep -q 'This one goes on from there' "$dir/goes_on.log"
}

# The steps

create() {
  mkdir -p "$dir/user-data" "$dir/migrations"
  cargo install --quiet --locked --path "$root/crates/keephouse-cli" --root "$dir"
  # shellcheck disable=SC2086
  (cd "$root" && cargo run --quiet --locked --package keephouse-bootstrap --example first_deploy -- \
    "$dir/user-data" "$run" "$run.internal" "$OLD" $NODES)
  cp "$here/main.tf" "$here/expire.py" "$dir"
  jq -n --arg run "$run" --arg account "$account" --arg region "$AWS_REGION" --arg nodes "$NODES" \
    --arg docs "$root/docs" --argjson deadline "$(($(date +%s) + HOURS * 3600))" '$ARGS.named' >"$dir/run.auto.tfvars.json"
  tofu -chdir="$dir" init -input=false
  tofu -chdir="$dir" apply -input=false -auto-approve
  cat >"$dir/kh.toml" <<END
[clusters.$run]
provider = "aws"
region = "$AWS_REGION"
clickhouse_cluster = "main"
user = "operator"
password = { ssm-parameter = "/clickhouse/$run/operator-password" }
database = "shop"
backups = "s3://$run/backups"
dns_zone = "$run.internal"

[clusters.$run.new_nodes]
interserver_password = "/clickhouse/$run/interserver-password"
cluster_secret = "/clickhouse/$run/cluster-secret"
END
}

# Without this nothing would end the run if this computer went away.
check_expiry() {
  local answer="$dir/expire.json" try
  for try in {1..12}; do
    aws lambda invoke --function-name "$run" "$answer"
    if jq -e '.over == false and .machines == 5 and .disks == 9' "$answer"; then return 0; fi
    # New permissions take a moment to arrive everywhere.
    echo "try $try: $(cat "$answer")"
    sleep 10
  done
  return 1
}

first_boot() {
  local name id password hash
  for name in $(names); do
    id=$(machine "$name")
    # kh writes this permit for the nodes that it launches.
    on "$id" "umask 077; mkdir -p /var/lib/keephouse; cd /var/lib/keephouse
printf 'machine=%s\ndisk=%s\n' $id $(data_disk "$name") > permit && mv permit format-permit"
  done
  for name in $(names); do
    on "$(machine "$name")" 'until [ -e /var/lib/keephouse/bootstrapped ]; do
  if grep "^failed" /run/keephouse/bootstrap; then exit 1; fi
  sleep 3
done'
  done
  password=$(aws ssm get-parameter --name "/clickhouse/$run/operator-password" --with-decryption \
    --query Parameter.Value --output text)
  hash=$(printf %s "$password" | openssl dgst -sha256 -r | cut -d' ' -f1)
  sql ch-1-1 "CREATE USER operator IDENTIFIED WITH sha256_hash BY '$hash';
GRANT ALL ON *.* TO operator WITH GRANT OPTION;
CREATE DATABASE shop ON CLUSTER main;"
  # It ends between two rows, and a row that nobody confirmed is sent again: ClickHouse leaves the copy out.
  on "$client" "cat > /root/writer <<'END'
trap 'stop=1' TERM
id=\$(cat /root/rows)
while [ -z \"\$stop\" ]; do
  row=\"(\$((id + 1)), 'row \$((id + 1))')\"
  if curl -fsS --max-time 60 -u operator:$password 'http://$(tofu -chdir="$dir" output -raw address):8123/' \\
    --data-binary \"INSERT INTO shop.all_orders SETTINGS distributed_foreground_insert = 1 VALUES \$row\" 2>> /root/errors
  then id=\$((id + 1)); echo \$id > /root/rows; sleep 0.2; else sleep 1; fi
done
END
echo 0 > /root/rows; : > /root/errors"
}
writer() {
  case $1 in
    start) on "$client" 'systemd-run --quiet --collect --unit=writer -p KillMode=process bash /root/writer' ;;
    stop) on "$client" 'systemctl stop writer; cat /root/rows' ;;
  esac
}

look() {
  kh status
  kh doctor
}

migrate() {
  cat >"$dir/migrations/0001_orders.sql" <<'END'
CREATE TABLE orders (id UInt64, what String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/orders', '{replica}') ORDER BY id;

CREATE TABLE all_orders (id UInt64, what String) ENGINE = Distributed('{cluster}', shop, orders, id);
END
  kh migrate plan
  kh migrate apply --yes
  kh migrate check
  writer start
  # shellcheck disable=SC2016
  on "$client" 'sleep 10; tail -n 3 /root/errors >&2; [ "$(cat /root/rows)" -gt 0 ]'
}

# Every row that was confirmed is there once, and all replicas of a shard have the same. The writer waits meanwhile.
compare() {
  local rows name
  rows=$(writer stop)
  : >"$dir/rows"
  for name in $(names); do
    sql "$name" "SYSTEM SYNC REPLICA shop.orders;
SELECT getMacro('shard'), count(), uniqExact(id), sum(cityHash64(id, what)) FROM shop.orders FORMAT TSV" >>"$dir/rows"
  done
  cat "$dir/rows"
  echo "$rows rows were confirmed. Requests that failed and were sent again: $(on "$client" 'wc -l < /root/errors')"
  awk -v rows="$rows" '
    $2 != $3 { bad = 1 }
    $1 in seen { if (seen[$1] != $0) bad = 1; next }
    { seen[$1] = $0; total += $2 }
    END { exit bad || total != rows || rows == 0 }' "$dir/rows"
  writer start
}

replace_healthy() {
  local replace='node replace ch-1-1 --yes --confirm ch-1-1' old disk
  old=$(machine ch-1-1)
  disk=$(data_disk ch-1-1)
  aws ec2 modify-instance-attribute --instance-id "$old" --disable-api-termination
  aws ec2 modify-instance-attribute --instance-id "$old" --disable-api-stop
  # A machine that AWS will not stop has to be refused before anything is changed.
  # shellcheck disable=SC2086
  kh $replace | tee "$dir/refused.log" || true
  grep -q 'against being stopped' "$dir/refused.log"
  [[ $(machine ch-1-1) == "$old" ]]
  aws ec2 modify-instance-attribute --instance-id "$old" --no-disable-api-stop
  # shellcheck disable=SC2086
  {
    kill_at 5 'Launch a machine for' $replace
    kill_at 1 'Move disk' $replace
    goes_on $replace
  }
  [[ $(machine ch-1-1) != "$old" && $(data_disk ch-1-1) == "$disk" ]]
  [[ $(aws ec2 describe-instance-attribute --instance-id "$(machine ch-1-1)" --attribute disableApiTermination \
    --query DisableApiTermination.Value --output text) == True ]]
}

# The data disk of a node outlives its machine, and is for the operator to delete. No other disk may be loose.
delete_loose() { # volume id
  [[ -n $1 && $(disks 'Volumes[].VolumeId' 'Name=status,Values=available') == "$1" ]]
  aws ec2 delete-volume --volume-id "$1"
}

replace_dead() {
  local old disk
  old=$(machine ch-2-1)
  disk=$(data_disk ch-2-1)
  # Rows that only this machine has confirmed would go with it. That is how replication works, and not the question here.
  compare
  writer stop
  sql ch-2-2 'SYSTEM SYNC REPLICA shop.orders'
  aws ec2 terminate-instances --instance-ids "$old"
  aws ec2 wait instance-terminated --instance-ids "$old"
  writer start
  kh node replace ch-2-1 --accept-unknown-parts --yes --confirm ch-2-1
  delete_loose "$disk"
}

add_and_remove() {
  local before new disk
  before=$(names)
  kh node add --shard 1 --yes
  new=$(comm -13 <(echo "$before") <(names))
  disk=$(data_disk "$new")
  kh node remove "$new" --yes --confirm "$new"
  [[ $(names) == "$before" ]]
  delete_loose "$disk"
}

restart() {
  kh restart --yes
  kh restart --keeper --yes
}

upgrade() {
  local name
  kill_at 2 "Install ClickHouse $NEW on" upgrade "$NEW" --yes
  goes_on upgrade "$NEW" --yes
  kh upgrade "$NEW" --keeper --yes --confirm "$run"
  kh upgrade --finish --yes --confirm "$run"
  for name in $(names); do [[ $(sql "$name" 'SELECT version()') == "$NEW" ]]; done
}

backup() {
  local first
  kh backup create --yes | tee "$dir/backup.log"
  first=$(sed -n 's/^Backup: //p' "$dir/backup.log")
  kh backup verify "$first"
  # What comes after the backup would be lost.
  writer stop
  kh backup create --yes | tee "$dir/backup.log"
  sql ch-1-1 "DROP DATABASE shop ON CLUSTER main SYNC;
CREATE DATABASE shop ON CLUSTER main"
  # Only what is gone. The history of the migrations is still there.
  kh backup restore "$(sed -n 's/^Backup: //p' "$dir/backup.log")" --table shop.orders --table shop.all_orders --yes
  writer start
  kh backup prune --keep 1 --yes --confirm "$run"
  kh backup list
  [[ $(aws s3api list-objects-v2 --bucket "$run" --prefix "backups/$run/$first" --query KeyCount) == 0 ]]
}

# AWS does not document how long a command may be. kh sends up to this many bytes.
long_command() {
  [[ $(on "$client" "printf %s $(head -c 90000 /dev/zero | tr '\0' x) | wc -c") -eq 90000 ]]
}

nothing_left_over() {
  local name targets
  [[ $(names | wc -l) -eq 4 ]]
  # shellcheck disable=SC2016
  machines 'Reservations[].Instances[].Tags[?starts_with(Key, `keephouse-op:`)][].[Key,Value]' | sort | tee "$dir/tags"
  if grep -E ':(id)[[:space:]]+[^[:space:]]|:phase[[:space:]]+(joining|retiring)' "$dir/tags"; then return 1; fi
  # Two for each node, and that of the client.
  [[ $(disks 'length(Volumes)') -eq 9 && $(disks 'length(Volumes)' 'Name=status,Values=in-use') -eq 9 ]]
  targets=$(aws elbv2 describe-target-groups --names "$run" --query 'TargetGroups[0].TargetGroupArn' --output text)
  targets=$(aws elbv2 describe-target-health --target-group-arn "$targets" \
    --query 'TargetHealthDescriptions[].[Target.Id,TargetHealth.State]' --output text | sort)
  for name in $(names); do echo "$(machine "$name")"$'\t'healthy; done | sort | diff - <(echo "$targets")
}

# Before and after

estimate() {
  cat <<'END'
What it costs, with prices of US East (N. Virginia) of December 2026, in dollars an hour:

  5 machines m8g.medium at 0.0449          0.224    4 nodes, and one more while kh adds or replaces one
  1 machine t4g.nano                       0.004
  6 public IPv4 addresses at 0.005         0.030
  200 GB of gp3 disks at 0.08 a month      0.022
  1 network load balancer, and its use     0.029
                                           -----
                                           0.31

A run takes about 3 hours, so about 1 dollar. AWS ends it after 6 hours: at most about 2 dollars.
Other regions cost up to twice that.
END
}

# What still exists. It fails if AWS does not answer, because no answer does not mean that nothing is left.
left() {
  machines 'Reservations[].Instances[].[InstanceId]' && disks 'Volumes[].[VolumeId]' || return
  if [[ -e $dir/terraform.tfstate ]]; then
    tofu -chdir="$dir" state list | sed '/^data\./d'
  else
    aws resourcegroupstaggingapi get-resources --tag-filters "Key=keephouse-test,Values=$run" --output text \
      --query 'ResourceTagMappingList[].[ResourceARN]' | sed -E '/:(instance|volume)\//d'
  fi
}

# Goes on after an error. What it could not do is in the answer of left.
clean() {
  destroy
  # A disk may have been busy still, or AWS have refused something for a moment.
  if [[ $(left && echo none) != none ]]; then destroy; fi
}
destroy() {
  local id ids round
  # tofu does not know the machines that kh launched, and the network cannot go before them. It looks again after each
  # round, because AWS may show a machine only some seconds after its launch.
  for round in 1 2 3 4 5; do
    ids=$(machines 'Reservations[].Instances[].InstanceId')
    if [[ $round -gt 1 && -z $ids ]]; then break; fi
    for id in $ids; do
      aws ec2 modify-instance-attribute --instance-id "$id" --no-disable-api-stop
      aws ec2 modify-instance-attribute --instance-id "$id" --no-disable-api-termination
      aws ec2 terminate-instances --instance-ids "$id" --output text
    done
    for id in $ids; do aws ec2 wait instance-terminated --instance-ids "$id"; done
    sleep 10
  done
  for id in $(disks 'Volumes[].VolumeId' 'Name=status,Values=available'); do
    aws ec2 delete-volume --volume-id "$id"
  done
  if [[ -e $dir/terraform.tfstate ]]; then tofu -chdir="$dir" destroy -input=false -auto-approve; fi
  # A deleted disk is still shown for a moment.
  for round in 1 2 3 4 5 6; do
    if ids=$(disks 'Volumes[].VolumeId') && [[ -z $ids ]]; then break; fi
    sleep 10
  done
}

# What helps to understand a failure, before it is gone.
collect() {
  local name patience=60
  for name in $(names); do
    on "$(machine "$name")" 'cat /run/keephouse/bootstrap /run/keephouse/data-volume
journalctl -b --no-pager -n 100 -u keephouse-node-install -u keephouse-data-volume -u clickhouse-server -u clickhouse-keeper
tail -n 60 /var/log/clickhouse-server/clickhouse-server.err.log' >"$dir/$name.log" 2>&1
  done
}

finish() {
  local code=$? rest
  trap '' INT TERM HUP
  set +e
  if [[ -e $dir/kh.pid ]]; then kill -9 "$(cat "$dir/kh.pid")" 2>/dev/null; fi
  if ((code != 0)); then collect; fi
  echo '== Destroy everything'
  clean
  rest=$(left) || rest+=' AWS did not say what is left.'
  if [[ -n $rest ]]; then
    code=1
    echo "LEFT OVER, and may cost money. Run: tests/aws/run.sh clean $account $run $AWS_REGION" | tee -a "$dir/report.txt"
    echo "$rest" | tee -a "$dir/report.txt"
  fi
  echo
  cat "$dir/report.txt"
  echo "Everything that was said is in $dir/log.txt"
  exit "$code"
}

step() { # title, command
  local title=$1 began=$SECONDS code
  shift
  echo
  echo "== $title"
  set +e
  (
    set -e
    "$@"
  )
  code=$?
  set -e
  printf '%-6s %4d min  %s\n' "$( ((code == 0)) && echo passed || echo FAILED)" $(((SECONDS - began + 59) / 60)) "$title" |
    tee -a "$dir/report.txt"
  return "$code"
}

[[ $# -ge 2 && $1 =~ ^(start|clean)$ && $2 =~ ^[0-9]{12}$ ]] || usage
what=$1 account=$2
shift 2
if [[ $what == clean ]]; then
  [[ ${1:-} =~ ^kh-test-[0-9a-f]{8}$ ]] || usage
  run=$1
  shift
else
  run=kh-test-$(openssl rand -hex 4)
fi
dir=$here/runs/$run
# A run is cleaned up where it was started.
if [[ -e $dir/run.auto.tfvars.json ]]; then set -- "$(jq -r .region "$dir/run.auto.tfvars.json")"; fi
export AWS_REGION=${1:-${AWS_REGION:-us-east-1}} AWS_PAGER=''
export AWS_DEFAULT_REGION=$AWS_REGION TF_CLI_ARGS_apply=-no-color TF_CLI_ARGS_destroy=-no-color TF_CLI_ARGS_init=-no-color
for tool in aws tofu jq cargo openssl; do command -v "$tool" >/dev/null || die "$tool is not installed"; done
mine=$(aws sts get-caller-identity --query Account --output text)
[[ $mine == "$account" ]] || die "You gave the account $account, and your credentials are for $mine."

if [[ $what == clean ]]; then
  rest=$(left)
  if [[ -z $rest ]]; then
    echo "Nothing is left of $run in $AWS_REGION."
    exit
  fi
  echo "$rest"
  agree "Destroy all of this in account $account?"
  set +e
  clean
  rest=$(left) || die 'AWS did not say what is left.'
  [[ -z $rest ]] || die "Still there, and not known to tofu here: $rest"
  echo "Nothing is left of $run in $AWS_REGION."
  exit
fi

quota=$(aws service-quotas get-service-quota --service-code ec2 --quota-code L-1216C47A --query Quota.Value --output text)
((${quota%.*} >= 8)) || die "This needs 8 vCPUs of standard machines, and the quota of the account allows $quota."
estimate
agree "Create $run in account $account, region $AWS_REGION?"
mkdir -p "$dir"
exec > >(trap '' INT TERM HUP; exec tee "$dir/log.txt") 2>&1
trap finish EXIT
trap 'exit 130' INT TERM HUP

step 'Create the cluster' create
client=$(tofu -chdir="$dir" output -raw client)
step 'AWS would end the run by itself' check_expiry
step 'First boot of the nodes' first_boot
step 'kh status, doctor' look
step 'kh migrate, and rows from now on' migrate
step 'kh node replace: healthy, killed twice' replace_healthy
step 'Compare rows' compare
step 'kh node replace: machine terminated by somebody else' replace_dead
step 'Compare rows' compare
step 'kh node add, remove' add_and_remove
step 'kh restart, servers and Keeper' restart
step 'Compare rows' compare
step 'kh upgrade, killed once' upgrade
step 'Compare rows' compare
step 'kh backup create, verify, restore, prune' backup
step 'kh status, doctor' look
step 'Compare rows' compare
step 'A command of 90,000 bytes' long_command
step 'Nothing is left over' nothing_left_over
