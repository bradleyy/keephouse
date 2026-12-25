# The start of every script that keephouse-keeper runs on a node, as root. It finds the Keeper that
# runs here, reads how to reach it from its own configuration, and defines `word`, `reach` and `client`.
#
# Every answer is one line: a name, a space and the value in hex, because values can hold any bytes.
# `end` is the last one. An answer without it was cut short.
set -u
export LC_ALL=C
work=$(mktemp -d) || exit 1
trap 'rm -rf "$work"' EXIT

say() {
  printf '%s ' "$1"
  od -An -v -tx1 | tr -d ' \n'
  echo
}
finish() {
  say end </dev/null
  exit 0
}
# Nothing was asked of Keeper.
stop() {
  printf %s "$1" | say problem
  finish
}

# Process id, program and configuration file of every ClickHouse server and Keeper on this machine.
config_files() {
  local dir name file i
  local -a arg
  for dir in /proc/[0-9]*; do
    mapfile -d '' -t arg 2>/dev/null <"$dir/cmdline"
    [ ${#arg[@]} -gt 0 ] || continue
    name=${arg[0]##*/}
    if [ "$name" = clickhouse ]; then name=clickhouse-${arg[1]:-}; fi
    case $name in
      clickhouse-keeper) file=/etc/clickhouse-keeper/keeper_config.xml ;;
      clickhouse-server) file=/etc/clickhouse-server/config.xml ;;
      *) continue ;;
    esac
    for ((i = 1; i < ${#arg[@]}; i++)); do
      case ${arg[i]} in
        --config*=*) file=${arg[i]#*=} ;;
        --config* | -C) file=${arg[i + 1]:-} ;;
        -C*) file=${arg[i]#-C} ;;
      esac
    done
    case $file in
      /*) ;;
      *) file=$(readlink "$dir/cwd")/$file ;;
    esac
    printf '%s %s %s\n' "${dir#/proc/}" "$name" "$file"
  done
}

# Read a configuration file and what ClickHouse merges into it, in ClickHouse's order. The result is
# "path <tab> text" for each setting, and "!path" for one whose value comes from Keeper or another file.
load() {
  local main=$1 file
  local -a files=()
  while IFS= read -r file; do
    [ -f "$file" ] || continue
    case $file in
      *.xml | *.conf) files+=("$file") ;;
      *.yaml | *.yml) if grep -q keeper_server "$file"; then stop "$file is YAML, and keephouse reads only XML"; fi ;;
    esac
  done < <(printf '%s\n' "$main" && printf '%s\n' "${main%.*}".d/* "$(dirname "$main")"/conf.d/* | sort)
  if [ ${#files[@]} -eq 0 ]; then return 1; fi
  # When one of them last changed. Moving a file into place counts, so this is not the time of its text.
  changed=$(TZ=UTC0 stat -c %z "${files[@]}" "${main%.*}.d" "$(dirname "$main")/conf.d" 2>/dev/null | sort | tail -n 1)
  # A value from the environment is still in that of the process. A line break in it becomes a space.
  # Up to 26.8 Keeper reads it as XML, and 26.12 as plain text. A bare "&" or "<" can only be plain
  # text, but "&amp;" can be either.
  tr '\0\n' '\n ' 2>/dev/null <"/proc/$pid/environ" >"$work/environ"
  awk -v environ="$work/environ" '
    function forget(path, key) {
      for (key in text) if (key == path || index(key, path ".") == 1) delete text[key]
      for (key in elsewhere) if (key == path || index(key, path ".") == 1) delete elsewhere[key]
    }
    function leave(value) {
      if (!depth) return
      value = body[depth]
      gsub(/[ \t\r\n]+/, " ", value); sub(/^ /, "", value); sub(/ $/, "", value)
      if (value != "" && where[depth] != "") {
        text[where[depth]] = value
        delete elsewhere[where[depth]]
      }
      depth--
    }
    BEGIN { RS = "<" }
    FNR == 1 { depth = 0; comment = 0; cdata = 0; next }
    # The text of a CDATA section, written as it would be outside of one.
    !comment && (cdata || substr($0, 1, 8) == "![CDATA[") {
      inside = cdata ? "<" $0 : substr($0, 9)
      at = index(inside, "]]>"); cdata = !at; after = ""
      if (at) { after = substr(inside, at + 3); inside = substr(inside, 1, at - 1) }
      gsub(/&/, "\\&amp;", inside); gsub(/</, "\\&lt;", inside)
      body[depth] = body[depth] inside after
      next
    }
    comment || substr($0, 1, 3) == "!--" {
      at = index($0, "-->"); comment = !at
      if (at) body[depth] = body[depth] substr($0, at + 3)
      next
    }
    /^[?!]/ { next }
    {
      at = index($0, ">"); tag = substr($0, 1, at - 1); after = substr($0, at + 1)
      if (tag ~ /^\//) { leave(); body[depth] = body[depth] after; next }
      name = tag; sub(/[ \t\r\n\/].*/, "", name)
      # The second element of the same name is "name[1]", and a later file overrides it by that place.
      again = times[FILENAME, where[depth], depth, name]++
      if (again) name = name "[" again "]"
      # The outermost element is <clickhouse> and no part of the path.
      depth++
      if (depth == 1) where[depth] = ""
      else if (depth == 2) where[depth] = name
      else where[depth] = where[depth - 1] "." name
      body[depth] = after
      if (tag ~ /[ \t\r\n](remove|replace)=/) forget(where[depth])
      if (tag ~ /[ \t\r\n](from_env|from_zk|incl)=/) {
        forget(where[depth])
        body[depth] = ""
        # The name of the variable, or nothing.
        elsewhere[where[depth]] = match(tag, /[ \t\r\n]from_env=["\047][^"\047]+/) ? substr(tag, RSTART + 11, RLENGTH - 11) : ""
      }
      if (tag ~ /\/$/) { leave(); body[depth] = body[depth] after }
    }
    END {
      RS = "\n"
      while ((getline line < environ) > 0) {
        at = index(line, "=")
        if (at > 1) env[substr(line, 1, at - 1)] = substr(line, at + 1)
      }
      for (key in elsewhere) {
        if (!(elsewhere[key] in env) || env[elsewhere[key]] ~ /&[^&; ]+;/) { print "!" key; continue }
        value = env[elsewhere[key]]
        gsub(/&/, "\\&amp;", value); gsub(/</, "\\&lt;", value)
        text[key] = value
      }
      for (key in text) print key "\t" text[key]
    }' "${files[@]}" >"$work/settings"
}
setting() { awk -F '\t' -v key="$1" '$1 == key { print $2 }' "$work/settings"; }
# The values of a setting that can be there more than once, in one line.
list() { awk -F '\t' -v key="$1" '{ gsub(/\[[0-9]+\]/, "", $1) } $1 == key { printf "%s ", $2 }' "$work/settings"; }
# Stop when the value of one of these settings is out of reach.
readable() {
  local key
  for key in "$@"; do
    if grep -qxF "!$key" "$work/settings"; then
      stop "$config takes $key from Keeper, from another file, or from an environment variable that keephouse cannot read"
    fi
  done
}

port='' seen=''
while read -r pid program config; do
  seen="$seen $config"
  load "$config" || continue
  readable keeper_server keeper_server.tcp_port keeper_server.tcp_port_secure
  tls=''
  port=$(setting keeper_server.tcp_port)
  if [ -z "$port" ]; then
    port=$(setting keeper_server.tcp_port_secure)
    tls=1
  fi
  if [ -n "$port" ]; then break; fi
done < <(config_files)
if [ -z "$seen" ]; then stop "no ClickHouse Keeper or server process is running"; fi
if [ -z "$port" ]; then stop "no Keeper port is set in$seen"; fi

# Where it listens on this machine. A wrong guess ends in a refused connection.
here=127.0.0.1
listen=$(list listen_host)
case " $listen" in
  ' ' | *' 0.0.0.0 '* | *' :: '* | *' 127.0.0.1 '* | *' localhost '*) ;;
  *) here=${listen%% *} ;;
esac

# Certificate for a Keeper that wants one from its clients.
certificate=$(setting openSSL.client.certificateFile)
private_key=$(setting openSSL.client.privateKeyFile)

# word NAME HOST WORD: send a four-letter command. This needs no quorum. Fails when there is no answer.
word() {
  if [ -n "$tls" ]; then
    local -a options=(-quiet -connect "$2:$port")
    if [ -n "$certificate" ]; then options+=(-cert "$certificate" -key "$private_key"); fi
    printf %s "$3" | timeout -k 1 5 openssl s_client "${options[@]}" >"$work/out" 2>"$work/err"
  else
    # shellcheck disable=SC2016 # the inner bash expands these
    timeout -k 1 5 bash -c 'exec 3<>"/dev/tcp/$0/$1" && printf %s "$2" >&3 && cat <&3' "$2" "$port" "$3" \
      >"$work/out" 2>"$work/err"
  fi
  report "$1" $?
}

# reach NAME HOST PORT: can this machine open a connection there?
reach() {
  # shellcheck disable=SC2016 # the inner bash expands these
  timeout -k 1 5 bash -c 'exec 3<>"/dev/tcp/$0/$1"' "$2" "$3" >"$work/out" 2>"$work/err"
  report "$1" $?
}

# client NAME QUERY: run the query with keeper-client. Its exit status is 0 even when the query fails.
# Host, port and secrets go through a file, because process arguments are visible to every user.
client() {
  local host=$here key value
  local -a tool options=()
  if command -v clickhouse-keeper-client >/dev/null; then
    tool=(clickhouse-keeper-client)
  elif command -v clickhouse >/dev/null; then
    tool=(clickhouse keeper-client)
  else
    stop "neither clickhouse-keeper-client nor clickhouse is installed"
  fi
  readable zookeeper.identity keeper_server.client_password client_password zookeeper.password
  case $host in *:*) host="[$host]" ;; esac
  {
    echo "<clickhouse><zookeeper><node><host>$host</host><port>$port</port>${tls:+<secure>1</secure>}</node>"
    value=$(setting zookeeper.identity)
    if [ -n "$value" ]; then echo "<identity>$value</identity>"; fi
    for key in keeper_server.client_password client_password zookeeper.password; do
      value=$(setting "$key")
      if [ -n "$value" ]; then
        echo "<password>$value</password>"
        break
      fi
    done
    echo "</zookeeper></clickhouse>"
  } >"$work/client.xml"
  if [ -n "$tls" ]; then
    # The certificate names the host, not the loopback address that this connection never leaves.
    options+=(--accept-invalid-certificate)
    if [ -n "$certificate" ]; then options+=(--tls-cert-file "$certificate" --tls-key-file "$private_key"); fi
  fi
  timeout -k 1 15 "${tool[@]}" --config-file "$work/client.xml" --history-file /dev/null "${options[@]}" --query "$2" \
    >"$work/out" 2>"$work/err" </dev/null
  report "$1" $?
  grep -c '^\(keeper_server\.\)\{0,1\}client_password' "$work/settings" | say password
}

# keeper-client 26.3 and 26.8 follow the symbolic links of this machine in the path of a key, so they
# would change another key and report success.
no_links() {
  local path=$1
  while [ -n "$path" ]; do
    if [ -L "$path" ]; then stop "$path is a symbolic link on this machine, and keeper-client would follow it"; fi
    path=${path%/*}
  done
}

report() {
  printf %s "$2" | say "$1.status"
  say "$1.out" <"$work/out"
  say "$1.err" <"$work/err"
  return "$2"
}

# Print when this Keeper started, by the clock of today. That is off when somebody set the clock since.
started() {
  local up now since
  # One right after the other: a slow start of a process in between would make Keeper look older. The
  # kernel gives both times in steps of 10 ms, so without 10 ms on top a file that was written just
  # before the start could look newer than it.
  read -r up _ </proc/uptime
  now=$EPOCHREALTIME
  since=$(awk -v now="$now" -v up="$up" -v ticks="$(getconf CLK_TCK)" \
    '{ sub(/^.*\) /, ""); printf "%.6f", now - up + $20 / ticks + 0.01 }' "/proc/$pid/stat")
  echo "$(date -u -d "@${since%.*}" '+%F %T').${since#*.}"
}

# reconfiguration SINCE: print whether this Keeper takes membership changes. It read the setting only
# when it started, so a file that changed since then does not tell. The note of `remember` does.
reconfiguration() {
  local value number ticks told
  value=$(setting keeper_server.enable_reconfiguration)
  if [[ $changed > $1 ]] || grep -qxF '!keeper_server.enable_reconfiguration' "$work/settings"; then
    value=unknown
    if read -r number ticks told 2>/dev/null <"$note" && [ "$number $ticks" = "$(process)" ]; then value=$told; fi
  fi
  printf %s "${value:-false}"
}

# Write down whether this Keeper takes membership changes, while its files still tell.
note=/run/keephouse/keeper-reconfiguration
remember() {
  local value
  value=$(reconfiguration "$(started)")
  if [ "$value" = unknown ]; then return; fi
  mkdir -p "${note%/*}"
  printf '%s %s\n' "$(process)" "$value" >"$note.new"
  mv -f "$note.new" "$note"
}

# Its number, and when it started after the last boot. No other process has both.
process() {
  sed 's/^.*) //' "/proc/$pid/stat" | awk -v number="$pid" '{ print number, $20 }'
}

# Print the folder of the `log` or `snapshot` files, as Keeper works it out.
folder() {
  local path
  path=$(setting "keeper_server.$1_storage_path")
  if [ -z "$path" ]; then
    path=$(setting keeper_server.storage_path)
    if [ -z "$path" ]; then
      path=$(setting path)
      if [ "$program" = clickhouse-server ]; then
        path=${path:-/var/lib/clickhouse}
        path=${path%/}/coordination
      else
        path=${path:-/var/lib/clickhouse-keeper}
      fi
    fi
    path=${path%/}/$1s
  fi
  case $path in
    /*) ;;
    *) path=/proc/$pid/cwd/$path ;;
  esac
  printf %s "$path"
}

# Say what speaks against adding this Keeper to an ensemble, and nothing when nothing does.
#
# It stops when it cannot tell, for example because this Keeper has not come that far yet.
# earlier: a file from an ensemble it was in. As a member it would keep that data, and Keeper does not
# notice the difference. One that waits to join has an empty log, no snapshot, and never voted for another.
# fixed: it takes its member list from its file. It would remove the others once it leads.
objections() {
  local logs snapshots state value own found=''
  readable path keeper_server.storage_path keeper_server.log_storage_path keeper_server.snapshot_storage_path
  if grep -q '^!\{0,1\}keeper_server\.[a-z_]*_storage_disk' "$work/settings"; then
    stop "it keeps its data on a disk that only Keeper can read, so nobody can tell whether it is new"
  fi
  logs=$(folder log) snapshots=$(folder snapshot)
  local -a changes=("$logs"/changelog_*)
  if [ ! -e "${changes[0]}" ] || [ ! -r "$snapshots" ]; then
    stop "there is no log in $logs or no folder $snapshots. It may still be starting"
  fi
  found=$(find "$logs/" "$snapshots/" -maxdepth 1 -type f -size +0 \( -name 'changelog_*' -o -name 'snapshot_*' \) | head -n 1)
  value=$(setting keeper_server.storage_path)
  own=$(printf %08x "$(setting keeper_server.server_id)" 2>/dev/null)
  own=${own:6:2}${own:4:2}${own:2:2}${own:0:2}
  for state in "${logs%/*}/state" "${snapshots%/*}/state" ${value:+"$value/state"}; do
    # One that only waits writes this file too, after about 5 seconds, with no vote (-1) in bytes 18 to 21.
    # When the members have no leader just then, it may vote for itself, or hear their term, which is in
    # the bytes before. Keeper takes in one like that.
    if [ -z "$found" ] && [ -s "$state" ]; then
      case $(od -An -v -tx1 -j18 -N4 "$state" | tr -d ' \n') in
        ffffffff | "$own") ;;
        *) found=$state ;;
      esac
    fi
  done
  if [ -n "$found" ]; then
    printf %s "$found" | say earlier
    return
  fi
  # An empty log is one that it made when it started.
  value=$(reconfiguration "$(TZ=UTC0 stat -c %z "${changes[0]}")")
  case $value in
    true | yes | on | 1) ;;
    unknown) stop "enable_reconfiguration may have changed since it started. Start it again" ;;
    *) printf %s "$value" | say fixed ;;
  esac
}

