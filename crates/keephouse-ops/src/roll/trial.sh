# Starts ClickHouse on a copy of this machine's configuration, to see whether it takes it. The caller
# sets `version`, whose downloaded package is used when it is not the installed one, `profile`, `query`,
# which the trial server is asked, and `pin`: the contents of the compatibility pin, `keep` for the one
# that is there or not, or `drop` to go without.
#
# The trial must not touch the real cluster: it has no network, because a second server with this
# configuration would work off the queue of ON CLUSTER statements. Its data goes to a folder that is
# removed at the end. Disks are left out, because a server writes to them when it starts. Every folder that it
# makes has to be under that one: since 26.12 it sees only the folders that its configuration names.
#
# Prints `ready` and the answer to the query, `unanswered` and why there is none although the server is
# up, or `refused` or `cannot` and the reason.
exec </dev/null
if ! unshare -n ip link set lo up 2>/dev/null; then
  echo "cannot this machine does not allow a network namespace"
  exit 0
fi

mkdir -p /var/cache/keephouse
work=$(mktemp -d /var/cache/keephouse/trial.XXXXXX) || exit 1
trap 'rm -rf "${work:?}"' EXIT

binary=/usr/bin/clickhouse
if ! $binary --version 2>/dev/null | grep -qwF "$version"; then
  mkdir "$work/new"
  for name in clickhouse-common-static clickhouse-server; do
    package=$(compgen -G "/var/cache/keephouse/$version/${name}[_-]$version*")
    case $package in
      *.deb) dpkg-deb -x "$package" "$work/new" ;;
      # The paths in it are absolute. Without the option this unpacks over the running installation.
      *.rpm) (cd "$work/new" && rpm2cpio "$package" | cpio -idm --quiet --no-absolute-filenames 2>/dev/null) ;;
    esac
  done
  binary=$work/new/usr/bin/clickhouse
  if [ ! -x "$binary" ]; then
    echo "cannot the downloaded package of $version cannot be unpacked"
    exit 0
  fi
fi

server=/etc/clickhouse-server
cp -rL $server "$work/etc" && mkdir -p "$work/etc/config.d" "$work/etc/users.d" "$work/data" || exit 1
# The installation replaces the files of the package that nobody has changed. A new one can have sections
# that an old version refuses.
unchanged() {
  if rpm -q clickhouse-server >/dev/null 2>&1; then
    comm -23 <(rpm -qc clickhouse-server | sort) \
      <(rpm -V clickhouse-server | awk '/^..5|^missing/ { print $NF }' | sort)
  else
    dpkg-query -W -f '${Conffiles}\n' clickhouse-server |
      while read -r path sum _; do if [ "$(md5sum <"$path" | cut -c 1-32)" = "$sum" ]; then echo "$path"; fi; done
  fi 2>/dev/null
}
if [ -d "$work/new" ]; then
  unchanged | grep "^$server/" | while read -r path; do
    if [ -e "$work/new$path" ]; then cp "$work/new$path" "$work/etc/${path#"$server"/}"; fi
  done
fi
pin_file=$work/etc/users.d/zz-keephouse-compat.xml
case $pin in
  keep) ;;
  drop) rm -f "$pin_file" ;;
  *) printf '%s' "$pin" >"$pin_file" ;;
esac
# Paths that lead back to the original, such as the one of users.xml, would leave out half of the copy.
grep -rIlF "$server/" "$work/etc" | while read -r path; do sed -i "s:$server/:$work/etc/:g" "$path"; done

# A configuration can take values from the environment of the unit. systemd reads its own files, so
# nothing here has to know its rules for quotes. What is in the files wins.
(umask 077 && : >"$work/env")
if grep -rqs from_env "$work/etc"; then
  environment=$(systemctl show -p Environment --value clickhouse-server 2>/dev/null)
  declare -a own="($environment)"
  if [ ${#own[@]} -gt 0 ]; then printf '%s\0' "${own[@]}" >>"$work/env"; fi
  while read -r path; do
    case $path in
      *" (ignore_errors=yes)")
        path=-${path% (*}
        if ! compgen -G "${path#-}" >/dev/null; then continue; fi
        ;;
      *) path=${path% (*} ;;
    esac
    if ! systemd-run -q --pipe --wait --collect -p "EnvironmentFile=$path" env -0 </dev/null >>"$work/env" 2>"$work/out"; then
      echo "cannot the configuration takes values from the environment, and systemd does not read ${path#-}: $(tail -n 1 "$work/out")"
      exit 0
    fi
  done < <(systemctl show -p EnvironmentFiles --value clickhouse-server 2>/dev/null | grep .)
fi

# Servers without this section keep their users where `access_control_path` says.
access="<access_control_path>$work/access/</access_control_path>"
if [ -n "$(clickhouse extract-from-config --config-file $server/config.xml --key user_directories --try 2>/dev/null)" ]; then
  access="<user_directories><local_directory><path>$work/access/</path></local_directory><replicated remove=\"1\"/></user_directories>"
fi
cat >"$work/etc/config.d/zzz-keephouse-trial.xml" <<XML
<clickhouse>
    <path>$work/data/</path>
    <tmp_path>$work/data/tmp/</tmp_path>
    <user_files_path>$work/data/user_files/</user_files_path>
    <format_schema_path>$work/data/format_schemas/</format_schema_path>
    <user_scripts_path>$work/data/user_scripts/</user_scripts_path>
    <workload_path>$work/data/workload/</workload_path>
    <custom_cached_disks_base_directory>$work/data/caches/</custom_cached_disks_base_directory>
    <dynamic_user_defined_executable_functions_path>$work/data/functions/</dynamic_user_defined_executable_functions_path>
    $access
    <logger replace="replace"><level>information</level><log>$work/log</log><errorlog>$work/errors</errorlog></logger>
    <listen_host>127.0.0.1</listen_host>
    <listen_try>1</listen_try>
    <tcp_port>19000</tcp_port>
    <max_server_memory_usage>1000000000</max_server_memory_usage>
    <storage_configuration remove="1"/>
    <tmp_policy remove="1"/>
    <filesystem_caches remove="1"/>
    <keeper_server remove="1"/>
    <distributed_ddl remove="1"/>
    <named_collections_storage remove="1"/>
    <user_defined_zookeeper_path remove="1"/>
    <workload_zookeeper_path remove="1"/>
</clickhouse>
XML
# A server can forbid users without a password.
password=$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')
cat >"$work/etc/users.d/zzz-keephouse-trial.xml" <<XML
<clickhouse><users><keephouse_trial>
    <password_sha256_hex>$(printf '%s' "$password" | sha256sum | cut -c 1-64)</password_sha256_hex>
    <networks><ip>127.0.0.1</ip></networks><profile>$profile</profile><quota>default</quota>
</keephouse_trial></users></clickhouse>
XML
echo "<config><user>keephouse_trial</user><password>$password</password></config>" >"$work/client.xml"
chown -R clickhouse:clickhouse "$work"
chmod 700 "$work"
export work binary query
cd "$work" || exit 1

unshare -n bash -c '
  ip link set lo up
  (
    set -- setpriv --reuid=clickhouse --regid=clickhouse --init-groups \
      "$binary" server --config-file="$work/etc/config.xml" -- --path="$work/data/"
    while IFS= read -r -d "" pair; do export "$pair"; done <"$work/env"
    export CLICKHOUSE_WATCHDOG_ENABLE=0
    exec "$@"
  ) >"$work/out" 2>&1 &
  pid=$!
  for _ in $(seq 600); do
    if grep -qs "Ready for connections" "$work/log"; then
      # Over HTTP the operator can have rules of his own for every address.
      if answer=$(timeout 30 "$binary" client --config-file "$work/client.xml" --host 127.0.0.1 --port 19000 \
        --query "$query" 2>&1); then
        printf "ready\n%s\n" "$answer"
      else
        echo "unanswered $(printf "%s\n" "$answer" | grep -m 1 .)"
      fi
      break
    fi
    if ! kill -0 $pid 2>/dev/null; then
      wait $pid
      status=$?
      # A broken file is reported as "Code: 1000, e.code() = 0, SAXParseException", all others as "Code: 36. DB::".
      # A server also logs errors that it lives with, such as names that nobody resolves here.
      reason=$(cat "$work/errors" "$work/out" 2>/dev/null |
        awk "/Code: [0-9]+[.,] /{ last = \$0 } / Application: .*Code: /{ end = \$0 } END { print end ? end : last }" |
        grep -oE "Code: [0-9]+[.,] .*" | sed "s/, Stack trace (when.*//")
      echo "refused it ends with status $status: ${reason:-$(tail -n 3 "$work/out")}"
      exit
    fi
    sleep 0.2
  done
  kill -0 $pid 2>/dev/null && ! grep -qs "Ready for connections" "$work/log" && echo "refused it is not ready after two minutes"
  kill -9 $pid 2>/dev/null
  wait $pid 2>/dev/null
' | sed "s:$work:(trial):g"
exit 0
