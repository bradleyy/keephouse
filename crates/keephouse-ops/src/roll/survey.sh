# What no query tells about ClickHouse or Keeper on this machine. The caller sets `unit`.
# Prints lines of a key and a value, and `end` when it got through.
server=/etc/clickhouse-server
case $unit in clickhouse-keeper) config=/etc/clickhouse-keeper ;; *) config=$server ;; esac

value() { clickhouse extract-from-config --config-file "$1" --key "$2" --try 2>/dev/null | head -n 1; }

pid=$(systemctl show -p MainPID --value "$unit")
if [ "${pid:-0}" -gt 0 ] && stat=$(cat "/proc/$pid/stat" 2>/dev/null); then
  # Field 22 is the start in clock ticks since the boot. The name in field 2 may contain spaces.
  ticks=$(printf '%s' "${stat##*) }" | cut -d ' ' -f 20)
  read -r up _ </proc/uptime
  echo "age $((${up%.*} - ticks / $(getconf CLK_TCK)))"
fi
echo "stop-timeout $(systemctl show -p TimeoutStopUSec --value "$unit")"
case $(systemctl show -p Environment --value "$unit") in
  *CLICKHOUSE_WATCHDOG_NO_FORWARD=1*) echo "one-signal yes" ;;
esac
echo "keeper-unit $(systemctl is-active clickhouse-keeper)"

note=/run/keephouse/$unit.stopped-by
if [ -e "$note" ] && [ -n "$(find -L "$config" -type f -newer "$note" -print -quit)" ]; then
  echo "changed yes"
fi
sed -n '1s/^/run /p; 2s/^/goes-on-with /p' "/run/keephouse/$unit.goes-on-with" 2>/dev/null
echo "binary $("$unit" --version 2>/dev/null | grep -m 1 -oE '[0-9]+(\.[0-9]+){3}')"
# A machine with nothing but Keeper has only the second one.
for name in clickhouse-common-static clickhouse-keeper; do
  if dpkg-query -W -f '${db:Status-Status}' $name 2>/dev/null | grep -qvE '^(not-installed|config-files)$'; then
    echo "manager apt"
    break
  elif rpm -q $name >/dev/null 2>&1; then
    echo "manager dnf"
    break
  fi
done
if [ "$(uname -m)" = x86_64 ] && ! grep -qm 1 -w avx2 /proc/cpuinfo; then echo "no-avx2 yes"; fi
if [ -s /etc/ld.so.preload ]; then echo "preload yes"; fi

if [ "$unit" = clickhouse-server ]; then
  profile=$(value $server/config.xml default_profile)
  profile=${profile:-default}
  echo "profile $profile"
  echo "compatibility $(value $server/users.xml "profiles.$profile.compatibility")"
  echo "join-algorithm $(value $server/users.xml "profiles.$profile.join_algorithm")"
  echo "pin $(sed -n 's:.*<compatibility>\(.*\)</compatibility>.*:\1:p' $server/users.d/zz-keephouse-compat.xml 2>/dev/null)"
  echo "waits-for-queries $(value $server/config.xml shutdown_wait_unfinished_queries)"
  echo "deduplication $(value $server/config.xml insert_deduplication_version)"
  if [ -e /etc/metrika.xml ] && [ -z "$(value $server/config.xml include_from)" ]; then echo "metrika yes"; fi
fi
if [ -e /etc/clickhouse-keeper/keeper_config.d/zz-keephouse-compat.xml ]; then echo "keeper-pin yes"; fi
if grep -rqsE '<create_(ttl|container)>[[:space:]]*(1|true)' /etc/clickhouse-keeper; then echo "keeper-flags yes"; fi
echo end
