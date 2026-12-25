#!/bin/bash
# One client of one server: writes in every way that a server answers before the rows are safe, and
# reads through all shards. /run/lb/<server> says `yes` while the load balancer lets it, and
# is locked while a query runs.
#
# Rows that the server has accepted go to /run/acked, what failed to /run/failed, and moments in which
# nobody could ask for an address to /run/standstills.
node=$1
run=$node-$$
late='async_insert_busy_timeout_min_ms=60000&async_insert_busy_timeout_max_ms=60000&async_insert_use_adaptive_busy_timeout=0'
exec 9<>"/run/lb/$node"

ask() {
  local answer began tries=0
  while :; do
    flock -s 9
    if [ "$(cat "/run/lb/$node")" != yes ]; then
      flock -u 9
      return 2
    fi
    began=$SECONDS
    answer=$(curl -sS -m 60 --fail-with-body "http://$node:8123/?$1" --data-binary "$2" 2>&1)
    status=$?
    flock -u 9
    if [ $status = 0 ]; then return 0; fi
    # A name that is gone is answered at once. When nobody answers for seconds, the network of the
    # containers stands still, and nothing was sent.
    if [ $status != 6 ] || [ $((SECONDS - began)) -lt 4 ] || [ $((tries += 1)) -gt 5 ]; then break; fi
    echo "$(date +%T) $node" >>/run/standstills
  done
  printf '%s %s to `%s`: %s\n' "$(date +%T)" "$node" "$2" "$answer" | head -c 600 >>/run/failed
  return 1
}

n=0
while [ -e /run/clients ]; do
  n=$((n + 1))
  id=$run-$n
  case $((n % 5)) in
    0) ask "" "SELECT count() FROM app.all" ;;
    1) ask "" "INSERT INTO app.events VALUES ('$id', 'plain')" && echo "$id" >>/run/acked ;;
    2) ask "async_insert=1&wait_for_async_insert=0&$late" "INSERT INTO app.events VALUES ('$id', 'async')" && echo "$id" >>/run/acked ;;
    3) ask "" "INSERT INTO app.buffered VALUES ('$id', 'buffered')" && echo "$id" >>/run/acked ;;
    4) ask "" "INSERT INTO app.all VALUES ('$id', 'distributed')" && echo "$id" >>/run/acked ;;
  esac
  sleep 0.05
done
