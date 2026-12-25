# The ports of the server's configuration and those that are open. Prints lines of a key and a value,
# and `end` when it got through.
set -o pipefail
value() { clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml --key "$1" --try; }

for key in tcp_port tcp_port_secure http_port https_port \
  tcp_with_proxy_port tcp_ssh_port mysql_port postgresql_port grpc_port arrowflight_port; do
  port=$(value "$key") || exit 1
  echo "$key $port"
done

# `extract-from-config` gives the values under `protocols` without their names. The server keeps its
# merged configuration in a file, and that has them.
protocols=$(value protocols) || exit 1
if [ -n "$protocols" ]; then
  data=$(value path) || exit 1
  data=${data:-/var/lib/clickhouse}
  # Every record is one tag and the text after it. Only entries with a port are listened on. One
  # without a host uses the addresses of the server.
  awk -v RS='<' '
    /^!--/ { comment = 1 }
    comment { if (/-->/) comment = 0; next }
    { at = index($0, ">"); tag = substr($0, 1, at - 1); text = substr($0, at + 1); gsub(/[ \t\r\n]/, "", text)
      closes = tag ~ /\/$/; sub(/[ \t\r\n\/].*$/, "", tag) }
    !inside { if (tag == "protocols") inside = 1; next }
    /^\// { if (depth == 0) exit
            if (depth == 1 && port != "") print "protocol " name " " port " " (host == "" ? "any" : host)
            depth--; next }
    closes { next }
    { depth++ }
    depth == 1 { name = tag; port = ""; host = "" }
    depth == 2 && tag == "port" { port = text }
    depth == 2 && tag == "host" { host = text }
  ' "${data%/}/preprocessed_configs/config.xml" || exit 1
fi

# Ports are in hex in `/proc`, and `0A` is a socket that listens.
cat /proc/net/tcp /proc/net/tcp6 2>/dev/null | awk '$4 == "0A" { n = split($2, at, ":"); print "open " at[n] }' | sort -u
echo end
