# The Keeper nodes that the running server was told. It keeps its merged configuration in a file. Prints a
# line for each of them, and `end` when it got through.
set -o pipefail
data=$(clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml --key path --try) || exit 1
data=${data:-/var/lib/clickhouse}
# Every record is one tag and the text after it.
awk -v RS='<' '
  /^!--/ { comment = 1 }
  comment { if (/-->/) comment = 0; next }
  /^!\[CDATA\[/ { quoted = 1 }
  quoted { if (/\]\]>/) quoted = 0; next }
  /^[!?]/ { next }
  /^\// { depth--; next }
  { at = index($0, ">"); if (!at) next
    tag = substr($0, 1, at - 1); text = substr($0, at + 1); gsub(/[ \t\r\n]/, "", text)
    if (tag ~ /\/$/) next
    sub(/[ \t\r\n].*$/, "", tag); path[++depth] = tag }
  depth == 4 && (path[2] == "zookeeper" || path[2] == "keeper") && path[3] == "node" && tag == "host" { print "host " text }
  # The server may be writing the file at this moment.
  END { if (depth != 0) exit 1 }
' "${data%/}/preprocessed_configs/config.xml" || exit 1
echo end
