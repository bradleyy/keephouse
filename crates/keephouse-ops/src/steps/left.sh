# How ClickHouse ended, and which tables have files that are newer than the last look at them. The
# caller sets `mark`, or leaves it empty when nobody has looked. Prints `orderly`, `cut` or `unknown`,
# then `new` and the name of each such table, and `end` when it got through.
log=$(clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml --key logger.log --try)

# Only a stop that wrote everything out leaves the first of these two lines, in plain text or in JSON.
# systemd reports success either way. The level of the log may hide both.
last=$(tac "$log" "$log.0" 2>/dev/null | grep -m 1 -oE 'Application(: |".*"message": ?")(shutting down|Starting ClickHouse)')
case $last in
  *'shutting down') echo orderly ;;
  *Starting*) echo cut ;;
  *) echo unknown ;;
esac

if [ -n "$mark" ]; then
  # Without the mark nobody can tell what is new.
  [ -e "$mark" ] || exit 1
  cat "$mark".* 2>/dev/null | while IFS=$'\t' read -r name path; do
    if [ -n "$(find "$path" -type f -cnewer "$mark" -print -quit 2>/dev/null)" ]; then echo "new $name"; fi
  done
fi
echo end
