# Works on the ClickHouse packages of this machine. The caller sets `task`, `version` and `verb`
# (install or downgrade).
#
# `is-...` tasks print `done` or what is missing. All others change something and exit with 1 and a
# reason on stderr when they fail.
export DEBIAN_FRONTEND=noninteractive NEEDRESTART_SUSPEND=1 LC_ALL=C
exec </dev/null
cache=/var/cache/keephouse
dir=$cache/$version

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

# Unattended upgrades hold the locks of apt and dpkg for minutes, and dpkg does not wait for them. The dpkg
# of an installation that was cut off can live on as well. What the command says goes to `out`.
try_when_free() {
  local tries=0
  until out=$("$@" 2>&1); do
    status=$?
    case $out in
      *"get lock"* | *"frontend lock"* | *"database is locked"* | *"locked by another process"*) ;;
      *) return 1 ;;
    esac
    tries=$((tries + 1))
    if [ $tries -ge 120 ]; then return 1; fi
    sleep 5
  done
}
when_free() {
  try_when_free "$@" && return
  local how="$1 failed"
  if [ $status -eq 137 ]; then how="$1 was killed, as happens when a machine runs out of memory"; fi
  fail "$how: $(printf '%s\n' "$out" | grep -v '^ *$' | tail -n 5)"
}

# All that a release has. Other packages, such as clickhouse-backup, have versions of their own.
packages=(clickhouse-client clickhouse-common-static clickhouse-common-static-dbg clickhouse-keeper
  clickhouse-keeper-dbg clickhouse-server)
# A machine with nothing but Keeper has only the second one.
manager=
for main in clickhouse-common-static clickhouse-keeper; do
  if dpkg-query -W -f '${db:Status-Status}' $main 2>/dev/null | grep -qvE '^(not-installed|config-files)$'; then
    manager=apt
    break
  elif rpm -q $main >/dev/null 2>&1; then
    manager=dnf
    break
  fi
done
if [ -z "$manager" ]; then fail "ClickHouse was not installed with apt or dnf"; fi
if [ $manager = dnf ]; then
  repo=$(dnf -q repolist --all 2>/dev/null | awk '/^clickhouse(-stable)? /{ print $1; exit }')
  # A lock on the old version hides all others.
  from="--disableplugin=versionlock ${repo:+--enablerepo=$repo}"
fi

# Name, version and state of each package.
installed() {
  case $manager in
    apt)
      dpkg-query -W -f '${Package} ${Version} ${db:Status-Status}\n' "${packages[@]}" 2>/dev/null |
        awk '$NF != "not-installed" && $NF != "config-files"'
      ;;
    dnf) rpm -qa --qf '%{NAME} %{VERSION} installed\n' "${packages[@]}" ;;
  esac
}
names() { installed | cut -d ' ' -f 1; }
is_cut_off() { installed | grep -qv ' installed$'; }
# Every question below would take an empty list for "nothing is missing".
if [ -z "$(installed)" ]; then fail "$manager does not say which ClickHouse packages are installed"; fi

# apt gives a file its name when it is complete. dnf does not.
has_file() {
  case $manager in
    apt) compgen -G "$dir/$1_${version}_*.deb" >/dev/null ;;
    dnf) file=$(compgen -G "$dir/$1-$version*.rpm") && rpm -K --nosignature "$file" >/dev/null 2>&1 ;;
  esac
}

apt_get() {
  local change=()
  if [ "$verb" = downgrade ]; then change=(--allow-downgrades); fi
  # apt takes a package that is broken for one that is there, as long as the version fits.
  if is_cut_off; then change+=(--reinstall); fi
  # Whatever was cut off half way. Until then apt refuses to work. It fails when a package that others
  # need is broken itself, and then apt repairs that.
  try_when_free dpkg --configure -a --force-confdef --force-confold
  mkdir -p "$dir/partial"
  # shellcheck disable=SC2046
  when_free apt-get -y -q -o "Dir::Cache::archives=$dir/" -o DPkg::Lock::Timeout=600 \
    -o Dpkg::Options::=--force-confdef -o Dpkg::Options::=--force-confold --allow-change-held-packages \
    "${change[@]}" "$@" install $(names | sed "s/\$/=$version/")
}

# Names of the packages that are locked to this version.
locked() { dnf -q versionlock list 2>/dev/null | sed -nE "s/^(clickhouse.*)-[0-9]+:$version-.*/\1/p"; }
# A repository that is off keeps an update away as well as a lock does.
is_off() { ! dnf -q repolist --enabled 2>/dev/null | grep -q '^clickhouse'; }

case $task in
  list)
    if [ $manager = apt ]; then when_free apt-get -q update; fi
    case $manager in
      apt) apt-cache madison "$main" | awk -F '|' '{ gsub(/ /, "", $2); print $2 }' ;;
      dnf) dnf -y -q $from repoquery --qf '%{version}' "$main" 2>/dev/null ;;
    esac | grep -xE '[0-9]+(\.[0-9]+){3}' | sort -u
    ;;

  is-downloaded)
    while read -r name now state; do
      if [ "$now $state" != "$version installed" ] && ! has_file "$name"; then
        echo "$name"
        exit 0
      fi
    done < <(installed)
    echo "done"
    ;;
  download)
    case $manager in
      apt)
        when_free apt-get -q update
        apt_get --download-only
        ;;
      dnf)
        # Better now than when the first server has been upgraded.
        is_off || dnf -q versionlock list >/dev/null 2>&1 ||
          fail "dnf cannot hold ClickHouse at a version here. Run: dnf install 'dnf-command(versionlock)'"
        rm -f "$dir"/*.rpm
        # shellcheck disable=SC2046
        when_free dnf -y -q $from "$verb" --downloadonly --downloaddir="$dir" $(names | sed "s/\$/-$version/")
        ;;
    esac
    ;;

  is-installed)
    wrong=$(installed | grep -v " $version installed\$")
    if [ -z "$wrong" ]; then echo "done"; else echo "$wrong"; fi
    ;;
  install)
    # One that still starts has read its old program already.
    case $(systemctl is-active "$unit") in
      active | activating | reloading)
        # Without the note the next run takes it out of service again.
        rm -f "/run/keephouse/$unit.stopped-by"
        fail "somebody has started $unit again; run the command once more"
        ;;
    esac
    case $manager in
      apt)
        # apt stops with an internal error at some of the points where dpkg can be cut off. dpkg goes on
        # from all of them. apt has checked the files at the download.
        if is_cut_off; then when_free dpkg --install --force-confdef --force-confold "$dir"/*.deb; fi
        apt_get
        ;;
      dnf)
        # rpm leaves these behind, up to 750 MB each, when it is cut off.
        find /usr/bin -maxdepth 1 -name 'clickhouse;*' -delete
        # A cut can also leave the old and the new packages registered together. dnf then finds nothing
        # to do. dnf has checked the signatures at the download.
        when_free rpm -U --replacepkgs --oldpackage "$dir"/*.rpm
        ;;
    esac
    ;;

  is-held)
    if [ -d $cache ]; then
      echo "the downloaded files are still there"
      exit 0
    fi
    case $manager in
      apt) loose=$(comm -23 <(names | sort) <(apt-mark showhold | sort)) ;;
      dnf) if is_off; then loose=; else loose=$(comm -23 <(names | sort) <(locked | sort)); fi ;;
    esac
    if [ -z "$loose" ]; then echo "done"; else echo "$loose"; fi
    ;;
  hold)
    # shellcheck disable=SC2046
    case $manager in
      apt) when_free apt-mark hold $(names) ;;
      dnf)
        if ! is_off; then
          dnf -q versionlock delete $(names) >/dev/null 2>&1
          when_free dnf -y -q versionlock add $(names)
        fi
        ;;
    esac
    rm -rf /var/cache/keephouse
    ;;
esac
