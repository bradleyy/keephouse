# A machine as a provider delivers it: Ubuntu with systemd, and nothing of ClickHouse.
# The first program is image/boot of keephouse-docker. `machines.rs` puts it there before the container starts.
FROM ubuntu:24.04
RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
    systemd systemd-sysv dbus iproute2 curl adduser procps >/dev/null \
 && rm -rf /var/lib/apt/lists/* \
 && find /lib/systemd/system/*.wants /etc/systemd/system/*.wants -type l ! -name '*tmpfiles*' ! -name 'dbus*' -delete \
 && : >/etc/apt/sources.list && rm -f /etc/apt/sources.list.d/* \
 && echo 'deb [trusted=yes] http://repo/ ./' >/etc/apt/sources.list.d/clickhouse.list
STOPSIGNAL SIGRTMIN+3
ENTRYPOINT ["/bin/sh", "/usr/local/lib/kh-local/boot"]
CMD []
