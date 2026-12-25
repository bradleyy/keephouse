# A container that behaves like one machine: systemd as PID 1, and ClickHouse and Keeper with the unit
# files from their packages. Nothing runs until it is enabled.
# The first program is image/boot of keephouse-docker. `common` puts it there before the container starts.
ARG VERSION
FROM clickhouse/clickhouse-server:${VERSION}

RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends systemd systemd-sysv curl >/dev/null \
 && rm -rf /var/lib/apt/lists/* \
 && find /lib/systemd/system/*.wants /etc/systemd/system/*.wants -type l ! -name '*tmpfiles*' -delete \
 && rm -f /etc/clickhouse-server/config.d/docker_related_config.xml \
 && mkdir -p /etc/clickhouse-keeper/keeper_config.d \
 && install -d -o clickhouse -g clickhouse /var/log/clickhouse-keeper /var/log/clickhouse-server \
    /var/lib/clickhouse-keeper

COPY server.xml admin-port.xml /etc/clickhouse-server/config.d/
COPY users.xml /etc/clickhouse-server/users.d/
COPY keeper.xml /etc/clickhouse-keeper/keeper_config.d/
COPY fast-retry.conf /etc/systemd/system/clickhouse-server.service.d/
COPY fast-retry.conf /etc/systemd/system/clickhouse-keeper.service.d/

STOPSIGNAL SIGRTMIN+3
ENTRYPOINT ["/bin/sh", "/usr/local/lib/kh-local/boot"]
CMD []
