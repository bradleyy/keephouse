# One container that behaves like one machine: systemd starts everything, ClickHouse and Keeper run
# with the unit files of their own packages, and user data runs once at the first boot.
# The base is the official image, so this builds on arm64 and x86-64.
ARG BASE
FROM ${BASE}
LABEL keephouse.local/node-image=1

# Machine images have curl and ip. The ClickHouse image lacks curl, and its ip is the small one of busybox.
# iptables turns new clients away while the last ones finish.
RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
      curl iproute2 iptables systemd >/dev/null \
 && apt-get clean \
 && find /lib/systemd/system/*.wants /etc/systemd/system/*.wants -type l \
      ! -name '*tmpfiles*' ! -name '*journal*' -delete

COPY first-boot note-again has-disk cloud-init /usr/local/bin/
COPY boot /usr/local/lib/kh-local/
COPY first-boot.service note-again.service /etc/systemd/system/
COPY service.conf /etc/systemd/system/clickhouse-server.service.d/50-local.conf
COPY service.conf /etc/systemd/system/clickhouse-keeper.service.d/50-local.conf
COPY server.xml /etc/clickhouse-server/config.d/00-local.xml
COPY users.xml /etc/clickhouse-server/users.d/00-local.xml
COPY keeper.xml /etc/clickhouse-keeper/keeper_config.d/00-local.xml

RUN chmod 0755 /usr/local/bin/first-boot /usr/local/bin/note-again /usr/local/bin/has-disk /usr/local/bin/cloud-init \
 && rm /etc/clickhouse-server/config.d/docker_related_config.xml \
 && mkdir -p /etc/systemd/system/multi-user.target.wants /var/lib/cloud/data /var/lib/keephouse /var/log/journal \
 && ln -s /etc/systemd/system/first-boot.service /etc/systemd/system/multi-user.target.wants/ \
 && install -d -m 0700 /var/lib/kh-local /var/lib/kh-local/seen /var/lib/kh-local/seen/tags \
 && install -d -o clickhouse -g clickhouse -m 0750 \
      /var/log/clickhouse-server /var/log/clickhouse-keeper /var/lib/clickhouse-keeper

# For `docker logs`.
ENV SYSTEMD_COLORS=0
STOPSIGNAL SIGRTMIN+3
ENTRYPOINT ["/bin/sh", "/usr/local/lib/kh-local/boot"]
CMD []
