# The rest of the world for a cluster under test: a package repository, a load balancer and its clients.
FROM ubuntu:24.04
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends python3 curl ca-certificates dpkg-dev util-linux >/dev/null && rm -rf /var/lib/apt/lists/*
WORKDIR /repo
ARG VERSIONS
RUN set -e; arch=$(dpkg --print-architecture); for v in $VERSIONS; do for p in server client common-static keeper; do \
      curl -fsSO --retry 5 "https://packages.clickhouse.com/deb/pool/main/c/clickhouse/clickhouse-${p}_${v}_${arch}.deb"; done; done; \
    mkdir -p /tmp/backup/DEBIAN; \
    printf 'Package: clickhouse-backup\nVersion: 2.6.1\nArchitecture: all\nMaintainer: nobody <nobody@example.com>\nDescription: stands in for a tool with a similar name\n' >/tmp/backup/DEBIAN/control; \
    dpkg-deb -b /tmp/backup /repo/clickhouse-backup_2.6.1_all.deb; \
    dpkg-scanpackages --multiversion . >Packages
# Containers of the nodes may not make a network namespace, so configurations are tried here.
RUN set -e; apt-get update -qq; DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends iproute2 >/dev/null; \
    useradd --system clickhouse; dpkg-deb -x "$(ls clickhouse-common-static_* | head -n 1)" /; \
    for v in $VERSIONS; do mkdir -p "/var/cache/keephouse/$v"; ln -s /repo/*_"$v"_*.deb "/var/cache/keephouse/$v/"; done
COPY client.sh /client.sh
CMD ["python3", "-m", "http.server", "80", "--directory", "/repo"]
