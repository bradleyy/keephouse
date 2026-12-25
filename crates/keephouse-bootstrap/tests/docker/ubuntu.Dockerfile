# A fresh Ubuntu machine, as far as a container can be one. curl, jq, gpg and openssl are left out, so
# the bootstrap has to install them. python3 is there for the mock of AWS.
FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
    systemd systemd-sysv udev dbus python3 openssl iproute2 needrestart e2fsprogs xfsprogs mdadm fdisk >/dev/null && apt-get clean
RUN mkdir -p /test /usr/local/share/ca-certificates && openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
    -subj /CN=mock -addext subjectAltName=DNS:ssm.eu-west-1.amazonaws.com -keyout /test/tls.key -out /test/tls.crt 2>/dev/null \
    && cp /test/tls.crt /usr/local/share/ca-certificates/mock.crt && apt-get purge -y -qq openssl >/dev/null
COPY fake/lsblk /usr/local/bin/
COPY mock-aws.service /etc/systemd/system/
COPY init mock_aws.py hash-data.py disk-cases.sh /test/
RUN systemctl enable mock-aws
