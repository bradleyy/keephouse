# A fresh Amazon Linux machine, as far as a container can be one. jq and openssl are left out, so the
# bootstrap has to install them.
FROM amazonlinux:2023
RUN dnf -y -q install systemd systemd-udev dbus python3 openssl iproute util-linux shadow-utils gzip procps-ng \
    diffutils findutils e2fsprogs xfsprogs mdadm >/dev/null && dnf clean all -q
RUN mkdir -p /test && openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
    -subj /CN=mock -addext subjectAltName=DNS:ssm.eu-west-1.amazonaws.com -keyout /test/tls.key -out /test/tls.crt 2>/dev/null \
    && cp /test/tls.crt /etc/pki/ca-trust/source/anchors/mock.crt && update-ca-trust && dnf -y -q remove openssl >/dev/null
COPY fake/lsblk /usr/local/bin/
COPY mock-aws.service /etc/systemd/system/
COPY init mock_aws.py hash-data.py disk-cases.sh /test/
# A container has no network card that networkd could wait for.
RUN systemctl enable mock-aws && systemctl mask systemd-networkd-wait-online
