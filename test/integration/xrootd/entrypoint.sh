#!/bin/bash
# Start cmsd (cluster members only) and xrootd as the xrootd user.
# Log, spool, pid, and data directories are chowned first: the EL9
# packages leave several of them root-owned, and a volume mount hides
# the paths the RPM created.

set -euo pipefail

role=${XRD_ROLE:-standalone}
name=${XRD_NAME:-xrootd}
case $role in
    manager) cfg=/etc/xrootd/xrootd-manager.cfg ;;
    server) cfg=/etc/xrootd/xrootd-server.cfg ;;
    standalone) cfg=/etc/xrootd/xrootd-standalone.cfg ;;
    *)
        printf 'unknown XRD_ROLE %s\n' "$role" >&2
        exit 1
        ;;
esac

ver=$(xrootd -v 2>&1 || true)
printf '%s\n' "$ver"
printf '%s\n' "$ver" | grep -q '5\.9\.9'

if ! id xrootd >/dev/null 2>&1; then
    groupadd --system xrootd
    useradd --system --gid xrootd --home-dir /var/spool/xrootd --shell /sbin/nologin xrootd
fi
usermod -d /var/spool/xrootd xrootd || true

install -d -o xrootd -g xrootd -m 0755 \
    /var/log/xrootd \
    /var/spool/xrootd \
    /run/xrootd \
    /data \
    /etc/grid-security/xrd \
    /etc/grid-security/certificates
chmod 0755 /data
chown xrootd:xrootd /data

if [[ ! -f /certs/${name}.pem || ! -f /certs/${name}.key ]]; then
    printf 'missing certificate for %s under /certs\n' "$name" >&2
    exit 1
fi
# XRootD refuses a key that is group- or world-readable.
install -o xrootd -g xrootd -m 0400 "/certs/${name}.key" /etc/grid-security/xrd/xrdkey.pem
# Re-sign the certificate with this container's address. A manager
# redirect uses the bridge IP, and rta checks that name against the SAN.
ip=$(hostname -i | awk '{print $1}')
cat > /tmp/san.ext <<EOF
subjectAltName=DNS:${name},IP:${ip}
extendedKeyUsage=serverAuth
keyUsage=digitalSignature,keyEncipherment
basicConstraints=CA:FALSE
EOF
openssl req -new -key "/etc/grid-security/xrd/xrdkey.pem" -out /tmp/xrd.csr -subj "/CN=${name}"
openssl x509 -req -in /tmp/xrd.csr \
    -CA /certs/ca.pem -CAkey /certs/ca.key -CAserial /tmp/ca.srl -CAcreateserial \
    -out /etc/grid-security/xrd/xrdcert.pem -days 30 -extfile /tmp/san.ext
chown xrootd:xrootd /etc/grid-security/xrd/xrdcert.pem
chmod 0644 /etc/grid-security/xrd/xrdcert.pem
rm -f /tmp/xrd.csr /tmp/san.ext /tmp/ca.srl

shopt -s nullglob
hashed=(/certs/hashed/*)
if ((${#hashed[@]} == 0)); then
    printf 'no hashed CA certificates in /certs/hashed\n' >&2
    exit 1
fi
install -o xrootd -g xrootd -m 0644 "${hashed[@]}" /etc/grid-security/certificates/

if [[ -f /certs/ca.pem ]]; then
    install -o root -g root -m 0644 /certs/ca.pem /etc/pki/ca-trust/source/anchors/rta-it-ca.pem
    update-ca-trust
fi

start_cmsd=0
if [[ $role == manager || $role == server ]]; then
    start_cmsd=1
    # cmsd and xrootd share the instance name so the server logs
    # in to the local cmsd. Different names leave cmsd waiting.
    runuser -u xrootd -- cmsd -c "$cfg" -l /var/log/xrootd/cmsd.log -s /run/xrootd/cmsd.pid -n rta &
    cmsd_pid=$!
fi
runuser -u xrootd -- xrootd -c "$cfg" -l /var/log/xrootd/xrootd.log -s /run/xrootd/xrootd.pid -n rta &
xrootd_pid=$!

term() {
    if [[ $start_cmsd == 1 ]]; then
        kill "$cmsd_pid" 2>/dev/null || true
    fi
    kill "$xrootd_pid" 2>/dev/null || true
}
trap term TERM INT

# cmsd writes its pid file after the config loads. Give it a moment,
# then require the process to still be alive.
if [[ $start_cmsd == 1 ]]; then
    sleep 0.5
    if ! kill -0 "$cmsd_pid" 2>/dev/null; then
        printf 'cmsd exited\n' >&2
        cat /var/log/xrootd/cmsd.log >&2 || true
        term
        exit 1
    fi
fi

wait -n
status=$?
term
wait || true
exit "$status"
