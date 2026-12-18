#!/bin/bash
# Write a test CA, hashed IGTF-style link, and server certificates
# for the issuer and the XRootD hosts. Existing files are left in
# place so a re-run keeps the same keys.

set -euo pipefail

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
dest=${1:-$root/pki}
mkdir -p "$dest/hashed"
if [[ ! -f $dest/ca.pem ]]; then
    openssl req -x509 -newkey rsa:2048 -nodes \
        -keyout "$dest/ca.key" -out "$dest/ca.pem" -days 30 \
        -subj "/CN=rta-it-ca"
    chmod 644 "$dest/ca.pem" "$dest/ca.key"
fi
hash=$(openssl x509 -in "$dest/ca.pem" -noout -hash)
rm -f "$dest/hashed"/*
cp "$dest/ca.pem" "$dest/hashed/${hash}.0"
chmod 644 "$dest/hashed/${hash}.0"

gen() {
    local name=$1
    if [[ -f $dest/${name}.pem && -f $dest/${name}.key ]]; then
        return 0
    fi
    openssl req -newkey rsa:2048 -nodes \
        -keyout "$dest/${name}.key" -out "$dest/${name}.csr" \
        -subj "/CN=${name}"
    cat > "$dest/${name}.ext" <<EOF
subjectAltName=DNS:${name}
extendedKeyUsage=serverAuth
keyUsage=digitalSignature,keyEncipherment
basicConstraints=CA:FALSE
EOF
    openssl x509 -req -in "$dest/${name}.csr" \
        -CA "$dest/ca.pem" -CAkey "$dest/ca.key" -CAcreateserial \
        -out "$dest/${name}.pem" -days 30 -extfile "$dest/${name}.ext"
    # 644 so the nobody user in the issuer container can read the key.
    # The XRootD entrypoint copies its own key to mode 640.
    chmod 644 "$dest/${name}.pem" "$dest/${name}.key"
    rm -f "$dest/${name}.csr" "$dest/${name}.ext"
}

gen issuer
gen xrd-a
gen xrd-b
gen xrd-redir
gen slow
chmod 644 "$dest/ca.key"
