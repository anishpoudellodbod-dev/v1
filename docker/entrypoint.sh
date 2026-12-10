#!/usr/bin/env bash
set -euo pipefail

KEY_DIR="${JWT_KEYS_DIR:-/app/keys}"
PRIV_KEY="${KEY_DIR}/private.pem"
PUB_KEY="${KEY_DIR}/public.pem"

mkdir -p "${KEY_DIR}" "${UPLOAD_DIR:-/app/uploads}" /app/logs

if [[ ! -s "${PRIV_KEY}" || ! -s "${PUB_KEY}" ]]; then
  echo "Generating 2048-bit RSA PKCS#8 JWT keypair in ${KEY_DIR}..."
  openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "${PRIV_KEY}"
  openssl rsa -pubout -in "${PRIV_KEY}" -out "${PUB_KEY}"
  chmod 600 "${PRIV_KEY}"
  chmod 644 "${PUB_KEY}"
fi

ln -sf "${PRIV_KEY}" /app/private.pem
ln -sf "${PUB_KEY}" /app/public.pem

exec "$@"
