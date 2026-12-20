#!/usr/bin/env bash
set -euo pipefail

if [[ -f /app/.env ]]; then
  set -a
  # shellcheck disable=SC1091
  source /app/.env
  set +a
fi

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

export PROXY_PORT="${PROXY_PORT:-5001}"
export BACKEND_PORT="${BACKEND_PORT:-5002}"

if [[ "${BACKEND_PORT}" == "${PROXY_PORT}" ]]; then
  BACKEND_PORT=$((PROXY_PORT + 1))
  export BACKEND_PORT
fi

export APP_HOST="127.0.0.1"
export APP_PORT="${BACKEND_PORT}"

BACKEND_PID=""
HAPROXY_PID=""

shutdown() {
  local sig="${1:-TERM}"
  if [[ -n "${HAPROXY_PID}" ]]; then
    kill -USR1 "${HAPROXY_PID}" 2>/dev/null || true
    wait "${HAPROXY_PID}" 2>/dev/null || true
  fi
  if [[ -n "${BACKEND_PID}" ]]; then
    kill "-${sig}" "${BACKEND_PID}" 2>/dev/null || true
    wait "${BACKEND_PID}" 2>/dev/null || true
  fi
  exit 0
}

trap 'shutdown TERM' TERM
trap 'shutdown INT' INT

"$@" &
BACKEND_PID=$!

haproxy -f /app/haproxy.cfg -db &
HAPROXY_PID=$!

status=0
wait -n "${BACKEND_PID}" "${HAPROXY_PID}" || status=$?

kill -TERM "${HAPROXY_PID}" "${BACKEND_PID}" 2>/dev/null || true
wait 2>/dev/null || true

if [[ "${status}" -eq 0 ]]; then
  exit 1
fi
exit "${status}"
