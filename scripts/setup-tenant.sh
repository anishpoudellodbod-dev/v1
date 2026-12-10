#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

usage() {
  cat <<'EOF'
Provision an empty PostgreSQL database (or add a new tenant) with schema, RLS,
BillingEntityResource, BranchResource (Main + Esewa), BillingRuleResource (FEE_HEAD + BILLING_RULE),
SettingResource (unified + fiscal-year-management), VehicleCategoryResource,
UserResource (SuperAdmin + TenantAdmin), and PermissionResource (v1.0 policies + Admin 1:1).

Usage:
  scripts/setup-tenant.sh [--local] --tenant <NAME> [SETUP OPTIONS...]

Modes:
  (default)   Run inside the Docker backend container on DOCKER_POSTGRES_NETWORK
              (connects to local-only Postgres container via Docker DNS, no IP needed).
              Uses ENV_FILE if set (defaults to .env.docker if present).
  --local     Run locally using target/release/v1 (or cargo run --bin v1 --).

Examples:
  # Docker mode against fresh local-only Postgres container:
  scripts/setup-tenant.sh \
    --tenant "Narayani Sangh" \
    --admin-email admin@narayanisangh.org \
    --admin-password "StrongPassword@123" \
    --fiscal-year 2083/84

  # Dry-run preview locally (does not require Postgres):
  scripts/setup-tenant.sh --local --tenant "Narayani Sangh" --dry-run

  # Show all backend setup flags:
  scripts/setup-tenant.sh --local --help
EOF
}

LOCAL_MODE=false
PASS_ARGS=()

for arg in "$@"; do
  case "${arg}" in
    --local)
      LOCAL_MODE=true
      ;;
    *)
      PASS_ARGS+=("${arg}")
      ;;
  esac
done

if [[ ${#PASS_ARGS[@]} -eq 0 ]]; then
  usage
  exit 1
fi

for arg in "${PASS_ARGS[@]}"; do
  if [[ "${arg}" == "--help" || "${arg}" == "-h" ]]; then
    if [[ "${LOCAL_MODE}" == "true" ]]; then
      break
    fi
    usage
    exit 0
  fi
done

if [[ "${LOCAL_MODE}" == "true" ]]; then
  if [[ -x "${REPO_ROOT}/target/release/v1" ]]; then
    exec "${REPO_ROOT}/target/release/v1" --setup-tenant "${PASS_ARGS[@]}"
  else
    exec cargo run --bin v1 -- --setup-tenant "${PASS_ARGS[@]}"
  fi
else
  ENV_FILE="${ENV_FILE:-.env.docker}"
  COMPOSE_ARGS=()
  if [[ -f "${ENV_FILE}" ]]; then
    COMPOSE_ARGS+=(--env-file "${ENV_FILE}")
  fi
  exec docker compose "${COMPOSE_ARGS[@]}" run --rm --no-deps backend /app/v1 --setup-tenant "${PASS_ARGS[@]}"
fi
