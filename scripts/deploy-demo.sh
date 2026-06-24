#!/usr/bin/env bash
#
# Deploys the HL7 -> JSON Confluent Cloud Flink demo end to end.
#
# Stages:
#   1. Verify prerequisites and authenticate the Confluent CLI
#   2. Create (or reuse) a Confluent Cloud environment
#   3. Create (or reuse) an Enterprise Kafka cluster on GCP
#   4. Create (or reuse) a Flink compute pool
#   5. Create the source and target Kafka topics
#   6. Produce fictitious HL7 sample data into the source topic
#   7. Build the Java UDF (uber JAR) with Maven
#   8. Upload the JAR as a Flink artifact and CREATE FUNCTION
#   9. Run the Flink statement that transforms HL7 -> JSON into the target topic
#
# Usage:
#   cp demo.config.example demo.config   # then edit demo.config
#   ./scripts/deploy-demo.sh             # full deploy
#   ./scripts/deploy-demo.sh --teardown  # delete resources created by this run
#
# Every Confluent CLI invocation here uses `--output json`; flag names can drift
# between CLI versions, so see DEMO.md for the exact CLI version this was built
# against and adjust if a command reports an unknown flag.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONFIG_FILE="${PROJECT_DIR}/demo.config"
STATE_FILE="${PROJECT_DIR}/.demo-state"

# ----------------------------------------------------------------------------- helpers
log()  { printf '\n\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m  ok\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m  !!\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31merror:\033[0m %s\n' "$*" >&2; exit 1; }

need() { command -v "$1" >/dev/null 2>&1 || die "missing required tool: $1"; }

# Persist created resource IDs so --teardown can clean up. The value is shell-quoted
# (%q) so values containing spaces (e.g. a list of topics) round-trip safely when the
# state file is `source`d back in.
save_state() { printf '%s=%q\n' "$1" "$2" >> "$STATE_FILE"; }

require_value() {
  # require_value VALUE "human description"
  [ -n "${1:-}" ] || die "could not determine ${2}"
}

# find_id_by_name NAME CMD...   ->  prints the id of the first resource named NAME
# in the JSON array produced by CMD (which must include --output json). Empty if none.
# Lets the deploy be idempotent: reuse a resource by name instead of recreating it.
find_id_by_name() {
  local name="$1"; shift
  # Confluent CLI list output may be a top-level array, an object with a "data"
  # array, or a single object — normalize all three before filtering by name.
  "$@" 2>/dev/null | jq -r --arg n "$name" '
    (if type=="array" then . else (.data // [.]) end)
    | map(select(.name == $n))
    | .[0].id // empty'
}

# -----------------------------------------------------------------------------
load_config() {
  [ -f "$CONFIG_FILE" ] || die "missing ${CONFIG_FILE} (copy demo.config.example and edit it)"
  # shellcheck source=/dev/null
  source "$CONFIG_FILE"
}

check_prereqs() {
  log "Checking prerequisites"
  need confluent
  need mvn
  need jq
  ok "confluent $(confluent version 2>/dev/null | head -n1 || echo '?'), mvn, jq present"
}

authenticate() {
  log "Authenticating Confluent CLI"
  # NOTE: `confluent login` is interactive (email/password or SSO) and will hang a
  # script waiting on stdin — so we never call it here. Instead, when a Cloud API
  # key/secret is exported via CONFLUENT_CLOUD_API_KEY / CONFLUENT_CLOUD_API_SECRET,
  # the CLI uses them automatically for management commands (no login required).
  if [ -n "${CONFLUENT_CLOUD_API_KEY:-}" ] && [ -n "${CONFLUENT_CLOUD_API_SECRET:-}" ]; then
    ok "using Cloud API key ${CONFLUENT_CLOUD_API_KEY} from demo.config"
  else
    warn "CONFLUENT_CLOUD_API_KEY/SECRET not set; relying on an existing 'confluent login' session"
  fi

  # Probe with a real management call so a missing/expired session fails fast
  # with a clear message instead of surfacing later mid-deploy.
  local probe
  if ! probe="$(confluent environment list --output json 2>&1)"; then
    printf '%s\n' "$probe" >&2
    die "not authenticated. Verify CONFLUENT_CLOUD_API_KEY/SECRET in demo.config are a valid Cloud API key (Console > Cloud API keys), or run 'confluent login' first."
  fi
  ok "authenticated"
}

# ----------------------------------------------------------------------------- env
ensure_environment() {
  log "Environment"
  if [ -n "${ENV_ID:-}" ]; then
    ok "reusing environment ${ENV_ID} (from config)"
  else
    ENV_ID="$(find_id_by_name "${ENV_NAME}" confluent environment list --output json)"
    if [ -n "${ENV_ID}" ]; then
      ok "reusing existing environment ${ENV_ID} (${ENV_NAME})"
    else
      ENV_ID="$(confluent environment create "${ENV_NAME}" --output json | jq -r '.id')"
      require_value "$ENV_ID" "new environment id"
      save_state CREATED_ENV_ID "$ENV_ID"   # only deleted on --teardown
      ok "created environment ${ENV_ID} (${ENV_NAME})"
    fi
    save_state ENV_ID "$ENV_ID"
  fi
  confluent environment use "${ENV_ID}" >/dev/null
}

# ----------------------------------------------------------------------------- cluster
ensure_cluster() {
  local type="${CLUSTER_TYPE:-enterprise}"
  log "Kafka cluster (type: ${type})"
  if [ -n "${CLUSTER_ID:-}" ]; then
    # A pinned ID must actually exist in this environment; otherwise fail clearly
    # instead of silently proceeding (or, on older versions, creating a duplicate).
    if confluent kafka cluster describe "${CLUSTER_ID}" --environment "${ENV_ID}" --output json >/dev/null 2>&1; then
      ok "reusing cluster ${CLUSTER_ID} (from config)"
    else
      die "CLUSTER_ID='${CLUSTER_ID}' not found in environment '${ENV_ID}'. Check demo.config (right ID and matching ENV_ID), or clear CLUSTER_ID to auto-create/reuse by name."
    fi
  elif CLUSTER_ID="$(find_id_by_name "${CLUSTER_NAME}" confluent kafka cluster list --environment "${ENV_ID}" --output json)" && [ -n "${CLUSTER_ID}" ]; then
    save_state CLUSTER_ID "$CLUSTER_ID"
    ok "reusing existing cluster ${CLUSTER_ID} (${CLUSTER_NAME})"
  else
    # Build create args, adding type-specific flags. Dedicated clusters require --cku.
    local -a create_args=(--type "${type}" --cloud "${CLOUD}" --region "${REGION}"
                          --environment "${ENV_ID}" --output json)
    if [ "${type}" = "dedicated" ]; then
      create_args+=(--cku "${CLUSTER_CKU:-1}")
    fi
    CLUSTER_ID="$(confluent kafka cluster create "${CLUSTER_NAME}" "${create_args[@]}" | jq -r '.id')"
    require_value "$CLUSTER_ID" "new cluster id"
    save_state CLUSTER_ID "$CLUSTER_ID"
    save_state CREATED_CLUSTER_ID "$CLUSTER_ID"   # only deleted on --teardown
    ok "created ${type} cluster ${CLUSTER_ID} (${CLUSTER_NAME}) — provisioning may take several minutes"
  fi
  confluent kafka cluster use "${CLUSTER_ID}" >/dev/null

  # Wait for the cluster to become provisioned before producing.
  log "Waiting for cluster ${CLUSTER_ID} to be ready"
  for _ in $(seq 1 60); do
    local status
    status="$(confluent kafka cluster describe "${CLUSTER_ID}" --environment "${ENV_ID}" --output json | jq -r '.status // .phase // empty')"
    if [ "$status" = "UP" ] || [ "$status" = "RUNNING" ] || [ "$status" = "PROVISIONED" ]; then
      ok "cluster ready (${status})"; return
    fi
    printf '.'; sleep 15
  done
  warn "cluster not confirmed ready; continuing (it may still be provisioning)"
}

ensure_cluster_api_key() {
  log "Cluster API key (for producing sample data)"
  # A key's secret is only shown once at creation and cannot be retrieved later, so
  # reuse is only possible when BOTH the key and secret are supplied in demo.config.
  if [ -n "${CLUSTER_API_KEY:-}" ] && [ -n "${CLUSTER_API_SECRET:-}" ]; then
    CLUSTER_KEY="${CLUSTER_API_KEY}"
    CLUSTER_SECRET="${CLUSTER_API_SECRET}"
    ok "reusing cluster api key ${CLUSTER_KEY} (from config)"
    return
  fi
  if [ -n "${CLUSTER_API_KEY:-}" ] && [ -z "${CLUSTER_API_SECRET:-}" ]; then
    warn "CLUSTER_API_KEY set without CLUSTER_API_SECRET; cannot reuse (secret is not retrievable). Creating a new key."
  fi
  local out
  out="$(confluent api-key create --resource "${CLUSTER_ID}" --environment "${ENV_ID}" --output json)"
  CLUSTER_KEY="$(echo "$out" | jq -r '.api_key // .key')"
  CLUSTER_SECRET="$(echo "$out" | jq -r '.api_secret // .secret')"
  require_value "$CLUSTER_KEY" "cluster api key"
  # Persist BOTH key and secret — the secret is only available now, at creation time.
  save_state CLUSTER_API_KEY "$CLUSTER_KEY"
  save_state CLUSTER_API_SECRET "$CLUSTER_SECRET"
  save_state CREATED_CLUSTER_API_KEY "$CLUSTER_KEY"   # only deleted on --teardown
  confluent api-key use "${CLUSTER_KEY}" --resource "${CLUSTER_ID}" >/dev/null
  ok "created and selected api key ${CLUSTER_KEY}"
  warn "To reuse this key on future runs, add to demo.config:"
  warn "  CLUSTER_API_KEY=\"${CLUSTER_KEY}\""
  warn "  CLUSTER_API_SECRET=\"${CLUSTER_SECRET}\""
}

# ----------------------------------------------------------------------------- topics
ensure_topics() {
  log "Topics"
  local created=""
  for topic in "${SOURCE_TOPIC}" "${TARGET_TOPIC}"; do
    if confluent kafka topic describe "${topic}" --cluster "${CLUSTER_ID}" --environment "${ENV_ID}" >/dev/null 2>&1; then
      ok "topic ${topic} already exists"
    else
      confluent kafka topic create "${topic}" --cluster "${CLUSTER_ID}" --environment "${ENV_ID}" >/dev/null
      created="${created} ${topic}"
      ok "created topic ${topic}"
    fi
  done
  # Record only topics this run created, so teardown won't delete pre-existing ones.
  [ -n "${created# }" ] && save_state CREATED_TOPICS "${created# }" || true
}

# ----------------------------------------------------------------------------- sample data
produce_sample_data() {
  log "Producing ${SAMPLE_COUNT} sample HL7 records to ${SOURCE_TOPIC}"
  bash "${SCRIPT_DIR}/generate-hl7-data.sh" "${SAMPLE_COUNT}" \
    | confluent kafka topic produce "${SOURCE_TOPIC}" \
        --cluster "${CLUSTER_ID}" --environment "${ENV_ID}" \
        --api-key "${CLUSTER_KEY}" --api-secret "${CLUSTER_SECRET}"
  ok "sample data produced"
}

# ----------------------------------------------------------------------------- build
build_udf() {
  log "Building UDF JAR with Maven"
  ( cd "${PROJECT_DIR}" && mvn -q -DskipTests=false package )
  JAR_PATH="$(ls "${PROJECT_DIR}"/target/hl7-to-json-udf-*.jar | head -n1)"
  require_value "$JAR_PATH" "built jar path"
  ok "built ${JAR_PATH}"
}

# ----------------------------------------------------------------------------- compute pool
ensure_compute_pool() {
  log "Flink compute pool"
  if [ -n "${COMPUTE_POOL_ID:-}" ]; then
    ok "reusing compute pool ${COMPUTE_POOL_ID} (from config)"
  elif COMPUTE_POOL_ID="$(find_id_by_name "${COMPUTE_POOL_NAME}" confluent flink compute-pool list --environment "${ENV_ID}" --output json)" && [ -n "${COMPUTE_POOL_ID}" ]; then
    save_state COMPUTE_POOL_ID "$COMPUTE_POOL_ID"
    ok "reusing existing compute pool ${COMPUTE_POOL_ID} (${COMPUTE_POOL_NAME})"
  else
    COMPUTE_POOL_ID="$(confluent flink compute-pool create "${COMPUTE_POOL_NAME}" \
      --cloud "${CLOUD}" --region "${REGION}" --max-cfu "${MAX_CFU}" \
      --environment "${ENV_ID}" --output json | jq -r '.id')"
    require_value "$COMPUTE_POOL_ID" "new compute pool id"
    save_state COMPUTE_POOL_ID "$COMPUTE_POOL_ID"
    save_state CREATED_COMPUTE_POOL_ID "$COMPUTE_POOL_ID"   # only deleted on --teardown
    ok "created compute pool ${COMPUTE_POOL_ID}"
  fi

  log "Waiting for compute pool ${COMPUTE_POOL_ID} to be ready"
  for _ in $(seq 1 40); do
    local status
    status="$(confluent flink compute-pool describe "${COMPUTE_POOL_ID}" --environment "${ENV_ID}" --output json | jq -r '.status // .phase // empty')"
    if [ "$status" = "PROVISIONED" ] || [ "$status" = "RUNNING" ] || [ "$status" = "UP" ]; then
      ok "compute pool ready (${status})"; return
    fi
    printf '.'; sleep 15
  done
  warn "compute pool not confirmed ready; continuing"
}

# ----------------------------------------------------------------------------- artifact + function
upload_artifact() {
  log "Flink artifact (UDF JAR)"
  local out
  # Artifact names must be unique per Cloud/Region/Environment, so reuse an existing
  # one by name instead of failing on re-runs. (To push changed UDF code, either
  # delete the artifact first or bump ARTIFACT_NAME in demo.config.)
  if [ -n "${ARTIFACT_ID:-}" ]; then
    ok "reusing artifact ${ARTIFACT_ID} (from config)"
  elif ARTIFACT_ID="$(find_id_by_name "${ARTIFACT_NAME}" confluent flink artifact list --cloud "${CLOUD}" --region "${REGION}" --environment "${ENV_ID}" --output json)" && [ -n "${ARTIFACT_ID}" ]; then
    save_state ARTIFACT_ID "$ARTIFACT_ID"
    ok "reusing existing artifact ${ARTIFACT_ID} (${ARTIFACT_NAME})"
  else
    out="$(confluent flink artifact create "${ARTIFACT_NAME}" \
      --artifact-file "${JAR_PATH}" \
      --cloud "${CLOUD}" --region "${REGION}" \
      --environment "${ENV_ID}" --output json)"
    ARTIFACT_ID="$(echo "$out" | jq -r '.id // .api_version // empty')"
    require_value "$ARTIFACT_ID" "uploaded artifact id"
    save_state ARTIFACT_ID "$ARTIFACT_ID"
    save_state CREATED_ARTIFACT_ID "$ARTIFACT_ID"   # only deleted on --teardown
    ok "uploaded artifact ${ARTIFACT_ID} (${ARTIFACT_NAME})"
  fi

  # Resolve the version string to reference in CREATE FUNCTION
  # (confluent-artifact://<id>/<version>).
  ARTIFACT_VERSION="$(confluent flink artifact describe "${ARTIFACT_ID}" \
    --cloud "${CLOUD}" --region "${REGION}" --environment "${ENV_ID}" --output json 2>/dev/null \
    | jq -r '.version // (.versions | if type=="array" then (.[-1].version // .[-1]) else empty end) // empty')"
  [ -n "${ARTIFACT_VERSION}" ] && [ "${ARTIFACT_VERSION}" != "null" ] || ARTIFACT_VERSION="1"
  ok "artifact ${ARTIFACT_ID} version ${ARTIFACT_VERSION}"
}

# Confluent Flink statement names must be lowercase alphanumeric + hyphens, must
# start with an alphanumeric, and must be unique. Sanitize any label into a valid,
# unique statement name (a timestamp suffix avoids collisions across re-runs).
sanitize_stmt_name() {
  local s
  s="$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]' \
        | sed -E 's/[^a-z0-9-]+/-/g; s/-+/-/g; s/^-+//; s/-+$//')"
  printf '%s-%s' "$s" "$(date +%Y%m%d%H%M%S)"
}

# Create a Flink statement and block until it is running/completed (or failed) using
# the CLI's native --wait. Returns non-zero if the statement fails. Sets
# LAST_STMT_NAME to the (sanitized) name used. --cloud/--region pin the Flink endpoint.
run_flink_sql() {
  local label="$1" sql="$2"
  LAST_STMT_NAME="$(sanitize_stmt_name "$label")"
  confluent flink statement create "${LAST_STMT_NAME}" \
    --sql "${sql}" \
    --compute-pool "${COMPUTE_POOL_ID}" \
    --database "${CLUSTER_ID}" \
    --cloud "${CLOUD}" --region "${REGION}" \
    --environment "${ENV_ID}" \
    --wait \
    --output json
}

create_function() {
  log "Registering UDF as Flink function ${FUNCTION_NAME}"
  # CREATE FUNCTION is DDL; --wait (in run_flink_sql) blocks until it completes,
  # so the transform below can safely reference the function right after.
  local sql
  sql="CREATE FUNCTION IF NOT EXISTS \`${FUNCTION_NAME}\` AS '${UDF_CLASS}' USING JAR 'confluent-artifact://${ARTIFACT_ID}/${ARTIFACT_VERSION}';"
  if run_flink_sql "create-${FUNCTION_NAME}" "$sql" >/dev/null; then
    save_state STMT_CREATE_FUNCTION "$LAST_STMT_NAME"
    ok "function ${FUNCTION_NAME} registered"
  else
    warn "CREATE FUNCTION reported an issue (it may already exist) — review with 'confluent flink statement list'"
  fi
}

start_transform() {
  log "Starting HL7 -> JSON transform statement"
  # Both topics are schema-less, so CC Flink models them as (key BYTES, val BYTES).
  # The SELECT must therefore match that two-column sink:
  #   - DECODE(val,'UTF-8')        : source HL7 bytes -> STRING for the UDF
  #   - ${FUNCTION_NAME}(...)      : STRING HL7 -> JSON STRING (default hl7_to_json_full)
  #   - ENCODE(...,'UTF-8')        : JSON STRING -> BYTES for the sink 'val'
  #   - key                  : passed through unchanged
  local sql
  sql="INSERT INTO \`${TARGET_TOPIC}\`
       SELECT \`key\`,
              ENCODE(\`${FUNCTION_NAME}\`(DECODE(\`val\`, 'UTF-8')), 'UTF-8')
       FROM \`${SOURCE_TOPIC}\`;"
  warn "Assumes the standard schema-less topic layout (key BYTES, val BYTES). If your"
  warn "topics carry a registered schema, the columns differ — adjust this SELECT or"
  warn "run it manually in 'confluent flink shell' (see DEMO.md)."
  if run_flink_sql "transform-hl7-to-json" "$sql" >/dev/null; then
    save_state STMT_TRANSFORM "$LAST_STMT_NAME"
    ok "transform statement submitted (${LAST_STMT_NAME})"
  else
    warn "transform statement reported an issue — inspect with 'confluent flink statement list'"
  fi
}

# ----------------------------------------------------------------------------- teardown
# Deletes ONLY what this script created, tracked via CREATED_* markers in .demo-state.
# Anything reused or pinned in demo.config has no CREATED_* marker, so it is preserved.
# Deletion runs in reverse-dependency order. ENV_ID here comes from .demo-state/config
# and is used only as the --environment context for deletes; the environment itself is
# removed only when CREATED_ENV_ID is set.
teardown() {
  [ -f "$STATE_FILE" ] || die "no ${STATE_FILE}; nothing recorded to tear down"
  log "Tearing down resources this run created (from ${STATE_FILE})"
  # shellcheck source=/dev/null
  source "$STATE_FILE"

  local env_ctx="${CREATED_ENV_ID:-${ENV_ID:-}}"

  # Flink statements (independent resources — they keep running and cost money).
  for stmt in "${STMT_TRANSFORM:-}" "${STMT_CREATE_FUNCTION:-}"; do
    [ -n "$stmt" ] && confluent flink statement delete "$stmt" \
        --cloud "${CLOUD}" --region "${REGION}" --environment "${env_ctx}" --force 2>/dev/null \
      && ok "deleted statement ${stmt}" || true
  done

  # Flink UDF artifact.
  [ -n "${CREATED_ARTIFACT_ID:-}" ] && confluent flink artifact delete "${CREATED_ARTIFACT_ID}" \
      --cloud "${CLOUD}" --region "${REGION}" --environment "${env_ctx}" --force 2>/dev/null \
    && ok "deleted artifact ${CREATED_ARTIFACT_ID}" || true

  # Topics we created (only relevant when the cluster is being kept; if the cluster is
  # also deleted below, these deletes are harmless no-ops).
  if [ -n "${CREATED_TOPICS:-}" ] && [ -n "${CLUSTER_ID:-}" ]; then
    for topic in ${CREATED_TOPICS}; do
      confluent kafka topic delete "$topic" --cluster "${CLUSTER_ID}" --environment "${env_ctx}" --force 2>/dev/null \
        && ok "deleted topic ${topic}" || true
    done
  fi

  # Cluster API key we created.
  [ -n "${CREATED_CLUSTER_API_KEY:-}" ] && confluent api-key delete "${CREATED_CLUSTER_API_KEY}" --force 2>/dev/null \
    && ok "deleted api key ${CREATED_CLUSTER_API_KEY}" || true

  # Compute pool, cluster, environment — only if THIS script created them.
  [ -n "${CREATED_COMPUTE_POOL_ID:-}" ] && confluent flink compute-pool delete "${CREATED_COMPUTE_POOL_ID}" --environment "${env_ctx}" --force 2>/dev/null \
    && ok "deleted pool ${CREATED_COMPUTE_POOL_ID}" || true
  [ -n "${CREATED_CLUSTER_ID:-}" ] && confluent kafka cluster delete "${CREATED_CLUSTER_ID}" --environment "${env_ctx}" --force 2>/dev/null \
    && ok "deleted cluster ${CREATED_CLUSTER_ID}" || true
  [ -n "${CREATED_ENV_ID:-}" ] && confluent environment delete "${CREATED_ENV_ID}" --force 2>/dev/null \
    && ok "deleted environment ${CREATED_ENV_ID}" || true

  # Report what was intentionally preserved.
  [ -z "${CREATED_ENV_ID:-}" ] && [ -n "${ENV_ID:-}" ]         && warn "kept environment ${ENV_ID} (reused/pinned, not created by this run)" || true
  [ -z "${CREATED_CLUSTER_ID:-}" ] && [ -n "${CLUSTER_ID:-}" ] && warn "kept cluster ${CLUSTER_ID} (reused/pinned, not created by this run)" || true
  [ -z "${CREATED_COMPUTE_POOL_ID:-}" ] && [ -n "${COMPUTE_POOL_ID:-}" ] && warn "kept compute pool ${COMPUTE_POOL_ID} (reused/pinned, not created by this run)" || true

  rm -f "$STATE_FILE"
  ok "teardown complete"
}

# ----------------------------------------------------------------------------- main
main() {
  load_config
  if [ "${1:-}" = "--teardown" ]; then
    check_prereqs; authenticate; teardown; exit 0
  fi

  : > "$STATE_FILE"   # start a fresh state record for this run
  check_prereqs
  authenticate
  ensure_environment
  ensure_cluster
  ensure_cluster_api_key
  ensure_topics
  produce_sample_data
  build_udf
  ensure_compute_pool
  upload_artifact
  create_function
  start_transform

  log "Done"
  cat <<EOF

Environment : ${ENV_ID}
Cluster     : ${CLUSTER_ID}
Compute pool: ${COMPUTE_POOL_ID}
Source topic: ${SOURCE_TOPIC}
Target topic: ${TARGET_TOPIC}
Function    : ${FUNCTION_NAME}

Verify results (see DEMO.md for detail):
  confluent kafka topic consume ${TARGET_TOPIC} --from-beginning \\
    --cluster ${CLUSTER_ID} --environment ${ENV_ID}

Tear down everything created by this run:
  ${SCRIPT_DIR}/deploy-demo.sh --teardown
EOF
}

main "$@"
