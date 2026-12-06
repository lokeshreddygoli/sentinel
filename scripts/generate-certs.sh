#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="${1:-infra/certificates/generated}"
TARGET="${2:-all}"
DAYS="${CERT_DAYS:-365}"
CA_DAYS="${CA_DAYS:-3650}"
CONTAINER_UID="${CONTAINER_UID:-10001}"
CONTAINER_GID="${CONTAINER_GID:-10001}"
PROMETHEUS_UID="${PROMETHEUS_UID:-65534}"
PROMETHEUS_GID="${PROMETHEUS_GID:-65534}"

if ! command -v openssl >/dev/null 2>&1; then
  echo "ERROR: openssl is required to generate mTLS certificates." >&2
  exit 1
fi

CA_PRIV_DIR="$OUT_DIR/ca-private"
CA_PUB_DIR="$OUT_DIR/ca"
SVC_ROOT_DIR="$OUT_DIR/services"
mkdir -p "$CA_PRIV_DIR" "$CA_PUB_DIR" "$SVC_ROOT_DIR"
chmod 700 "$CA_PRIV_DIR"
chmod 755 "$CA_PUB_DIR" "$SVC_ROOT_DIR"

CA_KEY="$CA_PRIV_DIR/ca.key"
CA_CRT="$CA_PUB_DIR/ca.crt"

ensure_ca() {
  if [[ -f "$CA_CRT" && -f "$CA_KEY" && "$TARGET" != "ca" ]]; then
    chmod 600 "$CA_KEY"
    return
  fi
  echo "Generating Sentinel Root CA in $CA_PRIV_DIR / $CA_PUB_DIR..."
  local ec_tmp="$CA_PRIV_DIR/ca.ec.key"
  openssl ecparam -name prime256v1 -genkey -noout -out "$ec_tmp"
  openssl pkcs8 -topk8 -nocrypt -in "$ec_tmp" -out "$CA_KEY"
  rm -f "$ec_tmp"
  chmod 600 "$CA_KEY"
  openssl req -x509 -new -nodes -key "$CA_KEY" -sha256 -days "$CA_DAYS" \
    -subj "/O=Sentinel/OU=Security/CN=Sentinel-Root-CA" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:1" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -out "$CA_CRT"
  chmod 644 "$CA_CRT"
}

verify_strict_key_mode() {
  local key_file="$1"
  local mode
  if stat -c '%a' "$key_file" >/dev/null 2>&1; then
    mode=$(stat -c '%a' "$key_file")
  else
    mode=$(stat -f '%Lp' "$key_file")
  fi
  local world_bits=$(( 10#${mode} % 10 ))
  local group_bits=$(( (10#${mode} / 10) % 10 ))
  if [[ "$world_bits" -ne 0 ]] || (( (group_bits & 3) != 0 )); then
    echo "ERROR: Refusing insecure private key mode ${mode} on ${key_file}." >&2
    exit 1
  fi
}

issue_cert() {
  local name="$1"
  local spiffe_uri="$2"
  local dns_names="$3"
  local target_uid="${4:-$CONTAINER_UID}"
  local target_gid="${5:-$CONTAINER_GID}"

  local svc_dir="$SVC_ROOT_DIR/$name"
  mkdir -p "$svc_dir"

  echo "Issuing isolated mTLS credentials for $name ($spiffe_uri)..."
  local ext_cfg="$CA_PRIV_DIR/${name}.ext"
  cat >"$ext_cfg" <<EOF
basicConstraints = CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = ${dns_names},URI:${spiffe_uri}
EOF

  local ec_tmp="$CA_PRIV_DIR/${name}.ec.key"
  local csr_tmp="$CA_PRIV_DIR/${name}.csr"
  local key_tmp="$svc_dir/tls.key.new"
  local crt_tmp="$svc_dir/tls.crt.new"

  openssl ecparam -name prime256v1 -genkey -noout -out "$ec_tmp"
  openssl pkcs8 -topk8 -nocrypt -in "$ec_tmp" -out "$key_tmp"
  rm -f "$ec_tmp"

  openssl req -new -key "$key_tmp" -subj "/O=Sentinel/CN=${name}" -out "$csr_tmp"
  openssl x509 -req -in "$csr_tmp" -CA "$CA_CRT" -CAkey "$CA_KEY" -CAcreateserial \
    -out "$crt_tmp" -days "$DAYS" -sha256 -extfile "$ext_cfg"
  rm -f "$csr_tmp" "$ext_cfg"

  local cur_uid
  cur_uid="$(id -u)"
  if [[ "$cur_uid" == "0" ]]; then
    if ! chown "$target_uid:$target_gid" "$svc_dir" "$key_tmp" "$crt_tmp"; then
      rm -f "$key_tmp" "$crt_tmp"
      echo "ERROR: Failed to establish ${target_uid}:${target_gid} ownership on $svc_dir." >&2
      exit 1
    fi
    chmod 750 "$svc_dir"
    chmod 440 "$key_tmp"
    chmod 444 "$crt_tmp"
  elif [[ "$cur_uid" == "$target_uid" ]]; then
    chmod 700 "$svc_dir"
    chmod 400 "$key_tmp"
    chmod 644 "$crt_tmp"
  else
    if ! command -v setfacl >/dev/null 2>&1; then
      rm -f "$key_tmp" "$crt_tmp"
      echo "ERROR: Cannot establish secure private-key access for UID ${target_uid} as non-root UID ${cur_uid} without setfacl. Run as root or pass matching UID." >&2
      exit 1
    fi
    chmod 700 "$svc_dir"
    chmod 400 "$key_tmp"
    chmod 644 "$crt_tmp"
    if ! setfacl -m "u:${target_uid}:rx" -m "o::---" "$svc_dir" || \
       ! setfacl -m "u:${target_uid}:r" -m "g::---" -m "o::---" "$key_tmp"; then
      rm -f "$key_tmp" "$crt_tmp"
      echo "ERROR: setfacl failed to restrict private-key access for UID ${target_uid} on $key_tmp." >&2
      exit 1
    fi
  fi

  verify_strict_key_mode "$key_tmp"
  mv -f "$key_tmp" "$svc_dir/tls.key"
  mv -f "$crt_tmp" "$svc_dir/tls.crt"

  if [[ "$name" == "prometheus" && -n "${SENTINEL_METRICS_PASSWORD:-}" ]]; then
    local pw_tmp="$svc_dir/metrics.password.new"
    printf '%s' "$SENTINEL_METRICS_PASSWORD" >"$pw_tmp"
    if [[ "$(id -u)" == "0" ]]; then
      chown "$target_uid:$target_gid" "$pw_tmp"
      chmod 440 "$pw_tmp"
    elif [[ "$(id -u)" == "$target_uid" ]]; then
      chmod 400 "$pw_tmp"
    else
      chmod 400 "$pw_tmp"
      setfacl -m "u:${target_uid}:r" -m "g::---" -m "o::---" "$pw_tmp"
    fi
    verify_strict_key_mode "$pw_tmp"
    mv -f "$pw_tmp" "$svc_dir/metrics.password"
  fi
}

ensure_ca

case "$TARGET" in
  all|ca)
    issue_cert "arbiter" "spiffe://sentinel/control-plane/arbiter" "DNS:arbiter,DNS:localhost,IP:127.0.0.1"
    issue_cert "tollgate-1" "spiffe://sentinel/gateway/tollgate-1" "DNS:tollgate-1,DNS:localhost,IP:127.0.0.1"
    issue_cert "tollgate-2" "spiffe://sentinel/gateway/tollgate-2" "DNS:tollgate-2,DNS:localhost,IP:127.0.0.1"
    issue_cert "tollgate-3" "spiffe://sentinel/gateway/tollgate-3" "DNS:tollgate-3,DNS:localhost,IP:127.0.0.1"
    issue_cert "tollgate-sidecar" "spiffe://sentinel/gateway/tollgate-sidecar" "DNS:tollgate-sidecar,DNS:localhost,IP:127.0.0.1"
    issue_cert "prometheus" "spiffe://sentinel/monitoring/prometheus" "DNS:prometheus,DNS:localhost,IP:127.0.0.1" "$PROMETHEUS_UID" "$PROMETHEUS_GID"
    ;;
  arbiter)
    issue_cert "arbiter" "spiffe://sentinel/control-plane/arbiter" "DNS:arbiter,DNS:localhost,IP:127.0.0.1"
    ;;
  prometheus)
    issue_cert "prometheus" "spiffe://sentinel/monitoring/prometheus" "DNS:prometheus,DNS:localhost,IP:127.0.0.1" "$PROMETHEUS_UID" "$PROMETHEUS_GID"
    ;;
  tollgate-1|tollgate-2|tollgate-3|tollgate-sidecar)
    issue_cert "$TARGET" "spiffe://sentinel/gateway/${TARGET}" "DNS:${TARGET},DNS:localhost,IP:127.0.0.1"
    ;;
  *)
    echo "Unknown target '$TARGET'. Use all|ca|arbiter|tollgate-1|tollgate-2|tollgate-3|tollgate-sidecar|prometheus" >&2
    exit 1
    ;;
esac

echo "Generated isolated mTLS materials under $OUT_DIR (CA private key isolated in $CA_PRIV_DIR)"
