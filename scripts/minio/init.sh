#!/bin/sh
# MinIO set-up, idempotent (runs on every start): the private assets bucket
# and the scoped account the services use (scripts/minio/assets-policy.json).
# The root user is only for this script and operators.
set -eu
mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
mc mb -p local/smartcourse-assets
mc anonymous set none local/smartcourse-assets
mc admin policy create local smartcourse-assets /opt/minio/assets-policy.json
mc admin user add local "$MINIO_ASSETS_ACCESS_KEY" "$MINIO_ASSETS_SECRET_KEY"
# attach fails when the policy is already attached; check the result instead.
mc admin policy attach local smartcourse-assets --user "$MINIO_ASSETS_ACCESS_KEY" || true
attached=$(mc admin policy entities local --user "$MINIO_ASSETS_ACCESS_KEY")
case "$attached" in
  *smartcourse-assets*) ;;
  *) echo "minio-init: the scoped account has no smartcourse-assets policy" >&2; exit 1 ;;
esac
echo "minio-init: bucket private, scoped account ready"
