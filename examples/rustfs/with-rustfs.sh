#!/usr/bin/env bash
# Runs a command against a throwaway RustFS server:
#
#   examples/rustfs/with-rustfs.sh python examples/rustfs/demo.py
#
# The server listens on a free loopback port. The command finds it through
# RUSTFS_ENDPOINT, RUSTFS_BUCKET, RUSTFS_ACCESS_KEY and RUSTFS_SECRET_KEY. The
# container and its data are removed afterwards.
set -euo pipefail

IMAGE=${RUSTFS_IMAGE:-rustfs/rustfs:1.1.0}
export RUSTFS_ACCESS_KEY=OSIDEMOKEY RUSTFS_SECRET_KEY=osi-demo-secret RUSTFS_BUCKET=osi-demo

[[ $# -gt 0 ]] || { echo "usage: $0 COMMAND [ARG...]" >&2; exit 2; }

ID=$(docker run -d --rm -p 127.0.0.1::9000 \
  -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY -e RUSTFS_CONSOLE_ENABLE=false "$IMAGE")
trap 'docker rm -f -v "$ID" >/dev/null 2>&1 || true' EXIT
RUSTFS_ENDPOINT="http://$(docker port "$ID" 9000/tcp | head -n1)"
export RUSTFS_ENDPOINT

# Creating a bucket is outside the OSI ABI, so sign that one request with curl.
# Right after startup the server may still refuse it, hence the loop.
for _ in $(seq 60); do
  if curl -fsS -o /dev/null -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user "$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY" "$RUSTFS_ENDPOINT/$RUSTFS_BUCKET" 2>/dev/null; then
    ready=1; break
  fi
  sleep 0.5
done
if [[ -z "${ready:-}" ]]; then
  echo "RustFS did not become ready:" >&2; docker logs "$ID" >&2 || true; exit 1
fi

"$@"
