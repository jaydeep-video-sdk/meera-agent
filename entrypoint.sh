#!/usr/bin/env bash
set -e

# Decode service account JSON from base64 secret (fastest/safest way)
if [[ -n "${GSA_JSON_B64:-}" ]]; then
  mkdir -p /secrets
  echo "$GSA_JSON_B64" | base64 -d > /secrets/sa.json
  export GOOGLE_APPLICATION_CREDENTIALS="/secrets/sa.json"
fi

# Start the web app (threads + no timeout for long sessions)
exec gunicorn --bind 0.0.0.0:${PORT:-8080} --workers 1 --threads 8 --timeout 0 app:app
