#!/bin/sh
set -e
APP_DIR=${APP_DIR:-/app/data}
mkdir -p "$APP_DIR"
if [ -f /etc/bifrost/config.json ]; then
  cp /etc/bifrost/config.json "$APP_DIR/config.json"
  if [ -n "$BIFROST_URL" ]; then
    escaped_url=$(printf '%s\n' "$BIFROST_URL" | sed -e 's/[\\"]/\\&/g' -e 's/[\\&#]/\\&/g')
    sed -i "s#https://dwoqmoxxxx.zeabur.app#${escaped_url}#g" "$APP_DIR/config.json"
  fi
fi
exec /app/docker-entrypoint.sh "$@"
