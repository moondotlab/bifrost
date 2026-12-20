#!/bin/sh
set -e
APP_DIR=${APP_DIR:-/app/data}
mkdir -p "$APP_DIR"
if [ -f /etc/bifrost/config.json ]; then
  cp /etc/bifrost/config.json "$APP_DIR/config.json"
  if [ -n "$BIFROST_URL" ]; then
    json_url=$(LC_ALL=C awk 'BEGIN {
      for (i = 1; i < 32; i++)
        escapes[sprintf("%c", i)] = sprintf("\\u%04x", i)
      escapes["\\"] = "\\\\"
      escapes["\""] = "\\\""
      url = ENVIRON["BIFROST_URL"]
      for (i = 1; i <= length(url); i++) {
        c = substr(url, i, 1)
        printf "%s", (c in escapes ? escapes[c] : c)
      }
    }')
    escaped_url=$(printf '%s\n' "$json_url" | sed 's/[\\&#]/\\&/g')
    sed -i "s#https://dwoqmoxxxx\.zeabur\.app#${escaped_url}#g" "$APP_DIR/config.json"
  fi
fi
exec /app/docker-entrypoint.sh "$@"
