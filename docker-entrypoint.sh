#!/bin/sh
set -eu

if [ "${1:-}" = "server" ]; then
  data_dir="/var/lib/minikv/data"
  prev=""
  for arg in "$@"; do
    if [ "$prev" = "--data" ]; then
      data_dir="$arg"
      break
    fi
    prev="$arg"
  done
  if [ ! -f "$data_dir/manifest.json" ]; then
    minikv init "$data_dir"
  fi
fi

exec minikv "$@"
