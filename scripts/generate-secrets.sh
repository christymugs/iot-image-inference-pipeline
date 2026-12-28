#!/usr/bin/env bash
# Copy an env template, filling every empty value with a random password.
set -euo pipefail
template=$1 target=$2
if [ -e "$target" ]; then
  echo "$target already exists, keeping it"
  exit 0
fi
umask 077
while IFS= read -r line; do
  if [[ $line =~ ^[A-Z_]+=$ ]]; then
    line+=$(openssl rand -hex 24)
  fi
  printf '%s\n' "$line"
done <"$template" >"$target"
echo "Created $target"
