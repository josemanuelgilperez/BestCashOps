#!/usr/bin/env bash
# Deploy only an already-built static preview, never the public wholesale site.
set -euo pipefail
storefront_dir="$(cd "$(dirname "$0")" && pwd)"
preview_dir="$storefront_dir/preview"
release_id="$(date -u +%Y%m%dT%H%M%SZ)"
remote_root=/srv/bestcash/previews/ventadelotes
host=root@82.223.203.117
python3 "$storefront_dir/validate.py" --source "$storefront_dir/source-snapshot" --output "$preview_dir"
archive="$(mktemp /tmp/bestcash-preview.XXXXXX)"
trap 'rm -f "$archive"' EXIT
tar -czf "$archive" -C "$preview_dir" .
ssh -o BatchMode=yes "$host" "mkdir -p '$remote_root/releases/$release_id'"
rsync -az -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' "$archive" "$host:$remote_root/releases/$release_id.tar.gz"
ssh -o BatchMode=yes "$host" "set -e; tar -xzf '$remote_root/releases/$release_id.tar.gz' -C '$remote_root/releases/$release_id'; ln -sfn '$remote_root/releases/$release_id' '$remote_root/current-next'; mv -Tf '$remote_root/current-next' '$remote_root/current'"
printf 'Preview: https://recepcion.bestcash.es/pruebas-lotes/\n'
