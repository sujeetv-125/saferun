#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

ENV_FILE=".env"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "error: .env not found in $REPO_ROOT" >&2
  exit 1
fi

if ! git check-ignore -q "$ENV_FILE"; then
  echo "error: .env is not gitignored; refusing to write OPERATOR_PASSWORD_HASH" >&2
  exit 1
fi

IFS= read -rs -p "New operator password: " pw1
echo >&2
IFS= read -rs -p "Confirm operator password: " pw2
echo >&2

if [[ "$pw1" != "$pw2" ]]; then
  unset pw1 pw2
  echo "error: passwords do not match" >&2
  exit 1
fi

if ! pw_hash="$(printf '%s\n' "$pw1" | docker compose exec -T api python -m saferun.devtools hash-password)"; then
  unset pw1 pw2
  echo "error: failed to hash password; .env left unchanged" >&2
  exit 1
fi

unset pw1 pw2
pw_hash="${pw_hash%$'\r'}"

if [[ ! "$pw_hash" =~ ^scrypt:[0-9]+:[0-9]+:[0-9]+:[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+$ ]]; then
  unset pw_hash
  echo "error: hash command returned unexpected output; .env left unchanged" >&2
  exit 1
fi

tmp_env="$(mktemp "$REPO_ROOT/.env.tmp.XXXXXX")"
trap 'rm -f "$tmp_env"' EXIT
chmod 600 "$tmp_env"

printf '%s' "$pw_hash" | python3 -c '
import sys

src_path, dst_path = sys.argv[1], sys.argv[2]
new_hash = sys.stdin.read()
new_line = f"OPERATOR_PASSWORD_HASH={new_hash}\n"

with open(src_path, "r", encoding="utf-8", newline="") as f:
    lines = f.readlines()

replaced = False
out = []
for line in lines:
    if line.startswith("OPERATOR_PASSWORD_HASH="):
        if not replaced:
            out.append(new_line)
            replaced = True
    else:
        out.append(line)

if not replaced:
    if out and not out[-1].endswith("\n"):
        out[-1] += "\n"
    out.append(new_line)

with open(dst_path, "w", encoding="utf-8", newline="") as f:
    f.writelines(out)
' "$ENV_FILE" "$tmp_env"

unset pw_hash
chmod 600 "$tmp_env"
mv "$tmp_env" "$ENV_FILE"
chmod 600 "$ENV_FILE"

docker compose up -d --force-recreate --wait api
echo "Operator password hash updated in .env (mode 600) and api service recreated."
