#!/usr/bin/env bash
# Regression test for portable millisecond timestamps (no network/curl needed).
set -euo pipefail

REPO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

# Extract only now_ms; no monitor runtime/configuration is started.
sed -n '/^now_ms()/,/^}/p' "$REPO_ROOT/monitor.sh" >"$TMP_DIR/now_ms.sh"
# shellcheck disable=SC1090
source "$TMP_DIR/now_ms.sh"

# 1. Real system path returns 13-digit epoch-ms and advances accurately.
a=$(now_ms)
sleep 0.1
b=$(now_ms)
[[ "$a" =~ ^[0-9]{13}$ ]]
[[ "$b" =~ ^[0-9]{13}$ ]]
elapsed=$((b - a))
[[ "$elapsed" -ge 50 ]]
[[ "$elapsed" -le 5000 ]]

# 2. Reject WSL `date +%s%3N` output containing full nanoseconds;
#    use Bash EPOCHREALTIME instead (regression for huge elapsed values).
FAKE_BIN="$TMP_DIR/bin"
mkdir -p "$FAKE_BIN"
cat >"$FAKE_BIN/date" <<'FAKE_DATE'
#!/usr/bin/env bash
if [[ "${1:-}" == "+%s%3N" ]]; then
    # WSL `date` emits epoch-seconds + full nanoseconds, not `%3N`.
    printf '1796896336498914350\n'
else
    printf '1796896336\n'
fi
FAKE_DATE
chmod +x "$FAKE_BIN/date"

(
    PATH="$FAKE_BIN:$PATH"
    value=$(now_ms)
    # Bash EPOCHREALTIME cannot be assigned a fixture; verify fallback +
    # 13-digit output + rejection of full-nanosecond `date` output.
    [[ "$value" =~ ^[0-9]{13}$ ]]
    [[ "$value" != "1796896336498914350" ]]
    [[ "${#value}" -eq 13 ]]
)

echo "now_ms tests passed (elapsed=${elapsed}ms; invalid-nanoseconds rejected)"
