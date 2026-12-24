#!/usr/bin/env bash
# Run from the repository root on the same platform as the disconnected target.
set -euo pipefail
out="${1:-dist/offline}"
if [ -e "$out" ]; then
    echo "Choose a new directory so old wheels cannot be mixed into this build." >&2
    exit 1
fi
mkdir -p "$out/wheels"
uv export --frozen --no-dev --no-emit-project --format requirements-txt --output-file "$out/requirements.txt" >/dev/null
python3 -m pip download --only-binary=:all: --require-hashes --dest "$out/wheels" -r "$out/requirements.txt"
uv build --wheel --out-dir "$out/wheels"
cp tools/install_offline.sh examples/demo.jsonl examples/NOTICE.md "$out/"
(cd "$out" && sha256sum wheels/*.whl requirements.txt install_offline.sh demo.jsonl NOTICE.md > SHA256SUMS)
echo "Copy $out to a compatible system. Verify its origin before running the installer."
