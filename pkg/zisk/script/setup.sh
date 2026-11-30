#!/usr/bin/env bash
# Downloads the ZisK proving key into the mounted volume and builds its
# const-trees. KEY_URL names the proving-key archive, PROVING_KEY_DIR the
# in-container volume path, and SETUP_MARKER the file written last, all
# supplied as container environment. The setup empties the volume first, so
# no file of a stopped earlier setup survives.
set -euo pipefail
archive=$(mktemp)
curl -fSL "${KEY_URL}" -o "${archive}"
find "${PROVING_KEY_DIR}" -mindepth 1 -delete
tar --no-same-owner --overwrite -xf "${archive}" -C "$(dirname "${PROVING_KEY_DIR}")"
rm -f "${archive}"
cargo-zisk-dev-gpu check-setup --proving-key "${PROVING_KEY_DIR}" -g
touch "${SETUP_MARKER}"
