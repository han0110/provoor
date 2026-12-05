#!/usr/bin/env bash

set -euo pipefail

# Downloads the ere verifier static library and header into the directory the
# cgo directives of pkg/ereverifier resolve against. zkvm-version.json pins
# the ere version and the digest of every published archive, because a
# release asset can be replaced after it is published.
#
# The ere version is a release tag or a full commit of the ere master branch.
# A commit selects the artifact that the release-bindings workflow of ere
# built for it, which needs an authenticated gh.

REPO_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
VERSIONS="${REPO_DIR}/zkvm-version.json"
ERE_VERSION="$(jq -er .ere "${VERSIONS}")"
LIB_DIR="${REPO_DIR}/pkg/ereverifier/lib"

case "$(uname -s)" in
    Linux)  os=linux ;;
    Darwin) os=darwin ;;
    *)      echo "unsupported operating system $(uname -s)" >&2; exit 1 ;;
esac
case "$(uname -m)" in
    x86_64)         arch=amd64 ;;
    aarch64|arm64)  arch=arm64 ;;
    *)              echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac

case "${os}-${arch}" in
    linux-amd64)  TARGET=x86_64-unknown-linux-gnu ;;
    linux-arm64)  TARGET=aarch64-unknown-linux-gnu ;;
    darwin-arm64) TARGET=aarch64-apple-darwin ;;
    *)            echo "ere ${ERE_VERSION} publishes no ${os}-${arch} verifier" >&2; exit 1 ;;
esac
DIGEST="$(jq -er --arg target "${TARGET}" '."ere-verifier-sha256"[$target]' "${VERSIONS}")"

ARCHIVE="libere_verifier_c.${os}-${arch}.tar.gz"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

# The two platforms name their digest tool differently, so the one present
# decides how the archive is hashed.
if command -v sha256sum >/dev/null 2>&1; then
    digest_of() { sha256sum "$1" | cut -d' ' -f1; }
elif command -v shasum >/dev/null 2>&1; then
    digest_of() { shasum -a 256 "$1" | cut -d' ' -f1; }
else
    echo "neither sha256sum nor shasum is available to check the archive" >&2
    exit 1
fi

echo "fetching ${ARCHIVE} from ere ${ERE_VERSION}" >&2
if [[ "${ERE_VERSION}" =~ ^[0-9a-f]{40}$ ]]; then
    # The workflow names each artifact after its target, and the artifact holds the archive.
    RUN_ID="$(gh run list --repo eth-act/ere --workflow release-bindings.yml --commit "${ERE_VERSION}" --event push --status success --limit 1 --json databaseId --jq '.[].databaseId')"
    if [[ -z "${RUN_ID}" ]]; then
        echo "ere has no successful release-bindings run for commit ${ERE_VERSION}" >&2
        exit 1
    fi
    gh run download "${RUN_ID}" --repo eth-act/ere --name "${TARGET}" --dir "${WORK_DIR}"
else
    curl -fsSL "https://github.com/eth-act/ere/releases/download/${ERE_VERSION}/${ARCHIVE}" -o "${WORK_DIR}/${ARCHIVE}"
fi
FOUND="$(digest_of "${WORK_DIR}/${ARCHIVE}")"
if [[ "${FOUND}" != "${DIGEST}" ]]; then
    echo "${ARCHIVE} hashes to ${FOUND}, expected the pinned ${DIGEST}" >&2
    exit 1
fi

# The archive lands in the destination only once its digest matches, so a
# rejected download never leaves a half-written library.
mkdir -p "${LIB_DIR}"
tar -xzf "${WORK_DIR}/${ARCHIVE}" -C "${LIB_DIR}"

for artifact in libere_verifier_c.a ere_verifier.h; do
    if [[ ! -e "${LIB_DIR}/${artifact}" ]]; then
        echo "${ARCHIVE} did not carry ${artifact}" >&2
        exit 1
    fi
done
echo "verifier library ready in ${LIB_DIR}" >&2
