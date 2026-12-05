#!/usr/bin/env bash
# Derives the proving keyset of one guest program into the mounted artifacts
# volume, with GUEST_ELF, PROGRAM_NAME, PROGRAM_VERSION, and ARTIFACTS_DIR
# supplied as container environment. The shared proving keys are written once
# and the verifying key moves last, so its presence marks a completed derivation.
set -euo pipefail

# The volume is a different filesystem from /tmp, so a direct move is a copy
# an interrupt can truncate. Landing beside the target first keeps the
# publishing rename atomic.
install_artifact() {
    mv "$1" "$2.partial"
    mv "$2.partial" "$2"
}

keygen=$(mktemp -d)
program="${ARTIFACTS_DIR}/programs/${PROGRAM_NAME}/${PROGRAM_VERSION}"
mkdir -p "${program}" "${ARTIFACTS_DIR}/vk"
./convert_fixtures keygen --elf "${GUEST_ELF}" --output-dir "${keygen}"
install_artifact "${keygen}/program.vmexe" "${program}/program.vmexe"
for pk in app_pk agg_stark_pk; do
    [ -e "${ARTIFACTS_DIR}/${pk}" ] || install_artifact "${keygen}/${pk}" "${ARTIFACTS_DIR}/${pk}"
done
# The image of 2.1.0-preview names the verifying key baseline.bin, and its
# manager serves it from the program directory.
if [ -e "${keygen}/baseline.bin" ]; then
    cp "${keygen}/baseline.bin" "${keygen}/program_vk.bin"
    install_artifact "${keygen}/baseline.bin" "${program}/baseline.bin"
fi
install_artifact "${keygen}/program_vk.bin" "${ARTIFACTS_DIR}/vk/${PROGRAM_NAME}.app_vm_vk.bin"
