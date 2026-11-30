package zisk

import (
	"encoding/binary"
	"fmt"
)

// A prove job returns a proof envelope in the standard bincode configuration with varints.
//
//	Proof      { body: ProofBody, program_vk: ProgramVK }
//	ProofBody  enum { Vadcop { proof: Vec<u64>, zisk_vk: Vec<u64>, kind: VadcopKind, hash: String,
//	                           publics_full: Vec<u64> }, Plonk }
//	VadcopKind enum { Final, Recurser, Minimal }
//	ProgramVK  { vk: Vec<u64>, hash_mode: HashMode }
const (
	// publics_full concatenates the program vk and the public values.
	programVKWords        = 4
	publicValuesWords     = 64
	vadcopKindMinimal     = 2
	vadcopFinalHashFamily = "blake3"
	// A vadcop final proof runs under 1 MiB, and the cap keeps a reply from expanding eightfold.
	maxEnvelopeBytes = 4 << 20
)

// The sticky error lets a decode sequence check it once at the end.
type bincodeReader struct {
	buf []byte
	off int
	err error
}

// The ere verifier reads proof, publics_full, compressed, and hash in legacy fixed-width bincode.
// zisk_vk and program_vk are dropped, since publics_full repeats the program vk.
func transcodeProof(envelope []byte) ([]byte, error) {
	if len(envelope) > maxEnvelopeBytes {
		return nil, fmt.Errorf("proof envelope holds %d bytes, beyond the %d byte cap", len(envelope), maxEnvelopeBytes)
	}

	reader := &bincodeReader{buf: envelope}

	var proofWords, publicValues []uint64

	switch variant := reader.varint(); {
	case reader.err != nil:
	case variant == 0:
		proofWords = reader.u64Vec()
		reader.u64Vec() // zisk_vk
		kind := reader.varint()
		hashFamily := reader.utf8()

		publicValues = reader.u64Vec()
		if reader.err == nil && (kind != vadcopKindMinimal || hashFamily != vadcopFinalHashFamily) {
			return nil, fmt.Errorf("proof body is not a compressed %s vadcop proof", vadcopFinalHashFamily)
		}
	case variant == 1:
		return nil, fmt.Errorf("plonk proof body is not supported")
	default:
		return nil, fmt.Errorf("unknown proof body variant %d", variant)
	}

	vkWords := reader.u64Vec()
	if reader.err != nil {
		return nil, fmt.Errorf("malformed proof envelope: %w", reader.err)
	}

	if len(vkWords) != programVKWords {
		return nil, fmt.Errorf("program vk holds %d words, expected %d", len(vkWords), programVKWords)
	}

	if len(publicValues) != programVKWords+publicValuesWords {
		return nil, fmt.Errorf("public values hold %d words, expected %d", len(publicValues), programVKWords+publicValuesWords)
	}

	// binary.Append fails only on a type without a fixed size.
	proof := binary.LittleEndian.AppendUint64(nil, uint64(len(proofWords)))
	proof, _ = binary.Append(proof, binary.LittleEndian, proofWords)
	proof = binary.LittleEndian.AppendUint64(proof, uint64(len(publicValues)))
	proof, _ = binary.Append(proof, binary.LittleEndian, publicValues)
	proof = append(proof, 1) // compressed
	proof = binary.LittleEndian.AppendUint64(proof, uint64(len(vadcopFinalHashFamily)))

	return append(proof, vadcopFinalHashFamily...), nil
}

func (r *bincodeReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
	}
}

func (r *bincodeReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}

	if r.off+n > len(r.buf) {
		r.fail("unexpected end of input at offset %d", r.off)

		return nil
	}

	taken := r.buf[r.off : r.off+n]
	r.off += n

	return taken
}

// Values below 251 take one byte, and 251, 252, and 253 prefix a u16, u32, and u64.
func (r *bincodeReader) varint() uint64 {
	prefix := r.take(1)
	if r.err != nil {
		return 0
	}

	var width int

	switch prefix[0] {
	case 251:
		width = 2
	case 252:
		width = 4
	case 253:
		width = 8
	case 254, 255:
		r.fail("integer wider than 64 bits at offset %d", r.off-1)

		return 0
	default:
		return uint64(prefix[0])
	}

	wide := r.take(width)
	if r.err != nil {
		return 0
	}

	var padded [8]byte
	copy(padded[:], wide)

	return binary.LittleEndian.Uint64(padded[:])
}

func (r *bincodeReader) length() int {
	length := r.varint()
	if r.err != nil {
		return 0
	}

	if length > uint64(len(r.buf)-r.off) { //nolint:gosec // the offset never passes the end, so the difference is not negative
		// Each element takes at least one byte.
		r.fail("length %d exceeds remaining input", length)

		return 0
	}

	return int(length) //nolint:gosec // the length is at most the remaining input, which an int holds
}

func (r *bincodeReader) u64Vec() []uint64 {
	words := make([]uint64, r.length())
	for i := range words {
		words[i] = r.varint()
	}

	return words
}

func (r *bincodeReader) utf8() string {
	return string(r.take(r.length()))
}
