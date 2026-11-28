package zisk

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// envelope describes a proof envelope to encode, the writer mirror of the
// reader proof.go implements.
type envelope struct {
	plonk        bool
	kind         uint64
	hashFamily   string
	proofWords   []uint64
	ziskVKWords  []uint64
	publicValues []uint64
	vkWords      []uint64
}

// proof is the VadcopFinalProof ere's verifier accepts, decoded from
// bincode's legacy configuration.
type proof struct {
	proofWords   []uint64
	publicValues []uint64
}

// readFixture loads one testdata fixture, the zisk verifier fixtures ere
// ships or the cluster-prefixed envelope, verifying key, and public values a
// ZisK 1.4.0-alpha prover produced for the warmup block, as the
// Proof::to_bincode bytes a worker sends.
func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	fixture, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return fixture
}

// appendVarint encodes a bincode standard-configuration unsigned integer.
func appendVarint(buf []byte, value uint64) []byte {
	switch {
	case value < 251:
		return append(buf, byte(value))
	case value <= math.MaxUint16:
		return binary.LittleEndian.AppendUint16(append(buf, 251), uint16(value))
	case value <= math.MaxUint32:
		return binary.LittleEndian.AppendUint32(append(buf, 252), uint32(value))
	default:
		return binary.LittleEndian.AppendUint64(append(buf, 253), value)
	}
}

func appendU64Vec(buf []byte, words []uint64) []byte {
	buf = appendVarint(buf, uint64(len(words)))
	for _, word := range words {
		buf = appendVarint(buf, word)
	}
	return buf
}

func validEnvelope() envelope {
	return envelope{
		kind:         vadcopKindMinimal,
		hashFamily:   vadcopFinalHashFamily,
		proofWords:   []uint64{1, 2, 3},
		ziskVKWords:  []uint64{4, 300},
		publicValues: make([]uint64, programVKWords+publicValuesWords),
		vkWords:      []uint64{5, 6, 7, 8},
	}
}

func (e envelope) encode() []byte {
	var buf []byte
	if e.plonk {
		buf = appendVarint(buf, 1)
	} else {
		buf = appendVarint(buf, 0)
		buf = appendU64Vec(buf, e.proofWords)
		buf = appendU64Vec(buf, e.ziskVKWords)
		buf = appendVarint(buf, e.kind)
		buf = appendVarint(buf, uint64(len(e.hashFamily)))
		buf = append(buf, e.hashFamily...)
		buf = appendU64Vec(buf, e.publicValues)
	}
	buf = appendU64Vec(buf, e.vkWords)
	// ProgramVK closes with the hash_mode discriminant, which decoding never
	// reaches.
	return appendVarint(buf, 0)
}

func decodeProof(t *testing.T, encoded []byte) proof {
	t.Helper()
	offset := 0
	word := func() uint64 {
		if offset+8 > len(encoded) {
			t.Fatalf("proof ends at offset %d", offset)
		}
		value := binary.LittleEndian.Uint64(encoded[offset:])
		offset += 8
		return value
	}
	words := func() []uint64 {
		vec := make([]uint64, word())
		for i := range vec {
			vec[i] = word()
		}
		return vec
	}

	decoded := proof{proofWords: words(), publicValues: words()}
	// The compressed flag and the hash family follow, which fixtureEnvelope sets itself.
	offset++
	offset += int(word())
	if offset != len(encoded) {
		t.Fatalf("proof leaves %d trailing bytes", len(encoded)-offset)
	}
	return decoded
}

// fixtureEnvelope shapes the fixture proof the way a coordinator sends it,
// its public values carried as publics_full and repeated in the envelope's
// own program vk.
func fixtureEnvelope(t *testing.T) envelope {
	t.Helper()
	decoded := decodeProof(t, readFixture(t, "proof.bin"))
	return envelope{
		kind:         vadcopKindMinimal,
		hashFamily:   vadcopFinalHashFamily,
		proofWords:   decoded.proofWords,
		ziskVKWords:  []uint64{9, 10, 11, 12},
		publicValues: decoded.publicValues,
		vkWords:      decoded.publicValues[:programVKWords],
	}
}

func TestTranscodeProofMatchesFixture(t *testing.T) {
	got, err := transcodeProof(fixtureEnvelope(t).encode())
	if err != nil {
		t.Fatal(err)
	}
	if want := readFixture(t, "proof.bin"); !bytes.Equal(got, want) || len(want) >= maxEnvelopeBytes {
		t.Errorf("transcoded %d bytes, want the %d byte fixture below the %d byte cap", len(got), len(want), maxEnvelopeBytes)
	}
}

func TestTranscodeProofRejects(t *testing.T) {
	mutated := func(mutate func(*envelope)) []byte {
		e := validEnvelope()
		mutate(&e)
		return e.encode()
	}
	for _, tc := range []struct {
		name     string
		envelope []byte
		wantErr  string
	}{
		{"plonk", mutated(func(e *envelope) { e.plonk = true }), "plonk"},
		{"uncompressed", mutated(func(e *envelope) { e.kind = 0 }), "vadcop"},
		{"wrong hash", mutated(func(e *envelope) { e.hashFamily = "Poseidon2" }), "vadcop"},
		{"short publics", mutated(func(e *envelope) { e.publicValues = e.publicValues[:programVKWords+publicValuesWords-1] }), "public values"},
		{"short vk", mutated(func(e *envelope) { e.vkWords = e.vkWords[:3] }), "program vk"},
		{"long vk", mutated(func(e *envelope) { e.vkWords = append(e.vkWords, 9) }), "program vk"},
		{"oversized envelope", make([]byte, maxEnvelopeBytes+1), "beyond the"},
		// A declared element count beyond the remaining input fails at once
		// instead of being looped over.
		{"oversized length", []byte{0, 253, 0, 0, 0, 0, 0, 1, 0, 0}, "exceeds remaining input"},
	} {
		if _, err := transcodeProof(tc.envelope); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: err = %v, want mention of %q", tc.name, err, tc.wantErr)
		}
	}
}

// TestTranscodeProofRejectsTruncation sweeps every truncation point, since a
// cut right after a multi-byte varint marker is the case that reads past the end.
func TestTranscodeProofRejectsTruncation(t *testing.T) {
	valid := validEnvelope().encode()
	// The trailing hash_mode byte is never decoded.
	for size := range len(valid) - 1 {
		if _, err := transcodeProof(valid[:size]); err == nil {
			t.Errorf("expected error for envelope truncated to %d bytes", size)
		}
	}
}
