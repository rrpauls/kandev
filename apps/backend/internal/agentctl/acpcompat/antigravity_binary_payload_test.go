package acpcompat

import (
	"encoding/binary"
	"strings"
	"testing"
)

func TestNativeProtobufErrorIsNotParsedAsText(t *testing.T) {
	// A synthetic envelope matching the observed journal shape (fields 1=17, 4=3,
	// 5=bytes, 24=bytes), containing provider-like tokens that must not be used as
	// trusted text diagnostics.
	detail := []byte("reason:QUOTA_EXHAUSTED")
	payload := append([]byte{0x08, 0x11, 0x20, 0x03, 0x2a, byte(len(detail) + 2), 0x0a, byte(len(detail))}, detail...)
	payload = append(payload, 0xc2, 0x01, 0x03, 0x1a, 0x01, 0xff)
	got, ok := ParseAntigravityNativeErrorPayload(payload)
	if !ok || got.Message != "Antigravity native journal recorded a binary error envelope; provider details are unavailable" || got.QuotaExhausted || got.Reason != "" || got.HTTPStatus != 0 || got.RPCCode != 0 {
		t.Fatalf("expected bounded diagnostic without inferred provider status, got %+v, ok=%v", got, ok)
	}
}

func TestNativeProtobufErrorTruncatedAtMaxPayloadCapIsNotParsedAsText(t *testing.T) {
	// Simulate an oversized native error BLOB truncated by SQLite substr(..., 1, 16384).
	var buf []byte
	buf = append(buf, 0x08, 0x11, 0x20, 0x03) // field 1=17, field 4=3
	buf = append(buf, 0x2a)                   // field 5, wire type 2
	buf = binary.AppendUvarint(buf, uint64(AntigravityMaxErrorPayloadBytes+2048))
	buf = append(buf, []byte("reason:QUOTA_EXHAUSTED Error 429, Message: fake, Status: RESOURCE_EXHAUSTED")...)
	if len(buf) < AntigravityMaxErrorPayloadBytes {
		buf = append(buf, []byte(strings.Repeat("\xff", AntigravityMaxErrorPayloadBytes-len(buf)))...)
	}
	payload := buf[:AntigravityMaxErrorPayloadBytes]

	got, ok := ParseAntigravityNativeErrorPayload(payload)
	if !ok || got.Message != "Antigravity native journal recorded a binary error envelope; provider details are unavailable" || got.QuotaExhausted || got.Reason != "" || got.HTTPStatus != 0 || got.RPCCode != 0 {
		t.Fatalf("expected truncated binary envelope to stay bounded without inferred quota/status, got %+v, ok=%v", got, ok)
	}
}

func TestNativeTextErrorStillClassifiesQuota(t *testing.T) {
	got, ok := ParseAntigravityNativeErrorPayload([]byte("Error 429, Message: throttled, Status: RESOURCE_EXHAUSTED reason:QUOTA_EXHAUSTED"))
	if !ok || !got.QuotaExhausted || got.HTTPStatus != 429 {
		t.Fatalf("text parsing regression: %+v, ok=%v", got, ok)
	}
}
