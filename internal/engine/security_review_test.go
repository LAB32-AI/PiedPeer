package engine

import (
	"encoding/json"
	"testing"
)

// Security review of 2026-12-28: fuzz targets, no finding.

// FuzzSecurityReviewUsageScanner: whatever an engine or a serving member
// sends as an answer, in whatever pieces, the scanner does not panic, does
// not keep more than its buffer, and reports a speed within its bounds.
func FuzzSecurityReviewUsageScanner(f *testing.F) {
	f.Add([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\ndata: [DONE]\n"), true, uint8(7))
	f.Add([]byte(`{"usage":{"prompt_tokens":-5,"completion_tokens":-9}}`), false, uint8(3))
	f.Add([]byte("data: {\"usage\":{\"completion_tokens\":1e99}}\n"), true, uint8(1))
	f.Fuzz(func(t *testing.T, data []byte, stream bool, step uint8) {
		ct := "application/json"
		if stream {
			ct = "text/event-stream"
		}
		u := NewUsageScanner(ct)
		n := int(step)%64 + 1
		for len(data) > 0 {
			k := min(n, len(data))
			u.Write(data[:k])
			data = data[k:]
		}
		if len(u.whole) > maxScanBuffer || len(u.line) > maxScanBuffer {
			t.Fatalf("the scanner keeps %d and %d bytes", len(u.whole), len(u.line))
		}
		// The numbers themselves are the engine's; the requester bounds what a
		// serving member reports (clampCount in internal/node/route.go).
		_, _ = u.Tokens()
		_ = u.Reported()
		if s := u.Speed(); s < 0 || s > MaxPlausibleTPS {
			t.Fatalf("speed %v", s)
		}
	})
}

// FuzzSecurityReviewSetModelField: the result is an object whose model is
// the one given, whatever the body says.
func FuzzSecurityReviewSetModelField(f *testing.F) {
	f.Add([]byte(`{"model":"x","MODEL":"y","model\u0000":"z"}`))
	f.Fuzz(func(t *testing.T, body []byte) {
		out, err := SetModelField(body, "m")
		if err != nil {
			return
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(out, &m) != nil || string(m["model"]) != `"m"` {
			t.Fatalf("model not set: %q", out)
		}
	})
}
