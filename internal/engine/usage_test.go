package engine

import (
	"strconv"
	"strings"
	"testing"
)

func TestUsageScanner(t *testing.T) {
	// Streaming with an OpenAI usage block.
	s := NewUsageScanner("text/event-stream")
	s.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\ndata: {\"choices\":[],\"usa"))
	s.Write([]byte("ge\":{\"prompt_tokens\":7,\"completion_tokens\":3,\"total_tokens\":10}}\n\ndata: [DONE]\n\n"))
	if p, c := s.Tokens(); p != 7 || c != 3 {
		t.Fatalf("stream usage: %d %d", p, c)
	}
	// llama-server timings only.
	s = NewUsageScanner("text/event-stream")
	s.Write([]byte("data: {\"choices\":[],\"timings\":{\"prompt_n\":4,\"predicted_n\":9,\"predicted_per_second\":50.5}}\n\n"))
	if p, c := s.Tokens(); p != 4 || c != 9 {
		t.Fatalf("timings: %d %d", p, c)
	}
	// Nine tokens is too short a sample to say anything about speed.
	if s.Speed() != 0 {
		t.Fatalf("speed taken from a %d-token sample", 9)
	}
	// Non-streaming JSON.
	s = NewUsageScanner("application/json")
	s.Write([]byte(`{"choices":[],"usage":{"prompt_tokens":2,"completion_tokens":5}}`))
	if p, c := s.Tokens(); p != 2 || c != 5 {
		t.Fatalf("json usage: %d %d", p, c)
	}
}

// Accounting must fail closed: a response too large to parse, or one with
// no usage at all, is still charged.
func TestUsageScannerFailsClosed(t *testing.T) {
	s := NewUsageScanner("application/json")
	big := `{"choices":[{"message":{"content":"` + strings.Repeat("x", 2*maxScanBuffer) + `"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`
	for i := 0; i < len(big); i += 4096 {
		end := i + 4096
		if end > len(big) {
			end = len(big)
		}
		s.Write([]byte(big[i:end]))
	}
	if _, c := s.Tokens(); c < int64(maxScanBuffer) {
		t.Fatalf("an oversized response was charged only %d tokens", c)
	}
	s = NewUsageScanner("text/event-stream")
	for i := 0; i < 10; i++ {
		s.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"word\"}}]}\n\n"))
	}
	// One chunk is one token; charging by bytes would overcharge a cancelled
	// stream by two orders of magnitude (seen with a real llama-server:
	// 40,614 tokens charged for one second of output).
	// The charge is the larger of the chunk count (10) and half the text
	// bytes (40 / 2 = 20): never less than the chunks, never the framing.
	if _, c := s.Tokens(); c < 10 || c > 20 {
		t.Fatalf("a stream without usage was charged %d tokens for 10 chunks of 4 bytes", c)
	}
	s = NewUsageScanner("application/json")
	s.Write([]byte(`{"choices":[{"message":{"content":"no usage block here at all"}}]}`))
	if _, c := s.Tokens(); c == 0 {
		t.Fatal("a response without usage was free")
	}
}

func TestSpeedSamplesCannotBePushedToExtremes(t *testing.T) {
	mk := func(n int, tps string) float64 {
		s := NewUsageScanner("text/event-stream")
		s.Write([]byte(`data: {"choices":[],"timings":{"prompt_n":1,"predicted_n":` + strconv.Itoa(n) + `,"predicted_per_second":` + tps + `}}` + "\n\n"))
		return s.Speed()
	}
	if v := mk(1, "90000"); v != 0 {
		t.Fatalf("a 1-token request set the speed to %v", v)
	}
	if v := mk(64, "90000"); v != MaxPlausibleTPS {
		t.Fatalf("speed not clamped: %v", v)
	}
	if v := mk(64, "42.5"); v != 42.5 {
		t.Fatalf("normal sample: %v", v)
	}
}

// A stream that packs many tokens into few chunks and ends without usage is
// charged by the amount of text, not by the number of chunks.
func TestStreamWithoutUsageChargedByText(t *testing.T) {
	s := NewUsageScanner("text/event-stream")
	s.Write([]byte(`data: {"choices":[{"delta":{"content":"` + strings.Repeat("word ", 400) + `"}}]}` + "\n\n"))
	if _, c := s.Tokens(); c < 400 {
		t.Fatalf("2000 bytes of text in one chunk charged as %d tokens", c)
	}
}
