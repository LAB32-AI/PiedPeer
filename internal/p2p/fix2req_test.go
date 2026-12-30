package p2p

import (
	"testing"
	"time"
)

// What sending an answer may take: 30 seconds and the time its bytes take
// at 4 kB a second (finding R2-ROUTE-2).
func TestFix2ReqInferSendAllowance(t *testing.T) {
	for _, c := range []struct {
		bytes int64
		want  time.Duration
	}{{0, 30 * time.Second}, {4 << 10, 31 * time.Second}, {256 << 10, 94 * time.Second}, {8 << 20, 30*time.Second + 2048*time.Second}} {
		if got := inferSendAllowance(c.bytes); got != c.want {
			t.Errorf("%d bytes: %s, want %s", c.bytes, got, c.want)
		}
	}
}

// One write waits at most two minutes, whatever was sent before, and
// never longer than what is left of the answer's whole allowance.
func TestFix2ReqInferWriteWait(t *testing.T) {
	for _, c := range []struct {
		sent  int64
		spent time.Duration
		want  time.Duration
	}{
		{0, 0, 30 * time.Second},
		{32 << 10, 0, 38 * time.Second},
		{1 << 20, 0, 2 * time.Minute},                  // 286 s were earned: the stall limit
		{1 << 20, 200 * time.Second, 86 * time.Second}, // what is left of them
		{32 << 20, time.Second, 2 * time.Minute},
		{4 << 10, 40 * time.Second, -9 * time.Second}, // used up: the write fails at once
	} {
		if got := inferWriteWait(c.sent, c.spent); got != c.want {
			t.Errorf("%d bytes sent, %s spent: %s, want %s", c.sent, c.spent, got, c.want)
		}
	}
}

// The wait for the first "accepted" grows with the request's body, at
// 64 kB a second.
func TestFix2ReqAcceptTransit(t *testing.T) {
	for _, c := range []struct {
		bytes int
		want  time.Duration
	}{{0, 0}, {16 << 10, 250 * time.Millisecond}, {64 << 10, time.Second}, {4 << 20, 64 * time.Second}} {
		if got := acceptTransit(c.bytes); got != c.want {
			t.Errorf("%d bytes: %s, want %s", c.bytes, got, c.want)
		}
	}
}
