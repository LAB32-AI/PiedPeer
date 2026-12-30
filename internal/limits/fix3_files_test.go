package limits

import (
	"strings"
	"testing"
	"time"
)

// A peer that is refused for a time (Refuse: its request was running when
// an engine was stopped for its memory) is served nothing in any group
// until the time has passed; other peers are served.
func TestFix3Files_RefusedPeer(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 4}, false)
	now := time.Unix(1_800_000_000, 0)
	l.now = func() time.Time { return now }
	l.Refuse("bad", 15*time.Minute)
	for _, g := range []string{"g1", "g2"} {
		_, err := l.AcquireGroup(l.Defaults(g), "bad", "m", 2)
		if reason(err) != RateLimited || !strings.Contains(err.Error(), "again in 15 minutes") {
			t.Fatalf("group %s: %v", g, err)
		}
	}
	rel, err := l.AcquireGroup(l.Defaults("g1"), "good", "m", 2)
	if err != nil {
		t.Fatalf("another peer: %v", err)
	}
	rel()
	if left := l.RefusedFor("bad"); left != 15*time.Minute || l.RefusedFor("good") != 0 {
		t.Fatalf("refused for %s", left)
	}
	now = now.Add(15*time.Minute + time.Second)
	rel, err = l.AcquireGroup(l.Defaults("g1"), "bad", "m", 2)
	if err != nil {
		t.Fatalf("after the time: %v", err)
	}
	rel()
	l.Refuse("other", time.Minute) // makes room: what has passed is dropped
	if len(l.refused) != 1 {
		t.Fatalf("%d peers kept", len(l.refused))
	}
}
