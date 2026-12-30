package router

import (
	"testing"
	"time"
)

func TestScoreTable(t *testing.T) {
	ms := time.Millisecond
	cases := []struct {
		name string
		c    Candidate
		want float64
	}{
		{"local idle", Candidate{Peer: "", FreeSlots: 1}, 1100},
		{"peer with free slot", Candidate{Peer: "a", FreeSlots: 1}, 100},
		{"peer busy", Candidate{Peer: "a"}, 0},
		{"speed counts, capped at 200", Candidate{Peer: "a", FreeSlots: 1, TPS: 1000}, 150},
		{"latency costs", Candidate{Peer: "a", FreeSlots: 1, RTT: 200 * ms}, 80},
		{"latency capped at 1s", Candidate{Peer: "a", FreeSlots: 1, RTT: 9000 * ms}, 0},
		{"failures cost", Candidate{Peer: "a", FreeSlots: 1, Failures: 2}, 40},
	}
	for _, c := range cases {
		if got := Score(c.c); got != c.want {
			t.Errorf("%s: score = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestRankOrder(t *testing.T) {
	got := Rank([]Candidate{
		{Peer: "busy"},
		{Peer: "flaky", FreeSlots: 1, Failures: 3},
		{Peer: "good", FreeSlots: 1, TPS: 40},
		{Peer: "", FreeSlots: 0},
		{Peer: "also-good", FreeSlots: 1, TPS: 40},
	})
	want := []string{"", "also-good", "good", "flaky", "busy"}
	for i, w := range want {
		if got[i].Peer != w {
			t.Fatalf("position %d: got %q, want %q (full: %+v)", i, got[i].Peer, w, got)
		}
	}
}

func TestFailuresExpire(t *testing.T) {
	now := time.Unix(0, 0)
	f := &Failures{Now: func() time.Time { return now }}
	f.Add("p")
	f.Add("p")
	if f.Count("p") != 2 || f.Count("other") != 0 {
		t.Fatal("wrong counts")
	}
	now = now.Add(6 * time.Minute)
	if f.Count("p") != 0 {
		t.Fatal("failures must expire after 5 minutes")
	}
}

// Spread keeps the local engine first, changes nothing with fewer than
// three free members, and otherwise starts with the better of two members
// drawn at random.
func TestSpread(t *testing.T) {
	mk := func(peers ...string) []Candidate {
		var cs []Candidate
		for _, p := range peers {
			free := 1
			if p == "busy" {
				free = 0
			}
			cs = append(cs, Candidate{Peer: p, FreeSlots: free})
		}
		return cs
	}
	order := func(cs []Candidate) string {
		s := ""
		for _, c := range cs {
			s += c.Peer + ","
		}
		return s
	}
	never := func(int) int { t.Fatal("nothing should be drawn"); return 0 }
	if got := order(Spread(mk("", "a", "b"), never)); got != ",a,b," {
		t.Fatalf("two free members: %s", got)
	}
	// Free members a, b, c, d (ranked); the draws are c and d: c goes first.
	draws := []int{2, 2} // the second draw is among the three that are left: index 2 of them is d
	i := 0
	draw := func(int) int { i++; return draws[i-1] }
	if got := order(Spread(mk("", "a", "busy", "b", "c", "d"), draw)); got != ",c,a,busy,b,d," {
		t.Fatalf("after the draw: %s", got)
	}
	// Whatever is drawn, nobody is lost and the local engine stays first.
	for a := 0; a < 4; a++ {
		for b := 0; b < 3; b++ {
			ds, k := []int{a, b}, 0
			got := Spread(mk("", "a", "b", "c", "d"), func(int) int { k++; return ds[k-1] })
			seen := map[string]bool{}
			for _, c := range got {
				seen[c.Peer] = true
			}
			if len(got) != 5 || len(seen) != 5 || got[0].Peer != "" {
				t.Fatalf("draws %d,%d: %s", a, b, order(got))
			}
		}
	}
}

func TestPreferAndAffinity(t *testing.T) {
	cs := []Candidate{{Peer: ""}, {Peer: "a", FreeSlots: 1}, {Peer: "b", FreeSlots: 1}, {Peer: "c", FreeSlots: 0}, {Peer: "d", FreeSlots: 1, Failures: 1}}
	order := func(cs []Candidate) string {
		s := ""
		for _, c := range cs {
			if c.Peer == "" {
				s += "L"
			}
			s += c.Peer
		}
		return s
	}
	for peer, want := range map[string]string{
		"b": "Lbacd", // moved before the other members, the local engine stays first
		"a": "Labcd",
		"c": "Labcd", // no free slot
		"d": "Labcd", // failed lately
		"x": "Labcd", // not a candidate
		"":  "Labcd",
	} {
		if got := order(Prefer(append([]Candidate(nil), cs...), peer)); got != want {
			t.Errorf("prefer %q: %s, want %s", peer, got, want)
		}
	}
	now := time.Unix(1_000_000, 0)
	a := &Affinity{Now: func() time.Time { return now }}
	key := func(i int) [32]byte { return [32]byte{byte(i), byte(i >> 8)} }
	a.Put(key(1), "p1")
	if a.Get(key(1)) != "p1" || a.Get(key(2)) != "" {
		t.Fatal("affinity: wrong answer")
	}
	now = now.Add(affinityFor + time.Second)
	if a.Get(key(1)) != "" {
		t.Fatal("affinity kept after half an hour")
	}
	for i := 0; i < 3*affinityMax; i++ {
		now = now.Add(time.Second)
		a.Put(key(i), "p")
	}
	if len(a.m) > affinityMax {
		t.Fatalf("affinity holds %d conversations, want at most %d", len(a.m), affinityMax)
	}
	if a.Get(key(3*affinityMax-1)) != "p" || a.Get(key(0)) != "" {
		t.Fatal("affinity: the newest must stay and the oldest go")
	}
}
