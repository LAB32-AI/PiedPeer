package limits

import "testing"

// AcquireLocalWithin refuses at the bound, counts with AcquireLocal (which
// never refuses) and has room again when a request ends.
func TestFix3ReqAcquireLocalWithin(t *testing.T) {
	l := New(Config{}, false)
	var held []func()
	for i := 0; i < 3; i++ {
		release, ok := l.AcquireLocalWithin("m", 3, 1)
		if !ok {
			t.Fatalf("request %d of 3 was refused", i+1)
		}
		held = append(held, release)
	}
	if _, ok := l.AcquireLocalWithin("m", 3, 1); ok {
		t.Fatal("a fourth request was taken with a bound of 3")
	}
	if _, ok := l.AcquireLocalWithin("other", 3, 1); !ok {
		t.Fatal("another model's requests were counted")
	}
	// A request counts as many as the tasks it gives the engine.
	if _, ok := l.AcquireLocalWithin("wide", 3, 4); ok {
		t.Fatal("a request of 4 tasks was taken with a bound of 3")
	}
	wide, ok := l.AcquireLocalWithin("wide", 3, 2)
	if !ok {
		t.Fatal("a request of 2 tasks was refused with a bound of 3")
	}
	if _, ok := l.AcquireLocalWithin("wide", 3, 2); ok {
		t.Fatal("2 tasks were taken on top of 2 with a bound of 3")
	}
	if local, _ := l.Active("wide"); local != 2 {
		t.Fatalf("%d counted for a request of 2 tasks", local)
	}
	wide()
	if local, _ := l.Active("wide"); local != 0 {
		t.Fatalf("%d counted after it ended", local)
	}
	owner := l.AcquireLocal("m") // a caller with a credential
	if local, _ := l.Active("m"); local != 4 {
		t.Fatalf("%d requests counted, want 4", local)
	}
	held[0]()
	held[0]() // a second call does nothing
	if _, ok := l.AcquireLocalWithin("m", 3, 1); ok {
		t.Fatal("taken while 3 of the local API were there (2 without and 1 with a credential)")
	}
	owner()
	if _, ok := l.AcquireLocalWithin("m", 3, 1); !ok {
		t.Fatal("refused with 2 of 3 there")
	}
}
