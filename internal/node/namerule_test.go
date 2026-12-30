package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protodelim"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// The rule for a name (queryPeers): in a lookup by name every connected
// member adds its own word to the question whether members disagree about
// the name - its answer now, or its last answer if that is not older than
// knownTTL - and a member from which neither is at hand has the lookup's
// whole limit. Marks for slow members only shorten waits; they must not
// change the result.
//
// One member offers the name "qwen" for model A and always answers. The
// other is taken through every combination of: marked as slow or not; an
// answer kept from it or not, or one that is too old; answering at once,
// late (longer than slowLinkAfter, within the lookup's limit) or not at
// all; and what it says: the same model under the name, another model
// under the name, or nothing. The result must be the one that the rule
// before there were marks gives for the member's most recent own
// statement: what it says now if that arrives within the whole limit,
// else what is kept from it.
//
// The second part is the record "silent in lookups by name" (setSilent):
// a member that had the whole limit and gave nothing is waited for
// slowLinkAfter in the lookups of the next slowLinkFor. Such a lookup
// must end as the whole wait ended when the member gave nothing: the
// member is missed, and what links passed on about it counts for the
// name. It is taken through: the record; a mark; an answer kept or not;
// answering at once, late or not at all; what it says; and what a link
// has passed on about it (the same model under the name, another one, or
// nothing).
//
// The record must not silence a member that is only slow: the exchange a
// lookup stopped waiting for goes on up to the whole limit, and what the
// member says then counts in the next lookup. So each case with a record
// is followed by a second lookup. The third part is what makes a record
// (only a wait that ended at the lookup's limit) and the second try that
// does not look at it (find.again, as in Route and Pull).
func TestNameRuleWithSlowMarks(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a minute; skipped with -short")
	}
	a := newNode(t, "alice", 0)
	h := newNode(t, "bob", 0)
	m := newNode(t, "carol", 0)
	join(t, a, h)
	join(t, a, m)
	modelA := importModel(t, h, "qwen", 64<<10, true)
	modelB := strings.Repeat("ab", 32)
	waitFor(t, "alice to connect to both", func() bool { a.Host.ConnectMembers(); return len(a.Host.ConnectedMembers()) == 2 })
	g := a.Groups.Get(a.groupID())
	const limit = 2 * time.Second

	says := map[string]*pb.CapsResponse{
		"same":    {NodeVersion: "0.1", FreeSlots: 1, Models: []*pb.ModelInfo{{ModelId: modelA, Names: []string{"qwen"}, Serving: true}}},
		"other":   {NodeVersion: "0.1", FreeSlots: 1, Models: []*pb.ModelInfo{{ModelId: modelB, Names: []string{"qwen"}, Serving: true}}},
		"nothing": {NodeVersion: "0.1"},
	}
	var delay atomic.Int64
	var breaks atomic.Bool // the member resets the stream after the delay
	var claim atomic.Pointer[pb.CapsResponse]
	claim.Store(says["nothing"])
	rev2MsgCaps(t, m, func(s network.Stream, _ *pb.CapsRequest) {
		d := time.Duration(delay.Load())
		time.Sleep(d)
		if d > limit || breaks.Load() {
			_ = s.Reset()
			return
		}
		_, _ = protodelim.MarshalTo(s, claim.Load())
	})
	lives := map[string]time.Duration{"at once": 0, "late": slowLinkAfter + 300*time.Millisecond, "silent": limit + time.Second}
	key := saidKey{g.ID(), m.ID.ID}
	// settled waits for an exchange that goes on after its lookup
	// (askSilent): what it brings belongs to the case that started it.
	settled := func() {
		t.Helper()
		waitFor(t, "the exchange with the silent member to end", func() bool {
			k := &a.Node.known
			k.mu.Lock()
			defer k.mu.Unlock()
			return k.asking[key] == nil
		})
	}
	// Every case starts from the state it names: no record of silence and
	// nothing heard from links, unless setMore adds them.
	set := func(marked bool, kept, said string) {
		settled()
		k := &a.Node.known
		k.mu.Lock()
		defer k.mu.Unlock()
		delete(k.silent, key)
		delete(k.groups[g.ID()], m.ID.ID)
		delete(k.slow, m.ID.ID)
		delete(k.eased, m.ID.ID)
		if marked {
			if k.slow == nil {
				k.slow = map[peer.ID]time.Time{}
			}
			k.slow[m.ID.ID] = time.Now()
		}
		if k.said == nil {
			k.said = map[saidKey]keptCaps{}
		}
		at := time.Now()
		if kept == "expired" {
			at = at.Add(-knownTTL - time.Second)
		}
		delete(k.said, key)
		if kept != "none" {
			k.said[key] = keptCaps{peerCaps{g, m.ID.ID, says[said], time.Millisecond}, at}
		}
	}
	setMore := func(silent bool, hearsay string) {
		k := &a.Node.known
		k.mu.Lock()
		defer k.mu.Unlock()
		if silent {
			if k.silent == nil {
				k.silent = map[saidKey]time.Time{}
			}
			k.silent[key] = time.Now()
		}
		if hearsay != "none" {
			if k.groups == nil {
				k.groups = map[string]map[peer.ID]*knownPeer{}
			}
			if k.groups[g.ID()] == nil {
				k.groups[g.ID()] = map[peer.ID]*knownPeer{}
			}
			k.groups[g.ID()][m.ID.ID] = &knownPeer{models: says[hearsay].Models, free: 1, at: time.Now(), hops: 1, sid: m.ID.ID.String()}
		}
	}
	for _, marked := range []bool{false, true} {
		for _, kept := range []string{"none", "fresh", "expired"} {
			for _, live := range []string{"at once", "late", "silent"} {
				for _, said := range []string{"same", "other", "nothing"} {
					name := fmt.Sprintf("marked=%v kept=%s live=%s says=%s", marked, kept, live, said)
					set(marked, kept, said)
					delay.Store(int64(lives[live]))
					claim.Store(says[said])
					f := &find{names: []string{"qwen", ""}, serving: true, enough: 2}
					start := time.Now()
					peers := a.Node.queryPeers(ctxT(t), limit, nil, f)
					took := time.Since(start)
					id, rerr := a.Node.resolveAmong("qwen", peers, f.also)

					// The member's most recent own statement that the rule
					// without marks would have had.
					heard := live != "silent" || kept == "fresh"
					switch {
					case heard && said == "other":
						if rerr == nil || rerr.Code != "ambiguous_model" {
							t.Errorf("%s: resolved to %.8s (%v) after %v; two members use the name for different models, want ambiguous_model", name, id, rerr, took.Round(time.Millisecond))
						}
					case rerr != nil || string(id) != modelA:
						t.Errorf("%s: %v (%.8s) after %v, want model %.8s", name, rerr, id, took.Round(time.Millisecond), modelA)
					}
					if missed := 1; heard {
						if f.missed != 0 {
							t.Errorf("%s: %d members missed, but the member's word was at hand", name, f.missed)
						}
					} else if f.missed != missed {
						t.Errorf("%s: %d members missed, want %d: nothing was at hand from the member", name, f.missed, missed)
					}
					// A mark shortens the wait only when an answer is kept.
					if marked && kept == "fresh" && live != "at once" && took > slowLinkAfter+500*time.Millisecond {
						t.Errorf("%s: the lookup took %v although the member is marked and an answer is kept", name, took.Round(time.Millisecond))
					}
					if !heard && took < limit {
						t.Errorf("%s: the lookup took %v: a member with no word at hand did not get the whole limit of %v", name, took.Round(time.Millisecond), limit)
					}
				}
			}
		}
	}

	// The record of silence. silent=false is the lookup that makes the
	// record: the whole limit, once.
	type silentCase struct {
		silent, marked bool
		kept, live     string
	}
	var cases []silentCase
	for _, marked := range []bool{false, true} {
		for _, kept := range []string{"none", "fresh"} {
			for _, live := range []string{"at once", "late", "silent"} {
				cases = append(cases, silentCase{true, marked, kept, live})
			}
		}
	}
	cases = append(cases, silentCase{false, false, "none", "silent"}, silentCase{false, true, "none", "silent"})
	for _, c := range cases {
		for _, said := range []string{"same", "other", "nothing"} {
			for _, hearsay := range []string{"none", "same", "other"} {
				name := fmt.Sprintf("silent=%v marked=%v kept=%s live=%s says=%s heard from a link=%s", c.silent, c.marked, c.kept, c.live, said, hearsay)
				set(c.marked, c.kept, said)
				setMore(c.silent, hearsay)
				delay.Store(int64(lives[c.live]))
				claim.Store(says[said])
				f := &find{names: []string{"qwen", ""}, serving: true, enough: 2}
				start := time.Now()
				peers := a.Node.queryPeers(ctxT(t), limit, nil, f)
				took := time.Since(start)
				id, rerr := a.Node.resolveAmong("qwen", peers, f.also)

				// The member's own word is at hand if an answer is kept,
				// or if it answers within the time it is given: the whole
				// limit without a record, slowLinkAfter with one.
				heard := c.kept == "fresh" || c.live == "at once" || c.live == "late" && !c.silent
				switch {
				case heard && said == "other", !heard && hearsay == "other":
					if rerr == nil || rerr.Code != "ambiguous_model" {
						t.Errorf("%s: resolved to %.8s (%v) after %v; the name is used for two models, want ambiguous_model", name, id, rerr, took.Round(time.Millisecond))
					}
				case rerr != nil || string(id) != modelA:
					t.Errorf("%s: %v (%.8s) after %v, want model %.8s", name, rerr, id, took.Round(time.Millisecond), modelA)
				}
				if heard && f.missed != 0 {
					t.Errorf("%s: %d members missed, but the member's word was at hand", name, f.missed)
				}
				if !heard && f.missed != 1 {
					t.Errorf("%s: %d members missed, want 1: a member that gave nothing is missed, with a record of silence or without", name, f.missed)
				}
				if !heard && slices.ContainsFunc(peers, func(pc peerCaps) bool { return pc.peer == m.ID.ID }) {
					t.Errorf("%s: the member that gave nothing is among the answers", name)
				}
				// The whole limit is paid by the lookup that makes the
				// record, and not by those that find it.
				if c.silent && c.kept == "none" && took > slowLinkAfter+500*time.Millisecond {
					t.Errorf("%s: the lookup took %v with a member on record as silent", name, took.Round(time.Millisecond))
				}
				if !c.silent && took < limit {
					t.Errorf("%s: the lookup took %v: a member with no word at hand and no record did not get the whole limit of %v", name, took.Round(time.Millisecond), limit)
				}
				// The record is made by the whole wait, stays while the
				// member gives nothing within the whole limit, and goes
				// with its next answer: also with one that comes after
				// the lookup stopped waiting.
				settled()
				record := a.Node.silentFor(g.ID(), m.ID.ID)
				answered := c.live == "at once" || c.live == "late" && (c.kept == "none" || !c.marked)
				switch {
				case c.kept == "none" && c.live == "silent" && !record:
					t.Errorf("%s: no record of silence after the member gave nothing", name)
				case answered && record:
					t.Errorf("%s: the record of silence is still there after the member answered", name)
				}
				if !c.silent || c.kept != "none" {
					continue
				}
				// The next lookup. A member that answered late has its
				// word in it: a name it uses for another model is
				// ambiguous now, whatever the first lookup said. One
				// that never answers stays cut and missed.
				f = &find{names: []string{"qwen", ""}, serving: true, enough: 2}
				start = time.Now()
				peers = a.Node.queryPeers(ctxT(t), limit, nil, f)
				took = time.Since(start)
				id, rerr = a.Node.resolveAmong("qwen", peers, f.also)
				heard = c.live != "silent"
				switch {
				case heard && said == "other", !heard && hearsay == "other":
					if rerr == nil || rerr.Code != "ambiguous_model" {
						t.Errorf("%s, next lookup: resolved to %.8s (%v); the name is used for two models, want ambiguous_model", name, id, rerr)
					}
				case rerr != nil || string(id) != modelA:
					t.Errorf("%s, next lookup: %v (%.8s), want model %.8s", name, rerr, id, modelA)
				}
				if want := map[bool]int{true: 0, false: 1}[heard]; f.missed != want {
					t.Errorf("%s, next lookup: %d members missed, want %d", name, f.missed, want)
				}
				if took > slowLinkAfter+500*time.Millisecond {
					t.Errorf("%s, next lookup: took %v", name, took.Round(time.Millisecond))
				}
			}
		}
	}

	// What makes a record: an exchange that had the whole limit and
	// failed after slowLinkAfter or longer, however it ended. Not one
	// that fails at once, and not a lookup that its caller gave up.
	for _, c := range []string{"the member breaks the stream", "the member breaks the stream at once", "the caller gives up", "the limit ends the wait"} {
		set(false, "none", "nothing")
		delay.Store(int64(slowLinkAfter + 300*time.Millisecond))
		breaks.Store(strings.HasPrefix(c, "the member breaks"))
		if c == "the member breaks the stream at once" {
			delay.Store(0)
		}
		ctx := ctxT(t)
		if c == "the caller gives up" {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, slowLinkAfter+100*time.Millisecond)
			defer cancel()
		}
		if c == "the limit ends the wait" {
			delay.Store(int64(lives["silent"]))
		}
		f := &find{names: []string{"qwen", ""}, serving: true, enough: 2}
		start := time.Now()
		a.Node.queryPeers(ctx, limit, nil, f)
		took := time.Since(start)
		want := c == "the limit ends the wait" || c == "the member breaks the stream"
		if got := a.Node.silentFor(g.ID(), m.ID.ID); got != want {
			t.Errorf("%s: record of silence %v, want %v", c, got, want)
		}
		if c == "the member breaks the stream at once" && (took > 500*time.Millisecond || a.Node.slowLink(m.ID.ID)) {
			t.Errorf("%s: the lookup took %v, marked slow: %v; want no delay and no mark", c, took.Round(time.Millisecond), a.Node.slowLink(m.ID.ID))
		}
		time.Sleep(300 * time.Millisecond) // the member's handler of this case ends
	}

	// A member that breaks the stream at nine tenths of the limit, every
	// time: the first lookup by name pays for it, the later ones do not,
	// and it is missed in each.
	set(false, "none", "nothing")
	breaks.Store(true)
	delay.Store(int64(limit * 9 / 10))
	for i := 0; i < 4; i++ {
		f := &find{names: []string{"qwen", ""}, serving: true, enough: 2}
		start := time.Now()
		peers := a.Node.queryPeers(ctxT(t), limit, nil, f)
		took := time.Since(start)
		if id, rerr := a.Node.resolveAmong("qwen", peers, f.also); rerr != nil || string(id) != modelA || f.missed != 1 {
			t.Errorf("member breaks at 90%% of the limit, lookup %d: %v (%.8s), %d missed; want model %.8s and 1 missed", i+1, rerr, id, f.missed, modelA)
		}
		if i == 0 && took < limit*9/10 {
			t.Errorf("member breaks at 90%% of the limit, first lookup: took %v, the member did not have the whole limit", took.Round(time.Millisecond))
		}
		if i > 0 && took > slowLinkAfter+500*time.Millisecond {
			t.Errorf("member breaks at 90%% of the limit, lookup %d: took %v, want no more than %v", i+1, took.Round(time.Millisecond), slowLinkAfter+500*time.Millisecond)
		}
		settled()
	}
	breaks.Store(false)

	// A second try (find.again) does not look at the record: the member
	// has the whole limit, and what it says late counts in that lookup.
	for _, live := range []string{"late", "silent"} {
		for _, said := range []string{"same", "other"} {
			name := fmt.Sprintf("second try, record of silence, live=%s says=%s", live, said)
			set(false, "none", said)
			setMore(true, "none")
			delay.Store(int64(lives[live]))
			claim.Store(says[said])
			f := &find{names: []string{"qwen", ""}, serving: true, enough: 2, again: true}
			start := time.Now()
			peers := a.Node.queryPeers(ctxT(t), limit, nil, f)
			took := time.Since(start)
			id, rerr := a.Node.resolveAmong("qwen", peers, f.also)
			switch {
			case live == "late" && said == "other":
				if rerr == nil || rerr.Code != "ambiguous_model" {
					t.Errorf("%s: resolved to %.8s (%v) after %v, want ambiguous_model", name, id, rerr, took.Round(time.Millisecond))
				}
			case rerr != nil || string(id) != modelA:
				t.Errorf("%s: %v (%.8s), want model %.8s", name, rerr, id, modelA)
			}
			if want := map[string]int{"late": 0, "silent": 1}[live]; f.missed != want {
				t.Errorf("%s: %d members missed, want %d", name, f.missed, want)
			}
			if took < lives["late"] || live == "silent" && took < limit {
				t.Errorf("%s: the lookup took %v: the member did not have the whole limit", name, took.Round(time.Millisecond))
			}
		}
	}

	// Route and Pull make that second try when a name is not found and a
	// member was missed. The member has a record and never answers: the
	// first lookup waits slowLinkAfter for it, the second the whole limit
	// (2 s for a request, 8 s for a download).
	delay.Store(int64(20 * time.Second))
	for _, c := range []struct {
		what  string
		least time.Duration
		do    func() error
	}{
		{"a request", slowLinkAfter + 2*time.Second, func() error {
			_, _, err := chat(t, a, "nobody-has-this", []byte(`{"model":"nobody-has-this","messages":[{"role":"user","content":"hi"}]}`))
			return err
		}},
		{"a download", slowLinkAfter + 8*time.Second, func() error {
			return a.Node.Pull(ctxT(t), "nobody-has-that", "", func(PullProgress) {})
		}},
	} {
		set(false, "none", "nothing")
		setMore(true, "none")
		start := time.Now()
		err := c.do()
		took := time.Since(start)
		var re *RouteError
		if !errors.As(err, &re) || re.Code != "lookup_timeout" {
			t.Errorf("%s for a name nobody has, one member silent: %v, want lookup_timeout", c.what, err)
		}
		if took < c.least-200*time.Millisecond || took > c.least+1500*time.Millisecond {
			t.Errorf("%s for a name nobody has, one member on record as silent: %v, want about %v (%v, then the whole limit in the second try)", c.what, took.Round(time.Millisecond), c.least, slowLinkAfter)
		}
	}
	delay.Store(0)
	settled()

	// By ModelID the mark shortens the wait whether or not an answer is kept.
	for _, kept := range []string{"none", "fresh"} {
		set(true, kept, "nothing")
		delay.Store(int64(lives["silent"]))
		f := &find{names: []string{modelA, ""}, serving: true, enough: 2}
		start := time.Now()
		peers := a.Node.queryPeers(ctxT(t), limit, nil, f)
		took := time.Since(start)
		if !slices.ContainsFunc(peers, func(pc peerCaps) bool { return pc.peer == h.ID.ID && f.in(pc.caps.Models) }) {
			t.Errorf("by ModelID, kept=%s: the member that serves the model was not found", kept)
		}
		if took > slowLinkAfter+500*time.Millisecond {
			t.Errorf("by ModelID, kept=%s: the lookup took %v with one marked member that is silent", kept, took.Round(time.Millisecond))
		}
	}
}
