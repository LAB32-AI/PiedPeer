package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Msg is a message between members that the harness sent.
type Msg struct {
	Marker      string
	Group       *Group
	DM          bool
	From, To    string // names; To is empty for the room
	Sent        time.Time
	ID          string
	SendOK      bool
	FromRemoved bool
}

type seenRec struct {
	t   time.Time
	ids map[string]bool
}

// Tracker remembers every message sent and where and when it was seen.
type Tracker struct {
	h    *Harness
	mu   sync.Mutex
	msgs []*Msg
	saw  map[string]map[string]*seenRec // marker -> person -> first time, IDs
}

func newTracker(h *Harness) *Tracker {
	return &Tracker{h: h, saw: map[string]map[string]*seenRec{}}
}

func (t *Tracker) add(m *Msg) {
	t.mu.Lock()
	t.msgs = append(t.msgs, m)
	t.mu.Unlock()
}

func (t *Tracker) seen(p *Person, gid, marker, id string, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.saw[marker]
	if m == nil {
		m = map[string]*seenRec{}
		t.saw[marker] = m
	}
	r := m[p.Name]
	if r == nil {
		r = &seenRec{t: at, ids: map[string]bool{}}
		m[p.Name] = r
	}
	r.ids[id] = true
}

var msgMarkRe = regexp.MustCompile(`SOAKMSG-\d+`)

// NoteView is one message as the node's API gives it.
type NoteView struct {
	ID     string `json:"id"`
	From   string `json:"from"`
	SentMs int64  `json:"sent_ms"`
	Text   string `json:"text"`
	Kind   string `json:"kind"`
}

type convState struct {
	count int
	last  int64
}

// scan reads the conversations of the person's groups that changed and
// records the harness messages in them. With all set, every conversation
// is read from its beginning.
func (p *Person) scan(cache map[string]convState, all bool) error {
	h := p.h
	for _, g := range p.myGroups() {
		var ov struct {
			Convs []struct {
				With  string `json:"with"`
				Count int    `json:"count"`
				Last  *struct {
					SentMs int64 `json:"sent_ms"`
				} `json:"last"`
			} `json:"convs"`
		}
		if err := p.admin(15*time.Second, "GET", "/admin/notes?group="+g.ID, nil, &ov); err != nil {
			return err
		}
		for _, c := range ov.Convs {
			key := g.ID + "|" + c.With
			st := convState{count: c.Count}
			if c.Last != nil {
				st.last = c.Last.SentMs
			}
			if !all && cache[key] == st {
				continue
			}
			var before int64
			for {
				var th []NoteView
				path := fmt.Sprintf("/admin/notes/thread?group=%s&with=%s&limit=200", g.ID, c.With)
				if before > 0 {
					path += "&before=" + strconv.FormatInt(before, 10)
				}
				if err := p.admin(20*time.Second, "GET", path, nil, &th); err != nil {
					return err
				}
				now := time.Now()
				oldest := int64(0)
				for _, n := range th {
					if oldest == 0 || n.SentMs < oldest {
						oldest = n.SentMs
					}
					if mk := msgMarkRe.FindString(n.Text); mk != "" && n.Kind == "" {
						h.track.seen(p, g.ID, mk, n.ID, now)
						p.mu.Lock()
						if p.seenIDs == nil {
							p.seenIDs = map[string]map[string]bool{}
						}
						if p.seenIDs[key] == nil {
							p.seenIDs[key] = map[string]bool{}
						}
						p.seenIDs[key][n.ID] = true
						p.mu.Unlock()
					}
				}
				if !all || len(th) < 200 || oldest == 0 || oldest == before {
					break
				}
				before = oldest
			}
			cache[key] = st
		}
	}
	return nil
}

// watch is the person's open Messages page: it waits for a change, as the
// page does, and reads what changed.
func (p *Person) watch() {
	h := p.h
	cache := map[string]convState{}
	var rev int64
	seg := 0
	for h.ctx.Err() == nil {
		if !p.isUp() {
			h.sleep(300 * time.Millisecond)
			continue
		}
		if _, s, _, _ := p.proc.snapshot(); s != seg {
			seg, rev, cache = s, 0, map[string]convState{}
		}
		if len(p.myGroups()) == 0 {
			h.sleep(time.Second)
			continue
		}
		var out struct {
			Rev int64 `json:"rev"`
		}
		if err := p.admin(40*time.Second, "GET", "/admin/notes/wait?rev="+strconv.FormatInt(rev, 10), nil, &out); err != nil {
			h.sleep(500 * time.Millisecond)
			continue
		}
		// Read also when the number did not change: a group joined since
		// the last look has conversations that are new to this page.
		if err := p.scan(cache, false); err != nil {
			h.sleep(500 * time.Millisecond)
			continue
		}
		if out.Rev == rev {
			h.sleep(200 * time.Millisecond)
		}
		rev = out.Rev
	}
}

// missingAfterRestart returns how many of the messages this node showed
// before are not in its conversations now.
func (p *Person) missingAfterRestart() (missing, had int, err error) {
	p.mu.Lock()
	before := map[string]map[string]bool{}
	for k, v := range p.seenIDs {
		c := map[string]bool{}
		for id := range v {
			c[id] = true
		}
		before[k] = c
	}
	p.seenIDs = map[string]map[string]bool{}
	p.mu.Unlock()
	if err := p.scan(map[string]convState{}, true); err != nil {
		// Put back what was known, for the next try.
		p.mu.Lock()
		p.seenIDs = before
		p.mu.Unlock()
		return 0, 0, err
	}
	cur := map[string]bool{}
	for _, g := range p.myGroups() {
		cur[g.ID] = true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, ids := range before {
		gid := k
		for i := 0; i < len(k); i++ {
			if k[i] == '|' {
				gid = k[:i]
				break
			}
		}
		if !cur[gid] {
			continue // the person left that group: its messages are deleted
		}
		for id := range ids {
			had++
			if !p.seenIDs[k][id] {
				missing++
			}
		}
	}
	return missing, had, nil
}

const (
	boundOnline  = 30 * time.Second
	boundCatchUp = 60 * time.Second
)

// overlap returns the times after "from" in which every one of the given
// people had the API up, cut at "until" (zero: no cut).
func (h *Harness) overlap(from, until time.Time, end time.Time, names ...string) []span {
	cur := []span{{from: from, to: end}}
	if !until.IsZero() && until.Before(end) {
		cur[0].to = until
	}
	for _, n := range names {
		p := h.person(n)
		p.mu.Lock()
		ups := append([]span(nil), p.ups...)
		p.mu.Unlock()
		var next []span
		for _, c := range cur {
			for _, u := range ups {
				a, b := u.from, u.to
				if b.IsZero() {
					b = end
				}
				if a.Before(c.from) {
					a = c.from
				}
				if b.After(c.to) {
					b = c.to
				}
				if a.Before(b) {
					next = append(next, span{a, b})
				}
			}
		}
		cur = next
	}
	sort.Slice(cur, func(i, j int) bool { return cur[i].from.Before(cur[j].from) })
	return cur
}

// evaluate judges every message against every member that had to get it
// and writes csv/messages.csv.
func (t *Tracker) evaluate(end time.Time) {
	h := t.h
	f, err := os.Create(filepath.Join(h.out, "csv", "messages.csv"))
	if err != nil {
		h.logf("messages.csv: %v", err)
		return
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	_ = w.Write([]string{"marker", "kind", "group", "from", "to", "sent_t_s", "class", "delay_ms", "seen_t_s", "verdict", "copies"})
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range t.msgs {
		if !m.SendOK {
			continue
		}
		kind := "room"
		var rcpts []string
		if m.DM {
			kind = "direct"
			rcpts = []string{m.To}
		} else {
			m.Group.mu.Lock()
			for n := range m.Group.members {
				if n != m.From {
					rcpts = append(rcpts, n)
				}
			}
			m.Group.mu.Unlock()
			sort.Strings(rcpts)
		}
		if m.FromRemoved {
			for name, r := range t.saw[m.Marker] {
				if name != m.From {
					h.fail("message_of_removed_member_delivered", name, "a message written by a removed member was shown at "+name,
						map[string]any{"marker": m.Marker, "from": m.From, "seen_t_s": h.rel(r.t)})
				}
			}
			continue
		}
		_, sEnd := m.Group.memberAt(m.From, m.Sent)
		for _, rc := range rcpts {
			was, rEnd := m.Group.memberAt(rc, m.Sent)
			if !was {
				continue
			}
			until := rEnd
			need := []string{rc}
			if m.DM {
				need = append(need, m.From)
				if !sEnd.IsZero() && (until.IsZero() || sEnd.Before(until)) {
					until = sEnd
				}
			}
			spans := h.overlap(m.Sent, until, end, need...)
			var s *seenRec
			if x := t.saw[m.Marker]; x != nil {
				s = x[rc]
			}
			class, verdict := "", ""
			var delay time.Duration
			missedLong := false
			for i, sp := range spans {
				first := i == 0 && sp.from.Sub(m.Sent) < 200*time.Millisecond
				bound := boundCatchUp
				if first {
					bound = boundOnline
				}
				if s != nil && !s.t.After(sp.to.Add(2*time.Second)) {
					delay = s.t.Sub(sp.from)
					if delay < 0 {
						delay = 0
					}
					class = "catchup"
					if first {
						class = "online"
					}
					verdict = "ok"
					if delay > bound {
						verdict = "late"
					}
					break
				}
				if sp.to.Sub(sp.from) > bound+5*time.Second {
					missedLong = true
				}
			}
			copies := 0
			if s != nil {
				copies = len(s.ids)
			}
			switch {
			case verdict == "" && s != nil:
				// Seen outside every time the harness counted the node as up.
				class, verdict, delay = "other", "ok", 0
			case verdict == "" && missedLong:
				class, verdict = "never", "missing"
			case verdict == "":
				class, verdict = "no_chance", "skipped"
			case missedLong && verdict == "ok":
				verdict = "late" // a whole stretch online passed without it before
			}
			if verdict == "late" || verdict == "missing" {
				h.fail("message_"+verdict, rc, fmt.Sprintf("%s message %s from %s: %s (class %s, delay %.1f s)", kind, m.Marker, m.From, verdict, class, delay.Seconds()),
					map[string]any{"marker": m.Marker, "group": m.Group.Name, "sent_t_s": h.rel(m.Sent)})
			}
			if copies > 1 {
				h.fail("message_duplicate", rc, fmt.Sprintf("%s message %s from %s is shown %d times", kind, m.Marker, m.From, copies), nil)
			}
			seenTS := ""
			if s != nil {
				seenTS = fmt.Sprintf("%.1f", h.rel(s.t))
			}
			_ = w.Write([]string{m.Marker, kind, m.Group.Name, m.From, rc, fmt.Sprintf("%.1f", h.rel(m.Sent)), class,
				fmt.Sprintf("%.0f", ms(delay)), seenTS, verdict, strconv.Itoa(copies)})
		}
	}
}
