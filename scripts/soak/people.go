package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var lastServerChange atomic.Int64 // unix ms of the last time a serving node stopped, paused or unloaded

func serverChanged() { lastServerChange.Store(time.Now().UnixMilli()) }

// serversAvail counts the members that serve the model to the first group
// now and have done so for 20 s.
func (h *Harness) serversAvail() int {
	g := h.groups["friends"]
	n := 0
	for _, p := range h.people {
		if !p.Server {
			continue
		}
		p.mu.Lock()
		ok := p.up && p.serving && !p.paused && !p.groupPaused && time.Since(p.servingSince) > 20*time.Second
		p.mu.Unlock()
		if ok {
			if m, _ := g.memberAt(p.Name, time.Now()); m {
				n++
			}
		}
	}
	return n
}

func (p *Person) sinceStart() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.up {
		return -1
	}
	return time.Since(p.upSince).Seconds()
}

// stable says whether the node is still the process it was (seg) and up.
func (p *Person) stable(seg int) bool {
	_, s, _, alive := p.proc.snapshot()
	return alive && s == seg && p.isUp()
}

// myGroups returns the groups the person is a member of now.
func (p *Person) myGroups() []*Group {
	h := p.h
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []*Group
	for _, name := range []string{"friends", "side"} {
		if g := h.groups[name]; g != nil && g.ID != "" {
			if m, _ := g.memberAt(p.Name, time.Now()); m {
				out = append(out, g)
			}
		}
	}
	return out
}

var topics = []string{"the sea", "a bicycle", "winter mornings", "bread", "a lighthouse", "the number seven", "rain on a roof",
	"a small garden", "trains", "an old map", "tea", "a quiet street", "mountains", "a paper boat", "clocks", "a red door"}

var asks = []string{"Write two short sentences about %s.", "Give me three words that describe %s.", "Explain %s to a child in one sentence.",
	"What is one surprising fact about %s?", "Write a tiny poem about %s.", "List two questions someone might ask about %s."}

var followUps = []string{"Say that again, shorter.", "Now make it sound more formal.", "Add one more detail.", "Why?",
	"Give an example.", "Translate the last answer into simple words.", "And what about %s?"}

type chatRes struct {
	status    int
	code      string
	msg       string
	content   string
	finish    string
	ttfb, dur time.Duration
	servedBy  string
	err       error
	cancelled bool
	done      bool // [DONE] seen (streaming)
}

// chatOnce sends one request to the node's OpenAI-compatible API.
func (p *Person) chatOnce(model string, msgs []map[string]string, maxTok int, stream, auth bool, cancelAfter int, timeout time.Duration) (r chatRes) {
	p.mu.Lock()
	tok, cl := p.token, p.client
	p.mu.Unlock()
	body, _ := json.Marshal(map[string]any{"model": model, "messages": msgs, "max_tokens": maxTok, "stream": stream})
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	t := time.Now()
	defer func() { r.dur = time.Since(t) }()
	if cl == nil {
		r.err = errors.New("node not started")
		return
	}
	req, _ := http.NewRequestWithContext(ctx, "POST", p.api()+"/v1/chat/completions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if auth {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := cl.Do(req)
	if err != nil {
		r.err = err
		return
	}
	defer resp.Body.Close()
	r.status = resp.StatusCode
	r.servedBy = resp.Header.Get("X-PIEDPEER-Served-By")
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		e := decodeErr(resp.StatusCode, b)
		r.code, r.msg = e.Code, e.Msg
		return
	}
	if !stream {
		b, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		r.ttfb = time.Since(t)
		if err != nil {
			r.err = err
			return
		}
		var out struct {
			Choices []struct {
				Finish  string `json:"finish_reason"`
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
			Error *struct {
				Message string `json:"message"`
				Code    string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(b, &out); err != nil {
			r.err = fmt.Errorf("answer is not JSON: %w", err)
			return
		}
		if out.Error != nil {
			r.code, r.msg = out.Error.Code, clip(out.Error.Message, 200)
		}
		if len(out.Choices) > 0 {
			r.content, r.finish = out.Choices[0].Message.Content, out.Choices[0].Finish
		}
		r.done = true
		return
	}
	br := bufio.NewReaderSize(resp.Body, 64<<10)
	chunks := 0
	for {
		line, err := br.ReadString('\n')
		if strings.HasPrefix(line, "data: ") {
			data := strings.TrimSpace(line[6:])
			if data == "[DONE]" {
				r.done = true
				return
			}
			var ch struct {
				Choices []struct {
					Finish *string `json:"finish_reason"`
					Delta  struct {
						Content *string `json:"content"`
					} `json:"delta"`
				} `json:"choices"`
				Error *struct {
					Message string `json:"message"`
					Code    string `json:"code"`
				} `json:"error"`
			}
			if json.Unmarshal([]byte(data), &ch) == nil {
				if ch.Error != nil {
					r.code, r.msg = ch.Error.Code, clip(ch.Error.Message, 200)
					if r.code == "" {
						r.code = "stream_error"
					}
				}
				for _, c := range ch.Choices {
					if c.Delta.Content != nil && *c.Delta.Content != "" {
						if r.ttfb == 0 {
							r.ttfb = time.Since(t)
						}
						r.content += *c.Delta.Content
						chunks++
					}
					if c.Finish != nil && *c.Finish != "" {
						r.finish = *c.Finish
					}
				}
			}
			if cancelAfter > 0 && chunks >= cancelAfter && r.finish == "" {
				r.cancelled = true
				cancel() // the person closes the answer midway
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				r.err = err
			}
			return
		}
	}
}

// chatTurn sends one turn, judges the answer and logs it.
func (p *Person) chatTurn(r *rand.Rand, kind string, conv int64, turn int, msgs []map[string]string, burst bool, forceLocal string) (string, bool) {
	h := p.h
	_, seg, _, _ := p.proc.snapshot()
	member := len(p.myGroups()) > 0
	model := "smol"
	if forceLocal != "" {
		model = forceLocal
	} else if r.Intn(5) == 0 && h.modelID != "" {
		model = h.modelID
	}
	stream := r.Intn(10) < 6 && !burst && forceLocal == ""
	auth := r.Intn(2) == 0
	cancelAfter := 0
	if stream && r.Intn(100) < 8 {
		cancelAfter = 1 + r.Intn(6)
	}
	maxTok := 32 + r.Intn(65)
	avail, up := h.serversAvail(), p.sinceStart()
	marker := ""
	if n := len(msgs); n > 0 {
		if i := strings.Index(msgs[n-1]["content"], "SOAKMARK-"); i >= 0 {
			marker = msgs[n-1]["content"][i:]
		}
	}
	t := time.Now()
	res := p.chatOnce(model, msgs, maxTok, stream, auth, cancelAfter, 120*time.Second)
	a := Action{Actor: p.Name, Kind: kind, Status: res.status, Code: res.code, Stream: stream, Auth: auth, Conv: conv, Turn: turn,
		Marker: marker, Burst: burst, Servers: avail, Up: up, DurMs: ms(res.dur), TTFBMs: ms(res.ttfb), Chars: len(res.content)}
	if q, ok := h.byPeer.Load(res.servedBy); ok {
		a.Served = q.(*Person).Name
	} else if res.servedBy != "" {
		a.Served = clip(res.servedBy, 16)
	}
	ok := false
	switch {
	case !member:
		a.Expect = "refused"
		if res.status == 200 {
			a.Result = "served_to_non_member"
			h.fail("removed_member_served", p.Name, "a request of a node that is in no group was answered", map[string]any{"marker": marker, "served_by": a.Served})
		} else {
			a.Result = "refused_ok"
			a.Detail = clip(res.msg, 160)
			if res.err != nil {
				a.Detail = clip(res.err.Error(), 160)
			}
		}
	case res.cancelled:
		a.Result = "cancelled"
	case res.status == 200 && res.err == nil && res.code == "" && res.content != "" && res.finish != "" && (res.done || !stream):
		a.Result = "ok"
		ok = true
	case !p.stable(seg):
		a.Result = "interrupted"
		a.Detail = "this node was stopped during the request"
	case res.status == 200:
		// An answer began and is not whole.
		a.Result = "bad_answer"
		why := []string{}
		if res.content == "" {
			why = append(why, "empty content")
		}
		if res.finish == "" {
			why = append(why, "no finish reason")
		}
		if stream && !res.done {
			why = append(why, "no [DONE]")
		}
		if res.code != "" {
			why = append(why, "error in the answer: "+res.code+" "+res.msg)
		}
		if res.err != nil {
			why = append(why, "read error: "+clip(res.err.Error(), 120))
		}
		a.Detail = strings.Join(why, "; ")
		if time.Now().UnixMilli()-lastServerChange.Load() < res.dur.Milliseconds()+10_000 {
			a.Result = "bad_answer_server_change"
		} else {
			h.fail("chat_bad_answer", p.Name, a.Detail, map[string]any{"marker": marker, "served_by": a.Served, "stream": stream, "status": res.status, "chars": len(res.content), "finish": res.finish})
		}
	default:
		a.Result = "error"
		a.Detail = clip(res.msg, 200)
		if res.err != nil {
			a.Detail = clip(res.err.Error(), 200)
			if a.Code == "" {
				a.Code = "transport"
			}
		}
		recent := time.Now().UnixMilli()-lastServerChange.Load() < res.dur.Milliseconds()+10_000
		switch {
		case burst && (res.status == 429 || res.status == 503):
			a.Result = "busy"
		case avail == 0:
			a.Result = "error_no_server"
		case recent:
			a.Result = "error_server_change"
		case up < 30:
			a.Result = "error_warmup"
		default:
			h.fail("chat_error", p.Name, fmt.Sprintf("HTTP %d %s: %s", res.status, a.Code, a.Detail), map[string]any{"marker": marker, "stream": stream, "servers_avail": avail, "since_start_s": up, "dur_ms": ms(res.dur)})
		}
	}
	h.logAction(a, t)
	return res.content, ok
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func (p *Person) prompt(r *rand.Rand, first bool) string {
	n := p.h.markN.Add(1)
	var s string
	if first {
		s = fmt.Sprintf(asks[r.Intn(len(asks))], topics[r.Intn(len(topics))])
	} else {
		s = followUps[r.Intn(len(followUps))]
		if strings.Contains(s, "%s") {
			s = fmt.Sprintf(s, topics[r.Intn(len(topics))])
		}
	}
	return fmt.Sprintf("%s SOAKMARK-%d", s, n)
}

// conversation is a chat of 2 to 6 turns with think time between them.
func (p *Person) conversation(r *rand.Rand) {
	h := p.h
	conv := h.convN.Add(1)
	turns := 2 + r.Intn(5)
	var msgs []map[string]string
	for i := 1; i <= turns; i++ {
		if h.phaseEnd.Load() || h.ctx.Err() != nil {
			return
		}
		p.act.Lock()
		if !p.isUp() {
			p.act.Unlock()
			return
		}
		msgs = append(msgs, map[string]string{"role": "user", "content": p.prompt(r, i == 1)})
		ans, ok := p.chatTurn(r, "chat", conv, i, msgs, false, "")
		p.act.Unlock()
		if !ok {
			return
		}
		msgs = append(msgs, map[string]string{"role": "assistant", "content": ans})
		h.sleep(h.scaled(time.Duration(4+r.Intn(22)) * time.Second))
	}
}

// burst sends several requests at the same moment.
func (p *Person) burst(r *rand.Rand) {
	h := p.h
	p.act.Lock()
	defer p.act.Unlock()
	if !p.isUp() {
		return
	}
	n := 4 + r.Intn(4)
	conv := h.convN.Add(1)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		rr := rand.New(rand.NewSource(r.Int63()))
		msgs := []map[string]string{{"role": "user", "content": p.prompt(rr, true)}}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p.chatTurn(rr, "chat_burst", conv, i+1, msgs, true, "")
		}(i)
	}
	wg.Wait()
}

// sendNote writes a room message, or a message to one member.
func (p *Person) sendNote(r *rand.Rand, dm bool) {
	h := p.h
	p.act.Lock()
	defer p.act.Unlock()
	if !p.isUp() {
		return
	}
	_, seg, _, _ := p.proc.snapshot()
	gs := p.myGroups()
	var g *Group
	expectFail := false
	if len(gs) == 0 {
		// A removed member tries the room of the group it was in.
		g, expectFail, dm = h.groups["friends"], true, false
	} else {
		g = gs[r.Intn(len(gs))]
	}
	to, toName := "room", ""
	if dm {
		var others []*Person
		for _, name := range g.current() {
			if q := h.person(name); q != nil && q != p && q.peer() != "" {
				others = append(others, q)
			}
		}
		if len(others) == 0 {
			return
		}
		q := others[r.Intn(len(others))]
		to, toName = q.peer(), q.Name
	}
	n := h.msgN.Add(1)
	marker := fmt.Sprintf("SOAKMSG-%d", n)
	text := fmt.Sprintf("%s from %s: note about %s", marker, p.Name, topics[r.Intn(len(topics))])
	t := time.Now()
	var out struct {
		ID string `json:"id"`
	}
	err := p.admin(20*time.Second, "POST", "/admin/notes/send", map[string]string{"group": g.ID, "to": to, "text": text}, &out)
	kind := "msg_room"
	if dm {
		kind = "msg_direct"
	}
	a := Action{Actor: p.Name, Kind: kind, Marker: marker, Group: g.Name, Servers: h.serversAvail(), Up: p.sinceStart(), Detail: toName}
	m := &Msg{Marker: marker, Group: g, DM: dm, From: p.Name, To: toName, Sent: t, ID: out.ID, FromRemoved: expectFail}
	switch {
	case expectFail && err != nil:
		a.Result, a.Expect, a.Detail = "refused_ok", "refused", clip(err.Error(), 160)
	case expectFail:
		a.Result, a.Expect = "accepted_from_non_member", "refused"
		m.SendOK = true
		h.track.add(m) // nobody may see it: checked at the end
	case err == nil:
		a.Result = "ok"
		m.SendOK = true
		h.track.add(m)
		h.track.seen(p, g.ID, marker, out.ID, time.Now())
	case !p.stable(seg):
		a.Result = "interrupted"
	default:
		a.Result, a.Detail = "error", clip(err.Error(), 200)
		var ae *apiErr
		if errors.As(err, &ae) {
			a.Status, a.Code = ae.Status, ae.Code
		}
		h.fail("message_send_failed", p.Name, a.Detail, map[string]any{"marker": marker, "group": g.Name, "to": toName})
	}
	h.logAction(a, t)
}

func (h *Harness) person(name string) *Person {
	for _, p := range h.people {
		if p.Name == name {
			return p
		}
	}
	return nil
}

func (p *Person) peer() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.peerID
}

// readNotes opens the messages as the page does: overview, one thread, mark read.
func (p *Person) readNotes(r *rand.Rand) {
	h := p.h
	p.act.Lock()
	defer p.act.Unlock()
	gs := p.myGroups()
	if !p.isUp() || len(gs) == 0 {
		return
	}
	_, seg, _, _ := p.proc.snapshot()
	g := gs[r.Intn(len(gs))]
	t := time.Now()
	var ov struct {
		Convs []struct {
			With   string `json:"with"`
			Unread int    `json:"unread"`
			Count  int    `json:"count"`
		} `json:"convs"`
	}
	a := Action{Actor: p.Name, Kind: "msg_read", Group: g.Name, Result: "ok"}
	err := p.admin(15*time.Second, "GET", "/admin/notes?group="+g.ID, nil, &ov)
	if err == nil && len(ov.Convs) > 0 {
		c := ov.Convs[0]
		for _, x := range ov.Convs {
			if x.Unread > 0 {
				c = x
				break
			}
		}
		var th []json.RawMessage
		if err = p.admin(15*time.Second, "GET", "/admin/notes/thread?group="+g.ID+"&with="+c.With+"&limit=50", nil, &th); err == nil {
			a.Detail = fmt.Sprintf("conversations=%d shown=%d unread=%d", len(ov.Convs), len(th), c.Unread)
			err = p.admin(15*time.Second, "POST", "/admin/notes/read", map[string]string{"group": g.ID, "with": c.With}, nil)
		}
	}
	if err != nil {
		if !p.stable(seg) {
			a.Result = "interrupted"
		} else {
			a.Result, a.Detail = "error", clip(err.Error(), 200)
			h.fail("message_read_failed", p.Name, a.Detail, nil)
		}
	}
	h.logAction(a, t)
}

// look lists models, members or status, through the command line or the API.
func (p *Person) look(r *rand.Rand) {
	h := p.h
	p.act.Lock()
	defer p.act.Unlock()
	if !p.isUp() {
		return
	}
	_, seg, _, _ := p.proc.snapshot()
	t := time.Now()
	a := Action{Actor: p.Name, Result: "ok"}
	var err error
	switch r.Intn(4) {
	case 0:
		a.Kind = "cli_model_list"
		var out string
		out, err = p.cli(30*time.Second, "", "model", "list")
		a.Detail = fmt.Sprintf("lines=%d", strings.Count(out, "\n"))
		if err != nil {
			a.Detail = clip(out, 200)
		}
	case 1:
		a.Kind = "cli_status"
		var out string
		out, err = p.cli(30*time.Second, "", "status")
		a.Detail = fmt.Sprintf("lines=%d", strings.Count(out, "\n"))
		if err != nil {
			a.Detail = clip(out, 200)
		}
	case 2:
		a.Kind = "api_models"
		var out struct {
			Data []json.RawMessage `json:"data"`
		}
		err = p.admin(20*time.Second, "GET", "/v1/models", nil, &out)
		a.Detail = fmt.Sprintf("models=%d", len(out.Data))
	default:
		a.Kind = "cli_group_list"
		var out string
		out, err = p.cli(30*time.Second, "", "group", "list")
		a.Detail = fmt.Sprintf("lines=%d", strings.Count(out, "\n"))
		if err != nil {
			a.Detail = clip(out, 200)
		}
	}
	if err != nil {
		if !p.stable(seg) {
			a.Result = "interrupted"
		} else {
			a.Result = "error"
			if a.Detail == "" {
				a.Detail = clip(err.Error(), 200)
			}
			h.fail("list_failed", p.Name, a.Kind+": "+a.Detail, nil)
		}
	}
	h.logAction(a, t)
}

// PullProgress is one line of the pull's answer.
type PullProgress struct {
	ModelID    string `json:"model_id"`
	Alias      string `json:"alias"`
	Sources    int    `json:"sources"`
	Relayed    int    `json:"relayed"`
	DoneBytes  int64  `json:"done_bytes"`
	TotalBytes int64  `json:"total_bytes"`
	BadPieces  int64  `json:"bad_pieces"`
	Done       bool   `json:"done"`
	Error      string `json:"error"`
}

// pull downloads the model from the group, checks that it is whole and,
// the first time, that it can be served here. The caller holds p.act.
func (p *Person) pull(r *rand.Rand) bool {
	h := p.h
	_, seg, _, _ := p.proc.snapshot()
	p.mu.Lock()
	tok, cl := p.token, p.client
	p.mu.Unlock()
	t := time.Now()
	a := Action{Actor: p.Name, Kind: "pull", Servers: h.serversAvail(), Up: p.sinceStart()}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", p.api()+"/admin/models/pull", strings.NewReader(`{"model":"smol"}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	var last PullProgress
	maxSrc, maxRel := 0, 0
	errText := ""
	resp, err := cl.Do(req)
	if err != nil {
		errText = err.Error()
	} else {
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			e := decodeErr(resp.StatusCode, b)
			a.Status, a.Code, errText = e.Status, e.Code, e.Msg
		} else {
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 64<<10), 1<<20)
			for sc.Scan() {
				var pp PullProgress
				if json.Unmarshal(sc.Bytes(), &pp) != nil {
					continue
				}
				if pp.Error != "" {
					errText = pp.Error
					break
				}
				last = pp
				if pp.Sources > maxSrc {
					maxSrc = pp.Sources
				}
				if pp.Relayed > maxRel {
					maxRel = pp.Relayed
				}
			}
			if errText == "" && !last.Done {
				errText = "the download ended without finishing"
				if sc.Err() != nil {
					errText += ": " + sc.Err().Error()
				}
			}
		}
	}
	a.DurMs = ms(time.Since(t))
	a.Detail = fmt.Sprintf("sources_max=%d relayed_max=%d bad_pieces=%d bytes=%d", maxSrc, maxRel, last.BadPieces, last.DoneBytes)
	if errText != "" {
		switch {
		case !p.stable(seg):
			a.Result = "interrupted"
		case a.Servers == 0:
			a.Result = "error_no_server"
			a.Detail += " error: " + clip(errText, 200)
		default:
			a.Result = "error"
			a.Detail += " error: " + clip(errText, 200)
			h.fail("pull_failed", p.Name, clip(errText, 300), map[string]any{"sources_max": maxSrc, "relayed_max": maxRel, "dur_ms": a.DurMs})
		}
		h.logAction(a, t)
		return false
	}
	lm, err := p.localModel()
	if err != nil || lm == nil || !lm.Complete {
		a.Result = "not_complete"
		h.fail("pull_not_verified", p.Name, fmt.Sprintf("after a finished download the node does not list a complete local model (err=%v)", err), nil)
		h.logAction(a, t)
		return false
	}
	a.Result = "ok"
	h.logAction(a, t)
	p.mu.Lock()
	p.hasModel = true
	p.pulls++
	first := p.pulls == 1
	p.mu.Unlock()
	if !first {
		return true
	}
	// Can the copy be served? Load it, ask it once from this node, unload it.
	t = time.Now()
	c := Action{Actor: p.Name, Kind: "serve_check", Result: "ok"}
	err = p.admin(90*time.Second, "POST", "/admin/models/serve", map[string]any{"model": lm.ID, "serve": true}, nil)
	if err == nil {
		res := p.chatOnce(lm.ID, []map[string]string{{"role": "user", "content": p.prompt(r, true)}}, 24, false, true, 0, 60*time.Second)
		c.Status, c.Code = res.status, res.code
		if q, ok := h.byPeer.Load(res.servedBy); ok {
			c.Served = q.(*Person).Name
		} else {
			c.Served = clip(res.servedBy, 16)
		}
		if res.status != 200 || res.content == "" || res.finish == "" {
			err = fmt.Errorf("the local model did not answer: HTTP %d %s %s %v", res.status, res.code, res.msg, res.err)
		} else if c.Served != p.Name && c.Served != "local" {
			err = fmt.Errorf("the answer came from %q, not from this node's own copy", c.Served)
		}
		if e2 := p.admin(60*time.Second, "POST", "/admin/models/serve", map[string]any{"model": lm.ID, "serve": false}, nil); e2 != nil && err == nil {
			err = fmt.Errorf("unloading failed: %w", e2)
		}
	}
	if err != nil {
		if !p.stable(seg) {
			c.Result = "interrupted"
		} else {
			c.Result, c.Detail = "error", clip(err.Error(), 240)
			h.fail("pulled_model_not_served", p.Name, c.Detail, nil)
		}
	}
	h.logAction(c, t)
	return true
}

// removeModel deletes the person's copy with the command line; the next
// session pulls it again.
func (p *Person) removeModel() {
	h := p.h
	p.act.Lock()
	defer p.act.Unlock()
	if !p.isUp() {
		return
	}
	_, seg, _, _ := p.proc.snapshot()
	t := time.Now()
	a := Action{Actor: p.Name, Kind: "model_rm", Result: "ok"}
	out, err := p.cli(60*time.Second, "", "model", "rm", h.modelID)
	if err == nil {
		if lm, e2 := p.localModel(); e2 == nil && lm != nil {
			err = errors.New("the model is still listed as local after model rm")
		}
	}
	if err != nil {
		if !p.stable(seg) {
			a.Result = "interrupted"
		} else {
			a.Result, a.Detail = "error", clip(out+" "+err.Error(), 240)
			h.fail("model_rm_failed", p.Name, a.Detail, nil)
		}
	} else {
		p.mu.Lock()
		p.hasModel = false
		p.rms++
		p.mu.Unlock()
	}
	h.logAction(a, t)
}

// pauseAWhile stops sharing (the whole node, or one group) and starts it
// again one to three minutes later.
func (p *Person) pauseAWhile(r *rand.Rand, groupLevel bool) {
	h := p.h
	set := func(on bool) bool {
		p.act.Lock()
		defer p.act.Unlock()
		if !p.isUp() {
			return false
		}
		_, seg, _, _ := p.proc.snapshot()
		t := time.Now()
		a := Action{Actor: p.Name, Result: "ok"}
		var out string
		var err error
		if on {
			serverChanged()
		}
		switch {
		case groupLevel && on:
			a.Kind = "group_pause"
			out, err = p.cli(30*time.Second, "", "group", "pause", "--group", h.groups["friends"].ID)
		case groupLevel:
			a.Kind = "group_resume"
			out, err = p.cli(30*time.Second, "", "group", "resume", "--group", h.groups["friends"].ID)
		case on:
			a.Kind = "pause"
			out, err = p.cli(30*time.Second, "", "pause")
		default:
			a.Kind = "resume"
			out, err = p.cli(30*time.Second, "", "resume")
		}
		if err != nil {
			if !p.stable(seg) {
				a.Result = "interrupted"
			} else {
				a.Result, a.Detail = "error", clip(out, 200)
				h.fail("pause_failed", p.Name, a.Kind+": "+a.Detail, nil)
			}
		} else {
			p.mu.Lock()
			if groupLevel {
				p.groupPaused = on
			} else {
				p.paused = on
			}
			if !on {
				p.servingSince = time.Now()
			}
			p.mu.Unlock()
		}
		h.logAction(a, t)
		return err == nil
	}
	if !set(true) {
		return
	}
	h.sleep(h.scaled(time.Duration(60+r.Intn(120)) * time.Second))
	for i := 0; i < 200 && h.ctx.Err() == nil; i++ {
		if p.isUp() {
			// After a restart the node may have forgotten the pause: look.
			if st, err := p.status(); err == nil {
				paused := st.Paused
				if groupLevel {
					paused = false
					for _, g := range st.Groups {
						paused = paused || g.Settings.Paused
					}
				}
				if !paused {
					p.mu.Lock()
					p.paused, p.groupPaused = false, false
					p.mu.Unlock()
					return
				}
			}
			if set(false) {
				return
			}
		}
		h.sleep(3 * time.Second)
	}
}

// serveCycle unloads the model and loads it again one to three minutes later.
func (p *Person) serveCycle(r *rand.Rand) {
	h := p.h
	set := func(on bool) bool {
		p.act.Lock()
		defer p.act.Unlock()
		if !p.isUp() {
			return false
		}
		_, seg, _, _ := p.proc.snapshot()
		t := time.Now()
		a := Action{Actor: p.Name, Kind: "model_stop", Result: "ok"}
		verb := "stop"
		if on {
			a.Kind, verb = "model_serve", "serve"
		} else {
			serverChanged()
			p.mu.Lock()
			p.serving = false
			p.mu.Unlock()
		}
		out, err := p.cli(120*time.Second, "", "model", verb, "smol")
		if err != nil {
			if !p.stable(seg) {
				a.Result = "interrupted"
			} else {
				a.Result, a.Detail = "error", clip(out, 200)
				h.fail("serve_switch_failed", p.Name, a.Kind+": "+a.Detail, nil)
			}
		} else if on {
			p.mu.Lock()
			p.serving, p.servingSince = true, time.Now()
			p.mu.Unlock()
		}
		h.logAction(a, t)
		return err == nil
	}
	if !set(false) {
		return
	}
	h.sleep(h.scaled(time.Duration(60+r.Intn(120)) * time.Second))
	for i := 0; i < 200 && h.ctx.Err() == nil; i++ {
		if p.isUp() {
			if lm, err := p.localModel(); err == nil && lm != nil && lm.Serving {
				p.mu.Lock()
				if !p.serving {
					p.serving, p.servingSince = true, time.Now()
				}
				p.mu.Unlock()
				return
			}
			if set(true) {
				return
			}
		}
		h.sleep(3 * time.Second)
	}
}

// actor is the person: sessions of a few actions with think time, and
// minutes of doing nothing between them.
func (p *Person) actor(r *rand.Rand, wantsPull bool, pullAt time.Time) {
	h := p.h
	for !h.phaseEnd.Load() && h.ctx.Err() == nil {
		if !p.isUp() {
			h.sleep(2 * time.Second)
			continue
		}
		p.mu.Lock()
		removed, has := p.removed, p.hasModel
		p.mu.Unlock()
		if wantsPull && !has && !removed && time.Now().After(pullAt) && len(p.myGroups()) > 0 {
			p.act.Lock()
			if p.isUp() {
				if !p.pull(r) {
					pullAt = time.Now().Add(h.scaled(2 * time.Minute)) // try again later, as a person would
				}
			}
			p.act.Unlock()
		}
		n := 1 + r.Intn(4)
		for i := 0; i < n && !h.phaseEnd.Load() && h.ctx.Err() == nil && p.isUp(); i++ {
			p.oneAction(r, removed)
			h.sleep(h.scaled(time.Duration(5+r.Intn(26)) * time.Second))
		}
		h.sleep(h.scaled(time.Duration(180+r.Intn(360)) * time.Second))
	}
}

func (p *Person) oneAction(r *rand.Rand, removed bool) {
	h := p.h
	if removed {
		// It has no group any more; what it still tries must be refused.
		if r.Intn(2) == 0 {
			p.act.Lock()
			if p.isUp() {
				p.chatTurn(r, "chat", h.convN.Add(1), 1, []map[string]string{{"role": "user", "content": p.prompt(r, true)}}, false, "")
			}
			p.act.Unlock()
		} else {
			p.sendNote(r, false)
		}
		return
	}
	if len(p.myGroups()) == 0 {
		return
	}
	p.mu.Lock()
	has, rms := p.hasModel, p.rms
	p.mu.Unlock()
	x := r.Intn(100)
	switch {
	case x < 40:
		p.conversation(r)
	case x < 58:
		p.sendNote(r, false)
	case x < 68:
		p.sendNote(r, true)
	case x < 78:
		p.readNotes(r)
	case x < 90:
		p.look(r)
	case x < 93:
		p.burst(r)
	case x < 96:
		switch {
		case p.Server && !p.LongLived:
			if r.Intn(2) == 0 {
				p.pauseAWhile(r, false)
			} else {
				p.serveCycle(r)
			}
		case p.Server && p.Private:
			p.pauseAWhile(r, true)
		default:
			p.readNotes(r)
		}
	default:
		if !p.Server && has && rms < 1 {
			p.removeModel()
		} else {
			p.look(r)
		}
	}
}
