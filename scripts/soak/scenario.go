package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

// cast decides who is who. For 20 people: 4 serve (p01 the owner, p02,
// p03 behind the relay, p04 which also stops and starts), 8 are private,
// and p01 p02 p03 p05 p06 p07 run for the whole time.
func (h *Harness) cast() {
	n := h.nPeople
	private := map[int]bool{3: true, 5: true, 6: true, 8: true, 9: true, 10: true, 11: true, 12: true}
	long := map[int]bool{1: true, 2: true, 3: true, 5: true, 6: true, 7: true}
	server := map[int]bool{1: true, 2: true, 3: true, 4: true}
	for i := 1; i <= n+2; i++ {
		p := &Person{h: h, Idx: i, Name: fmt.Sprintf("p%02d", i), apiPort: h.basePort + i, p2pPort: h.basePort + 100 + i}
		p.Private, p.Server, p.LongLived = private[i], server[i], long[i]
		if i == n { // the member that is removed later
			p.LongLived = false
		}
		if i > n {
			p.Late, p.Private, p.Server, p.LongLived = true, i == n+2, false, false
		}
		p.dir = filepath.Join(h.out, "nodes", p.Name)
		p.proc.Name = p.Name
		h.people = append(h.people, p)
	}
}

func freeGB(path string) float64 {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return -1
	}
	return float64(st.Bavail) * float64(st.Bsize) / (1 << 30)
}

// invite asks the group's owner for a token for one person.
func (h *Harness) invite(g *Group) (string, error) {
	var out struct {
		Token string `json:"token"`
	}
	if err := g.Owner.admin(20*time.Second, "POST", "/admin/group/invite", map[string]any{"group": g.ID, "ttl_seconds": 3600, "uses": 1}, &out); err != nil {
		return "", err
	}
	h.mu.Lock()
	h.tokens = append(h.tokens, out.Token)
	h.mu.Unlock()
	return out.Token, nil
}

// join brings a person into a group: the owner makes an invite and the
// person pastes it into "group join" (standard input).
func (h *Harness) join(p *Person, g *Group) bool {
	for try := 1; try <= 6 && h.ctx.Err() == nil; try++ {
		t := time.Now()
		a := Action{Actor: p.Name, Kind: "group_join", Group: g.Name, Result: "ok", Turn: try}
		tok, err := h.invite(g)
		out := ""
		if err == nil {
			out, err = p.cli(90*time.Second, tok+"\n", "group", "join", "--share-all")
			out = strings.ReplaceAll(out, tok, "[token]")
			if err == nil && !strings.Contains(out, "Joined group") {
				err = errors.New("no 'Joined group' line")
			}
		}
		if err == nil {
			g.join(p.Name, time.Now())
			h.logAction(a, t)
			return true
		}
		a.Result, a.Detail = "error", clip(out+" "+err.Error(), 240)
		h.logAction(a, t)
		if try == 6 {
			h.fail("join_failed", p.Name, a.Detail, map[string]any{"group": g.Name, "tries": try})
		}
		h.sleep(3 * time.Second)
	}
	return false
}

// identify reads the node's own ID and tells the harness about it.
func (p *Person) identify() error {
	st, err := p.status()
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.peerID = st.PeerID
	p.mu.Unlock()
	p.h.byPeer.Store(st.PeerID, p)
	return nil
}

// importAndServe is what a person with the model file does.
func (p *Person) importAndServe() error {
	h := p.h
	t := time.Now()
	out, err := p.cli(5*time.Minute, "", "model", "import", h.model, "--alias", "smol", "--serve", "--redistribution", "allowed")
	a := Action{Actor: p.Name, Kind: "model_import", Result: "ok"}
	if err != nil || !strings.Contains(out, "loaded and serving") {
		a.Result, a.Detail = "error", clip(out, 240)
		h.logAction(a, t)
		h.fail("import_failed", p.Name, a.Detail, nil)
		return fmt.Errorf("import: %s", clip(out, 200))
	}
	h.logAction(a, t)
	lm, err := p.localModel()
	if err != nil || lm == nil {
		return fmt.Errorf("no local model after import: %v", err)
	}
	h.mu.Lock()
	h.modelID = lm.ID
	h.mu.Unlock()
	p.mu.Lock()
	p.hasModel, p.serving, p.servingSince = true, true, time.Now()
	p.mu.Unlock()
	return nil
}

func (h *Harness) run(minFree float64) error {
	if g := freeGB(h.out); g < minFree+2 {
		return fmt.Errorf("only %.1f GB free on the disk", g)
	}
	if _, err := os.Stat(h.model); err != nil {
		return err
	}
	h.cast()
	for _, p := range h.people {
		for _, port := range []int{p.apiPort, p.p2pPort} {
			if err := portFree(port); err != nil {
				return fmt.Errorf("port %d is in use: %w", port, err)
			}
		}
	}
	if err := h.startRelay(); err != nil {
		return err
	}
	h.logf("relay up, %d address(es)", len(h.relayAd))
	owner := h.people[0]
	if err := owner.start(); err != nil {
		return err
	}
	if err := owner.identify(); err != nil {
		return err
	}
	if err := owner.importAndServe(); err != nil {
		return err
	}
	if out, err := owner.cli(30*time.Second, "", "group", "create", "friends", "--share-all"); err != nil {
		return fmt.Errorf("group create: %s", out)
	}
	if err := h.relayAllow(owner.peerID); err != nil {
		return err
	}
	if out, err := owner.cli(30*time.Second, "", append([]string{"group", "relay", "add"}, h.relayAd...)...); err != nil {
		return fmt.Errorf("group relay add: %s", out)
	}
	st, err := owner.status()
	if err != nil || len(st.Groups) != 1 {
		return fmt.Errorf("owner status after group create: %v", err)
	}
	g := &Group{Name: "friends", ID: st.Groups[0].ID, Owner: owner, members: map[string][]span{}}
	g.join(owner.Name, time.Now())
	h.mu.Lock()
	h.groups["friends"] = g
	h.mu.Unlock()
	h.t0 = time.Now()
	h.logf("setup done: owner serves the model, group made, relay named. Activity starts now for %s", h.duration)
	h.safeGo("monitor", func() { h.monitor(minFree) })
	h.safeGo("watch-"+owner.Name, owner.watch)
	h.safeGo("actor-"+owner.Name, func() { owner.actor(h.rng(owner.Idx), false, time.Time{}) })

	plan := h.rng(999)
	n := h.nPeople
	removedIdx := n
	// The first people join over the first minutes, the serving ones first.
	for _, p := range h.people[1:] {
		p := p
		var joinAt time.Duration
		switch {
		case p.Late:
			continue
		case p.Server:
			joinAt = time.Duration(5+plan.Intn(40)) * time.Second
		default:
			joinAt = h.scaled(time.Duration(30+plan.Intn(330)) * time.Second)
			if joinAt < 20*time.Second {
				joinAt = time.Duration(20+plan.Intn(40)) * time.Second
			}
		}
		wants := !p.Server && (p.Private || plan.Intn(100) < 70) && p.Idx != removedIdx
		pullAfter := h.scaled(time.Duration(60+plan.Intn(1500)) * time.Second)
		h.safeGo("life-"+p.Name, func() { h.life(p, joinAt, wants, pullAfter) })
	}
	h.safeGo("events", func() { h.events(plan.Int63()) })

	h.sleep(time.Until(h.t0.Add(h.duration)))
	h.phaseEnd.Store(true)
	if h.ctx.Err() != nil {
		return fmt.Errorf("stopped early: %w", contextCause(h))
	}
	h.logf("activity time is over: every node is brought back, then the last checks")
	h.settle()
	return nil
}

func contextCause(h *Harness) error { return context.Cause(h.ctx) }

// life is one person from the first start to the end of the run.
func (h *Harness) life(p *Person, joinAt time.Duration, wantsPull bool, pullAfter time.Duration) {
	if !h.sleep(time.Until(h.t0.Add(joinAt))) {
		return
	}
	p.act.Lock()
	err := p.start()
	if err == nil {
		err = p.identify()
	}
	if err != nil {
		p.act.Unlock()
		h.fail("start_failed", p.Name, err.Error(), nil)
		return
	}
	ok := h.join(p, h.groups["friends"])
	if ok && p.Server {
		if err := p.importAndServe(); err != nil {
			h.logf("%s: %v", p.Name, err)
		}
	}
	p.act.Unlock()
	if !ok {
		return
	}
	h.safeGo("watch-"+p.Name, p.watch)
	if !p.LongLived {
		h.safeGo("restarts-"+p.Name, func() { h.restarts(p) })
	}
	p.actor(h.rng(p.Idx), wantsPull, time.Now().Add(pullAfter))
}

// restarts takes the person offline a few times: the app is closed
// (SIGTERM) and opened again 1 to 10 minutes later. Two people crash once
// (SIGKILL).
func (h *Harness) restarts(p *Person) {
	r := h.rng(5000 + p.Idx)
	k := 2 + r.Intn(3)
	lo, hi := 0.10, 0.92
	if p.Late {
		lo = 0.42
	}
	if p.Idx == h.nPeople {
		lo = 0.33 // the member that is removed stays up until then
	}
	var starts []float64
	for i := 0; i < k; i++ {
		starts = append(starts, lo+r.Float64()*(hi-lo))
	}
	sort.Float64s(starts)
	crashAt := -1
	if p.Idx == 4 || p.Idx == 13 || (h.nPeople < 13 && p.Idx == 5) {
		crashAt = r.Intn(k)
	}
	for i, f := range starts {
		if !h.sleep(time.Until(h.t0.Add(time.Duration(f*float64(h.duration))))) || h.phaseEnd.Load() {
			return
		}
		off := h.scaled(time.Duration(60+r.Intn(540)) * time.Second)
		if i == crashAt {
			// A crash comes at any moment, also in the middle of a request.
			off = h.scaled(time.Duration(20+r.Intn(70)) * time.Second)
			if p.Server {
				serverChanged()
			}
			h.logf("%s: crash (SIGKILL), back in %s", p.Name, off.Round(time.Second))
			p.stop(true)
		} else {
			p.act.Lock()
			if p.Server {
				serverChanged()
			}
			h.logf("%s: goes offline (SIGTERM) for %s", p.Name, off.Round(time.Second))
			p.stop(false)
			p.act.Unlock()
		}
		if !h.sleep(off) {
			return
		}
		h.bringBack(p)
	}
}

// bringBack starts a stopped node and checks that it is what it was: the
// same identity, groups, model and messages.
func (h *Harness) bringBack(p *Person) {
	p.act.Lock()
	defer p.act.Unlock()
	if p.isUp() {
		return
	}
	p.mu.Lock()
	wasPeer, hadModel := p.peerID, p.hasModel
	p.mu.Unlock()
	t := time.Now()
	a := Action{Actor: p.Name, Kind: "restart", Result: "ok"}
	if err := p.start(); err != nil {
		a.Result, a.Detail = "error", err.Error()
		h.logAction(a, t)
		h.fail("restart_failed", p.Name, err.Error(), map[string]any{"last_lines": tailFile(p.proc.logPath, 20)})
		return
	}
	a.DurMs = ms(time.Since(t))
	var problems []string
	st, err := p.status()
	if err != nil {
		problems = append(problems, "status: "+err.Error())
	} else {
		if st.PeerID != wasPeer {
			problems = append(problems, "the node has another ID than before")
		}
		have := map[string]bool{}
		for _, g := range st.Groups {
			have[g.ID] = true
		}
		for _, g := range p.myGroups() {
			if !have[g.ID] {
				problems = append(problems, "group "+g.Name+" is gone")
			}
		}
		p.mu.Lock()
		p.paused, p.groupPaused = st.Paused, false
		for _, g := range st.Groups {
			p.groupPaused = p.groupPaused || g.Settings.Paused
		}
		p.mu.Unlock()
	}
	lm, err := p.localModel()
	// A model that was serving is loaded again in the background: give it a moment.
	for i := 0; i < 16 && p.Server && err == nil && lm != nil && !lm.Serving; i++ {
		time.Sleep(500 * time.Millisecond)
		lm, err = p.localModel()
	}
	switch {
	case err != nil:
		problems = append(problems, "models: "+err.Error())
	case hadModel && (lm == nil || !lm.Complete):
		problems = append(problems, "the model that was here before is not listed as complete")
	}
	serving := lm != nil && lm.Serving
	a.Detail = fmt.Sprintf("serving_after_restart=%v paused_after_restart=%v", serving, st != nil && st.Paused)
	if p.Server && lm != nil && !serving {
		if out, err := p.cli(120*time.Second, "", "model", "serve", "smol"); err != nil {
			problems = append(problems, "model serve after restart: "+clip(out, 160))
		} else {
			serving = true
		}
	}
	p.mu.Lock()
	p.serving = serving && p.Server
	p.servingSince = time.Now()
	p.mu.Unlock()
	if miss, had, err := p.missingAfterRestart(); err != nil {
		problems = append(problems, "messages: "+err.Error())
	} else {
		a.Detail += fmt.Sprintf(" messages_before=%d missing=%d", had, miss)
		if miss > 0 {
			problems = append(problems, fmt.Sprintf("%d of %d messages shown before the restart are gone", miss, had))
		}
	}
	if len(problems) > 0 {
		a.Result = "changed"
		h.fail("restart_lost_state", p.Name, strings.Join(problems, "; "), nil)
	}
	h.logAction(a, t)
}

// events are the changes of membership at fixed moments of the run.
func (h *Harness) events(seed int64) {
	r := rand.New(rand.NewSource(seed))
	n := h.nPeople
	owner := h.people[0]
	g := h.groups["friends"]

	// About minute 30: the owner removes one member.
	if !h.at(0.25) {
		return
	}
	victim := h.people[n-1]
	h.safeGo("remove", func() { h.removeMember(owner, victim, g) })

	// About minute 40: two new people join.
	if !h.at(1.0 / 3) {
		return
	}
	for _, p := range h.people[n:] {
		p := p
		d := time.Duration(r.Intn(60)) * time.Second
		h.safeGo("life-"+p.Name, func() {
			h.life(p, time.Since(h.t0)+h.scaled(d), true, h.scaled(time.Duration(60+r.Intn(540))*time.Second))
		})
	}

	// About minute 60: a second group among six people.
	if !h.at(0.5) {
		return
	}
	ci := 7
	if n < 7 {
		ci = 2
	}
	creator := h.people[ci-1]
	var invited []*Person
	for _, i := range []int{2, 5, 9, 14, 15} {
		if i <= n-1 && i != ci {
			invited = append(invited, h.people[i-1])
		}
	}
	if len(invited) < 2 {
		invited = []*Person{h.people[0], h.people[2]}
	}
	g2 := h.secondGroup(creator, invited)

	// About minute 80: one of them leaves the second group.
	if !h.at(2.0/3) || g2 == nil {
		return
	}
	h.leave(invited[len(invited)-1], g2)
}

func (h *Harness) removeMember(owner, victim *Person, g *Group) {
	for !victim.isUp() || victim.peer() == "" {
		if !h.sleep(time.Second) {
			return
		}
	}
	victim.act.Lock()
	t := time.Now()
	a := Action{Actor: owner.Name, Kind: "group_remove", Result: "ok", Detail: victim.Name}
	out, err := owner.cli(30*time.Second, "", "group", "remove", victim.peer(), "--group", g.ID)
	if err != nil {
		a.Result, a.Detail = "error", clip(out, 200)
		h.logAction(a, t)
		h.fail("remove_failed", owner.Name, a.Detail, nil)
		victim.act.Unlock()
		return
	}
	g.end(victim.Name, time.Now())
	victim.mu.Lock()
	victim.removed = true
	victim.mu.Unlock()
	h.logAction(a, t)
	victim.act.Unlock()
	h.sleep(5 * time.Second)
	// The removed member asks a model at once: it must be refused.
	rr := h.rng(777)
	victim.act.Lock()
	victim.chatTurn(rr, "removed_check_chat", h.convN.Add(1), 1, []map[string]string{{"role": "user", "content": victim.prompt(rr, true)}}, false, "")
	victim.act.Unlock()
	victim.sendNote(rr, false)
	h.sleep(10 * time.Second)
	// Nobody lists it any more.
	t = time.Now()
	c := Action{Actor: owner.Name, Kind: "removed_check_rosters", Result: "ok"}
	var still []string
	for _, q := range h.people {
		if q == victim || !q.isUp() {
			continue
		}
		if m, _ := g.memberAt(q.Name, time.Now()); !m {
			continue
		}
		st, err := q.status()
		if err != nil {
			continue
		}
		for _, sg := range st.Groups {
			if sg.ID != g.ID {
				continue
			}
			for _, m := range sg.Members {
				if m.ID == victim.peer() {
					still = append(still, q.Name)
				}
			}
		}
	}
	if len(still) > 0 {
		c.Result, c.Detail = "error", "still listed at: "+strings.Join(still, ",")
		h.fail("removed_member_still_listed", victim.Name, c.Detail+" (15 s after the removal)", nil)
	}
	if st, err := victim.status(); err == nil {
		c.Detail += fmt.Sprintf(" removed_node_groups=%d ended_notices=%d", len(st.Groups), len(st.Ended))
	}
	h.logAction(c, t)
}

func (h *Harness) secondGroup(creator *Person, invited []*Person) *Group {
	for !creator.isUp() {
		if !h.sleep(time.Second) {
			return nil
		}
	}
	t := time.Now()
	a := Action{Actor: creator.Name, Kind: "group_create", Group: "side", Result: "ok"}
	creator.act.Lock()
	var gid string
	var out struct {
		GroupID string `json:"group_id"`
	}
	err := creator.admin(30*time.Second, "POST", "/admin/group/create", map[string]any{"name": "side", "share_all": true}, &out)
	if err == nil {
		gid = out.GroupID
		var o string
		// The relay's operator lists the new group's owner first.
		if err = h.relayAllow(creator.peerID); err != nil {
			// said below
		} else if o, err = creator.cli(30*time.Second, "", append(append([]string{"group", "relay", "add"}, h.relayAd...), "--group", gid)...); err != nil {
			err = errors.New(clip(o, 200))
		}
	}
	creator.act.Unlock()
	if err != nil {
		a.Result, a.Detail = "error", clip(err.Error(), 200)
		h.logAction(a, t)
		h.fail("second_group_failed", creator.Name, a.Detail, nil)
		return nil
	}
	g2 := &Group{Name: "side", ID: gid, Owner: creator, members: map[string][]span{}}
	g2.join(creator.Name, time.Now())
	h.mu.Lock()
	h.groups["side"] = g2
	h.mu.Unlock()
	h.logAction(a, t)
	for _, p := range invited {
		for !p.isUp() {
			if !h.sleep(2*time.Second) || h.phaseEnd.Load() {
				return g2
			}
		}
		p.act.Lock()
		if p.isUp() {
			h.join(p, g2)
		}
		p.act.Unlock()
		h.sleep(h.scaled(20 * time.Second))
	}
	return g2
}

func (h *Harness) leave(p *Person, g *Group) {
	for !p.isUp() {
		if !h.sleep(2*time.Second) || h.phaseEnd.Load() {
			return
		}
	}
	if m, _ := g.memberAt(p.Name, time.Now()); !m {
		return
	}
	p.act.Lock()
	defer p.act.Unlock()
	t := time.Now()
	a := Action{Actor: p.Name, Kind: "group_leave", Group: g.Name, Result: "ok"}
	out, err := p.cli(30*time.Second, "", "group", "leave", "--group", g.ID)
	if err != nil {
		a.Result, a.Detail = "error", clip(out, 200)
		h.logAction(a, t)
		h.fail("leave_failed", p.Name, a.Detail, nil)
		return
	}
	g.end(p.Name, time.Now())
	h.logAction(a, t)
	time.Sleep(2 * time.Second)
	t = time.Now()
	c := Action{Actor: p.Name, Kind: "leave_check", Group: g.Name, Result: "ok"}
	var problems []string
	if st, err := p.status(); err == nil {
		for _, sg := range st.Groups {
			if sg.ID == g.ID {
				problems = append(problems, "the group is still listed after leaving")
			}
		}
		if len(st.Groups) == 0 {
			problems = append(problems, "the other group is gone too")
		}
	}
	if err := p.admin(10*time.Second, "GET", "/admin/notes?group="+g.ID, nil, nil); err == nil {
		problems = append(problems, "the left group's messages can still be listed")
	}
	if miss, had, err := p.missingAfterRestart(); err == nil && miss > 0 {
		problems = append(problems, fmt.Sprintf("%d of %d messages of the other group are gone", miss, had))
	}
	if len(problems) > 0 {
		c.Result, c.Detail = "error", strings.Join(problems, "; ")
		h.fail("leave_check", p.Name, c.Detail, nil)
	}
	h.logAction(c, t)
}

// settle is the end of the run: everybody online, time for what is still
// on its way, then every conversation is read from its beginning.
func (h *Harness) settle() {
	for _, p := range h.people {
		p.mu.Lock()
		started, up := p.started, p.up
		p.mu.Unlock()
		if started && !up {
			h.bringBack(p)
		}
	}
	wait := h.scaled(4 * time.Minute)
	if wait < 75*time.Second {
		wait = 75 * time.Second
	}
	h.logf("all nodes online; waiting %s for what is on its way", wait.Round(time.Second))
	h.sleep(wait)
	for _, p := range h.people {
		if p.isUp() {
			if err := p.scan(map[string]convState{}, true); err != nil {
				h.logf("%s: last read of the messages failed: %v", p.Name, err)
			}
		}
	}
	h.sample(true)
}

// shutdown stops every process the harness started and checks that none
// is left.
func (h *Harness) shutdown() {
	h.phaseEnd.Store(true)
	end := time.Now()
	h.track.evaluate(end)
	h.cancel(errors.New("run over"))
	h.logf("stopping every process")
	done := make(chan struct{})
	go func() {
		defer close(done)
		sem := make(chan struct{}, 6)
		for _, p := range h.people {
			p := p
			sem <- struct{}{}
			go func() {
				defer func() { <-sem }()
				p.stop(false)
			}()
		}
		for i := 0; i < cap(sem); i++ {
			sem <- struct{}{}
		}
		if h.relay != nil {
			h.stopProc(h.relay, false)
		}
	}()
	<-done
	time.Sleep(2 * time.Second)
	left := 0
	h.allPIDs.Range(func(k, v any) bool {
		pid := k.(int)
		if pidAlive(pid) {
			c := procComm(pid)
			if strings.Contains(c, "piedpeer") || strings.Contains(c, "llama-server") {
				left++
				h.fail("process_left_running", fmt.Sprint(v), fmt.Sprintf("pid %d (%s) still ran after the shutdown; it was killed", pid, c), nil)
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		return true
	})
	h.logf("shutdown complete: %d process(es) had to be killed", left)
}

// finish writes what the analysis needs to know about the run.
func (h *Harness) finish() {
	type pinfo struct {
		Name      string       `json:"name"`
		Private   bool         `json:"private"`
		Server    bool         `json:"server"`
		LongLived bool         `json:"long_lived"`
		Late      bool         `json:"late"`
		Removed   bool         `json:"removed"`
		Starts    int          `json:"starts"`
		Pulls     int          `json:"pulls"`
		Ups       [][2]float64 `json:"ups_t_s"`
	}
	var ps []pinfo
	for _, p := range h.people {
		p.mu.Lock()
		pi := pinfo{Name: p.Name, Private: p.Private, Server: p.Server, LongLived: p.LongLived, Late: p.Late, Removed: p.removed, Starts: p.proc.seg, Pulls: p.pulls}
		for _, u := range p.ups {
			to := u.to
			if to.IsZero() {
				to = time.Now()
			}
			pi.Ups = append(pi.Ups, [2]float64{h.rel(u.from), h.rel(to)})
		}
		p.mu.Unlock()
		ps = append(ps, pi)
	}
	// The logs must hold no invite token and no prompt marker. Counted
	// here, where the tokens are known; only the counts are written.
	tokHits, markHits, msgHits, files := 0, 0, 0, 0
	logs, _ := filepath.Glob(filepath.Join(h.out, "logs", "*.log"))
	for _, lf := range logs {
		b, err := os.ReadFile(lf)
		if err != nil {
			continue
		}
		files++
		s := string(b)
		markHits += strings.Count(s, "SOAKMARK-")
		msgHits += strings.Count(s, "SOAKMSG-")
		for _, tok := range h.tokens {
			tokHits += strings.Count(s, tok)
			if len(tok) > 48 {
				tokHits += strings.Count(s, tok[len(tok)-40:]) - strings.Count(s, tok)
			}
		}
	}
	sum := map[string]any{
		"seed": h.seed, "people": h.nPeople, "duration_s": h.duration.Seconds(), "scale": h.scale,
		"t0": h.t0.Format(time.RFC3339Nano), "end": time.Now().Format(time.RFC3339Nano), "command": os.Args,
		"model_id": h.modelID, "persons": ps, "failures": h.nFail.Load(),
		"log_files": files, "invite_tokens_issued": len(h.tokens), "invite_token_hits_in_logs": tokHits,
		"soakmark_hits_in_logs": markHits, "soakmsg_hits_in_logs": msgHits,
		"free_disk_gb_end": freeGB(h.out), "stopped_early": fmt.Sprint(contextCause(h)),
	}
	b, _ := json.MarshalIndent(sum, "", "  ")
	_ = os.WriteFile(filepath.Join(h.out, "summary.json"), b, 0o600)
}
