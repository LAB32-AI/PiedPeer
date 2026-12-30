package node

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	"github.com/LAB32-AI/PiedPeer/internal/store"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

// A simulation of one group with many members, all in this process on
// loopback: every fifth node cannot be dialled and is reached through a
// relay server. Above 32 members a node is connected to its links only
// (group.Links), so the larger runs also check that rosters, room
// messages and what members offer get everywhere from link to link. It runs what members do (requests to models, messages,
// copying a model, a removal) from every node at once and reports what
// happened. It is a check of behaviour, not of speed: the numbers say how
// this machine did, not how a real network does.
//
//	go test ./internal/node/ -run TestSimulation -v                 10 nodes
//	PIEDPEER_SIM=10,50,100 go test ./internal/node/ -run TestSimulation -v -timeout 60m
func TestSimulation(t *testing.T) {
	if testing.Short() {
		t.Skip("simulation skipped with -short")
	}
	sizes := []int{10}
	if env := os.Getenv("PIEDPEER_SIM"); env != "" {
		sizes = nil
		for _, f := range strings.Split(env, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil || n < 4 || n > 2000 {
				t.Fatalf("PIEDPEER_SIM: %q is not a number of nodes from 4 to 2000", f)
			}
			sizes = append(sizes, n)
		}
	}
	for _, n := range sizes {
		t.Run(fmt.Sprintf("%d_nodes", n), func(t *testing.T) { simulate(t, n, false) })
	}
}

// The worst case: no node can be dialled, so everything between members
// goes through the relay: requests, messages and the model file.
//
//	PIEDPEER_SIM_RELAY=10,30 go test ./internal/node/ -run TestSimulationRelayOnly -v -timeout 60m
func TestSimulationRelayOnly(t *testing.T) {
	if testing.Short() {
		t.Skip("simulation skipped with -short")
	}
	sizes := []int{6}
	if env := os.Getenv("PIEDPEER_SIM_RELAY"); env != "" {
		sizes = nil
		for _, f := range strings.Split(env, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil || n < 4 || n > 2000 {
				t.Fatalf("PIEDPEER_SIM_RELAY: %q is not a number of nodes from 4 to 2000", f)
			}
			sizes = append(sizes, n)
		}
	}
	for _, n := range sizes {
		t.Run(fmt.Sprintf("%d_nodes", n), func(t *testing.T) { simulate(t, n, true) })
	}
}

// simConnectWait is how long the nodes get to connect to each other.
var simConnectWait = 3 * time.Minute

type simReport struct {
	t     *testing.T
	lines []string
}

func (r *simReport) add(what, result string) {
	r.t.Logf("%-34s %s", what, result)
	r.lines = append(r.lines, fmt.Sprintf("| %s | %s |", what, result))
}

func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	slices.Sort(d)
	return d[min(len(d)-1, int(float64(len(d))*p))].Round(time.Millisecond)
}

// each runs f for every node, at most limit at a time.
func each(nodes []*testNode, limit int, f func(i int, n *testNode)) {
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, n *testNode) {
			defer wg.Done()
			defer func() { <-sem }()
			f(i, n)
		}(i, n)
	}
	wg.Wait()
}

func simulate(t *testing.T, n int, relayOnly bool) {
	// All nodes share this machine's one disk; see there.
	store.ManyOnOneMachine = true
	t.Cleanup(func() { store.ManyOnOneMachine = false })
	rep := &simReport{t: t}
	prof := newSimProf(t) // PIEDPEER_SIM_PROF=<dir>: profiles of every step, see simprof_test.go
	prof.next("start")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Minute)
	defer cancel()
	began := time.Now()

	// ---- a relay server, as a group owner would name one ----
	dir := t.TempDir()
	rid, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Every node of a simulation runs on this computer, so all their
	// traffic passes through its loopback interface and the kernel's one
	// pool of network buffers. With the system's own buffer size per
	// connection, 1,000 nodes kept that pool full (10,900 of 10,923 large
	// buffers on macOS, a million refused requests a minute) and the
	// model copy did not end; with 32 KB, 500 nodes use a third of the
	// pool and nothing is refused (docs/PERF-REVIEW.md, 2026-12-27).
	// PIEDPEER_SIM_SOCKBUF=<bytes> sets another size, 0 the system's own.
	sockBuf := 32 << 10
	if v, err := strconv.Atoi(os.Getenv("PIEDPEER_SIM_SOCKBUF")); err == nil && v >= 0 {
		sockBuf = v
	}
	relay, err := p2p.NewRelay(rid, p2p.RelayOptions{
		SocketBuffer: sockBuf,
		Prefix:       config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		// It serves nobody until the owner's ID is put on its list (below).
		StatePath: filepath.Join(dir, "relay-groups.state"),
		// Every node here has the same IP address, so the per-address
		// limit has to hold them all.
		// The connections one node may hold through the relay is the
		// relay's default.
		MaxReservations: n + 64, MaxReservationsPerIP: n + 64, MaxCircuitsPerPeer: config.Default().Relay.MaxCircuitsPerPeer,
		ConnDuration: time.Hour, ConnData: 256 << 20,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { relay.Close() })
	_, relayAddrs := relay.Addrs()

	// ---- the nodes: every fifth cannot be dialled ----
	hidden := func(i int) bool { return relayOnly || i%5 == 4 }
	servers := max(2, n/10) // nodes 0..servers-1 run the model
	nodes := make([]*testNode, n)
	var mk sync.Mutex
	each(make([]*testNode, n), 16, func(i int, _ *testNode) {
		opts := []nodeOpt{func(c *config.Config, o *Options) {
			c.Engine.Parallel = 4
			// Loopback has no speed limit, so without a cap the first
			// holder of a model would serve everybody in a moment and
			// nothing about sharing the load would be seen.
			c.Weights.UploadKBps = 8000
			// Links are asked every few seconds what they have heard
			// (a minute outside tests), and a connection opened for one
			// exchange is closed after 20 unused seconds (two minutes).
			// From 400 nodes on the pace is nearer the real one: all nodes
			// share this machine's processors, and at the quick pace the
			// questions alone use them up (measured with 500 nodes).
			o.KnownEvery = 3 * time.Second
			if n >= 400 {
				o.KnownEvery = 10 * time.Second
			}
			// With 1,000 nodes the pace is the real one. At 10 seconds
			// the answers alone (about 2,000 a second, each naming up to
			// 128 members) kept the loopback interface at its limit of
			// some 150,000 packets a second; connections then failed
			// their keepalive, and each one that did threw away the piece
			// it carried (measured, docs/PERF-REVIEW.md, 2026-12-27).
			if n >= 1000 {
				o.KnownEvery = time.Minute
			}
			// PIEDPEER_SIM_KNOWN=<duration>: another pace, to measure what
			// these questions cost.
			if d, err := time.ParseDuration(os.Getenv("PIEDPEER_SIM_KNOWN")); err == nil && d > 0 {
				o.KnownEvery = d
			}
			o.IdleClose = 20 * time.Second
			o.SocketBuffer = sockBuf
			// PIEDPEER_SIM_NODELTA=1: whole rosters only, as before
			// ADR 0010, to measure what the deltas save.
			o.NoRosterDeltas = os.Getenv("PIEDPEER_SIM_NODELTA") == "1"
			if hidden(i) {
				natted(c, o)
			}
		}}
		nd := newNode(t, fmt.Sprintf("n%03d", i), time.Millisecond, opts...)
		refresh := 2 * time.Second
		if n >= 400 {
			refresh = 10 * time.Second // as outside tests
		}
		nd.pullOptions = weights.Options{Refresh: refresh, StallWait: 3 * time.Minute,
			Backoff: 300 * time.Millisecond, BusyWait: 500 * time.Millisecond, Rest: 5 * time.Second}
		mk.Lock()
		nodes[i] = nd
		mk.Unlock()
	})
	owner := nodes[0]
	nHidden := 0
	for i := range nodes {
		if hidden(i) {
			nHidden++
		}
	}
	rep.add("Nodes", fmt.Sprintf("%d (%d cannot be dialled and use the relay), started in %s", n, nHidden, time.Since(began).Round(100*time.Millisecond)))

	// ---- one group, everybody joins ----
	// The relay's operator lists the owner, as "relay allow" does on a
	// running relay: a relay serves only the groups it was told. From here
	// on a member has its slot once the relay has a member list that
	// names it, and somebody who joins is a source on no list until then.
	if err := relay.SetAllowed([]string{owner.ID.ID.String()}); err != nil {
		t.Fatal(err)
	}
	g, err := owner.Node.GroupCreate("sim", true)
	if err != nil {
		t.Fatal(err)
	}
	gid := g.ID()
	if err := owner.Node.GroupRelayAdd(gid, relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := owner.Node.GroupInvite(gid, time.Hour, n)
	if err != nil {
		t.Fatal(err)
	}
	prof.next("join")
	start := time.Now()
	var joinFail atomic.Int64
	var joinWhy tally
	joined := make(chan struct{})
	if out := os.Getenv("PIEDPEER_SIM_DUMP"); out != "" {
		// What every goroutine is doing, if joining takes long.
		go func() {
			select {
			case <-joined:
			case <-time.After(60 * time.Second):
				if f, err := os.Create(out); err == nil {
					pprof.Lookup("goroutine").WriteTo(f, 1)
					f.Close()
				}
			}
		}()
	}
	// PIEDPEER_SIM_PROFILE_JOIN=<file>: where the processor's time goes
	// while the nodes join.
	if out := os.Getenv("PIEDPEER_SIM_PROFILE_JOIN"); out != "" {
		if f, err := os.Create(out); err == nil && pprof.StartCPUProfile(f) == nil {
			go func() {
				<-joined
				pprof.StopCPUProfile()
				f.Close()
			}()
		}
	}
	var joinedN, joinRetry atomic.Int64
	var joinErr atomic.Value
	go func() {
		for {
			select {
			case <-joined:
				return
			case <-time.After(20 * time.Second):
				e, _ := joinErr.Load().(string)
				t.Logf("joining: %s: %d joined, %d attempts failed (last: %.150s), the owner holds %d connections to %d nodes",
					time.Since(start).Round(time.Second), joinedN.Load(), joinRetry.Load(), e,
					len(owner.Host.H.Network().Conns()), len(owner.Host.H.Network().Peers()))
			}
		}
	}()
	each(nodes[1:], 16, func(_ int, nd *testNode) {
		deadline := time.Now().Add(3 * time.Minute)
		if n >= 400 {
			// The first 600 or so join within seconds, the rest slowly;
			// see docs/SIMULATION.md.
			deadline = time.Now().Add(8 * time.Minute)
		}
		for {
			_, err := nd.Node.GroupJoin(ctx, tok, true)
			if err == nil {
				joinedN.Add(1)
				return
			}
			joinRetry.Add(1)
			joinErr.Store(err.Error())
			joinWhy.add(err.Error())
			if time.Now().After(deadline) {
				joinFail.Add(1)
				t.Errorf("%s could not join: %v", nd.Cfg.NodeName, err)
				return
			}
			time.Sleep(300 * time.Millisecond)
		}
	})
	close(joined)
	rep.add("Joining", fmt.Sprintf("%d of %d joined in %s", n-1-int(joinFail.Load()), n-1, time.Since(start).Round(100*time.Millisecond)))
	if joinRetry.Load() > 0 {
		rep.add("  tried again", fmt.Sprintf("%d attempts to join failed and were repeated: %s", joinRetry.Load(), joinWhy.String()))
	}
	if joinFail.Load() > 0 {
		t.FailNow()
	}
	prof.next("connect")

	// ---- everybody learns the whole member list and connects ----
	start = time.Now()
	rosterOK := func() int {
		ok := 0
		for _, nd := range nodes {
			if gg := nd.Groups.Get(gid); gg != nil && gg.Size() == n {
				ok++
			}
		}
		return ok
	}
	for rosterOK() < n && time.Since(start) < 5*time.Minute {
		time.Sleep(200 * time.Millisecond)
	}
	rep.add("Member list", fmt.Sprintf("%d of %d nodes know all %d members after %s", rosterOK(), n, n, time.Since(start).Round(100*time.Millisecond)))
	if rosterOK() < n {
		t.Errorf("not every node has the full member list")
	}
	// A node keeps a connection to its links: everybody in a group of up
	// to 32, about 2*log2(n) members in a larger one.
	links := func() (want, have, direct int) {
		for _, nd := range nodes {
			for _, p := range nd.Groups.Get(gid).Links(nd.ID.ID, 0) {
				want++
				if nd.Host.Connected(p) {
					have++
					if !nd.Host.IsRelayed(p) {
						direct++
					}
				}
			}
		}
		return
	}
	start = time.Now()
	// The reading that ended the wait is the one reported. Reading again
	// after the loop failed a run of 500 nodes in which every pair had
	// been connected: one connection of 9,576 was being replaced at that
	// moment (2026-12-28).
	var want, have, direct int
	for time.Since(start) < simConnectWait {
		each(nodes, 32, func(_ int, nd *testNode) { nd.Host.ConnectMembers() })
		if want, have, direct = links(); have == want {
			break
		}
		time.Sleep(time.Second)
	}
	rep.add("Connections", fmt.Sprintf("each node keeps %d of the %d other members connected; %d of %d such pairs connected (%d direct, %d through the relay) after %s",
		want/n, n-1, have/2, want/2, direct/2, (have-direct)/2, time.Since(start).Round(100*time.Millisecond)))
	if have < want {
		t.Errorf("%d of %d connections between members are missing", (want-have)/2, want/2)
		// Say why, for one pair.
	pair:
		for _, nd := range nodes {
			for _, p := range nd.Groups.Get(gid).Links(nd.ID.ID, 0) {
				if !nd.Host.Connected(p) {
					c, stop := context.WithTimeout(ctx, 20*time.Second)
					err := nd.Host.DialForTest(c, p)
					stop()
					msg := strings.Join(strings.Fields(fmt.Sprint(err)), " ")
					if len(msg) > 600 {
						msg = msg[:600]
					}
					rep.add("  one pair that is missing", msg)
					break pair
				}
			}
		}
	}

	// ---- requests to models: every node asks three times ----
	prof.next("requests")
	for i := 0; i < servers; i++ {
		importModel(t, nodes[i], "tiny", 64<<10, true)
	}
	// In a large group most nodes are not connected to a serving node:
	// they hear of them from their links.
	heardOf := func(model string, serving bool) int {
		c := 0
		f := &find{names: []string{model}, serving: serving}
		for _, nd := range nodes {
			gg := nd.Groups.Get(gid)
			if gg == nil {
				continue
			}
			if id, err := nd.Store.ResolveAlias(model); err == nil && id != "" {
				c++ // has it itself
				continue
			}
			found := false
			for _, h := range nd.Node.heard([]*group.Group{gg}) {
				found = found || f.in(h.models)
			}
			if !found {
				qctx, stop := context.WithTimeout(ctx, 3*time.Second)
				for _, pc := range nd.Node.queryPeers(qctx, 2*time.Second, gg, nil) {
					found = found || f.in(pc.caps.Models)
				}
				stop()
			}
			if found {
				c++
			}
		}
		return c
	}
	start = time.Now()
	for heardOf("tiny", true) < n && time.Since(start) < 3*time.Minute {
		time.Sleep(500 * time.Millisecond)
	}
	rep.add("Finding a model", fmt.Sprintf("%d of %d nodes know a member that serves the model %s after it was loaded", heardOf("tiny", true), n, time.Since(start).Round(100*time.Millisecond)))
	var okReq, busyReq, failReq, retried atomic.Int64
	isBusy := func(err error) bool {
		c := routeCode(err)
		return c == "busy" || c == "rate_limited" || c == "no_capacity" ||
			// "Nobody could take it": busy if that is every host's reason.
			c == "no_host_available" && strings.Count(err.Error(), "peer ") > 0 && strings.Count(err.Error(), "peer ") == strings.Count(err.Error(), ": busy:")
	}
	var latMu sync.Mutex
	var lat []time.Duration
	servedBy := map[string]int{}
	failures := map[string]int{}
	start = time.Now()
	each(nodes, n, func(_ int, nd *testNode) {
		for k := 0; k < 3; k++ {
			t0 := time.Now()
			var res *RouteResult
			var err error
			var out []byte
			// A program that is told "busy" tries again, as a person would.
			for try := 0; try < 8; try++ {
				res, err = nd.Route(ctx, RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions,
					Body: []byte(`{"model":"tiny","stream":true,"max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`)})
				if err == nil {
					out, err = io.ReadAll(res.Body)
					res.Body.Close()
				}
				if err == nil || !isBusy(err) {
					break
				}
				retried.Add(1)
				time.Sleep(time.Duration(50+20*try) * time.Millisecond)
			}
			latMu.Lock()
			switch {
			case err == nil && strings.Contains(string(out), "[DONE]"):
				okReq.Add(1)
				lat = append(lat, time.Since(t0))
				servedBy[res.ServedBy]++
			case err != nil && isBusy(err):
				busyReq.Add(1)
				failures[routeCode(err)]++
			default:
				failReq.Add(1)
				code := "cut answer"
				if err != nil {
					code = routeCode(err) + ": " + err.Error()
				}
				failures[code]++
			}
			latMu.Unlock()
		}
	})
	rep.add("Requests to models", fmt.Sprintf("%d from all nodes at once to %d serving nodes: %d answered (%d times a node was told \"busy\" and asked again), %d given up as busy, %d failed; took %s (median %s, slowest 5%% above %s)",
		3*n, servers, okReq.Load(), retried.Load(), busyReq.Load(), failReq.Load(), time.Since(start).Round(100*time.Millisecond), percentile(lat, 0.5), percentile(lat, 0.95)))
	if len(failures) > 0 {
		keys := make([]string, 0, len(failures))
		for k, v := range failures {
			keys = append(keys, fmt.Sprintf("%dx %s", v, k))
		}
		sort.Strings(keys)
		rep.add("  refusals and failures", strings.Join(keys, "; "))
	}
	rep.add("  spread over serving nodes", fmt.Sprintf("%d of %d serving nodes answered at least one request", min(len(servedBy), servers), servers))
	if failReq.Load() > 0 {
		t.Errorf("%d requests failed in a way that is not a limit", failReq.Load())
	}
	if okReq.Load() == 0 {
		t.Errorf("no request was answered")
	}

	// ---- messages: everybody writes to the room, and to one member ----
	prof.next("room")
	start = time.Now()
	var sendFail atomic.Int64
	var writeRoom, writeDirect []time.Duration
	each(nodes, 16, func(i int, nd *testNode) {
		t0 := time.Now()
		if _, err := nd.Node.SendNote(gid, "", fmt.Sprintf("hello from %d", i)); err != nil {
			sendFail.Add(1)
		}
		t1 := time.Now()
		to := nodes[(i+1)%n].ID.ID.String()
		if _, err := nd.Node.SendNote(gid, to, fmt.Sprintf("direct from %d", i)); err != nil {
			sendFail.Add(1)
		}
		latMu.Lock()
		writeRoom = append(writeRoom, t1.Sub(t0))
		writeDirect = append(writeDirect, time.Since(t1))
		latMu.Unlock()
	})
	t.Logf("room: writing one message took: room median %s, slowest %s; direct median %s, slowest %s", percentile(writeRoom, 0.5), percentile(writeRoom, 1), percentile(writeDirect, 0.5), percentile(writeDirect, 1))
	roomFull := func() (full, least int) {
		least = n
		for _, nd := range nodes {
			c := 0
			_ = nd.Store.RoomNotes(gid, 0, func(_, _ []byte, _ string) bool { c++; return true })
			if c >= n {
				full++
			}
			least = min(least, c)
		}
		return
	}
	t.Logf("room: all written after %s", time.Since(start).Round(100*time.Millisecond))
	roomWait := 6 * time.Minute
	if n >= 400 {
		roomWait = 10 * time.Minute // writing alone takes four on this machine
	}
	for time.Since(start) < roomWait {
		full, least := roomFull()
		if full == n {
			break
		}
		t.Logf("room: %s: %d of %d nodes hold all, the fewest %d", time.Since(start).Round(100*time.Millisecond), full, n, least)
		time.Sleep(300 * time.Millisecond)
	}
	full, least := roomFull()
	rep.add("Room messages", fmt.Sprintf("%d written; %d of %d nodes hold all of them after %s (the node with the fewest holds %d)",
		n, full, n, time.Since(start).Round(100*time.Millisecond), least))
	if full < n || sendFail.Load() > 0 {
		t.Errorf("room messages: %d nodes miss some, %d could not be written", n-full, sendFail.Load())
	}
	gotDirect := 0
	deadline := time.Now().Add(3 * time.Minute)
	if n >= 400 {
		// A thousand nodes on one machine: the last ones are slow.
		deadline = time.Now().Add(8 * time.Minute)
	}
	for {
		gotDirect = 0
		for i, nd := range nodes {
			from := nodes[(i+n-1)%n].ID.ID.String()
			if th, err := nd.Node.NoteThread(gid, from, 0, 50); err == nil {
				for _, v := range th {
					if v.Text == fmt.Sprintf("direct from %d", (i+n-1)%n) {
						gotDirect++
					}
				}
			}
		}
		if gotDirect == n || time.Now().After(deadline) {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	rep.add("Direct messages", fmt.Sprintf("%d of %d arrived", gotDirect, n))
	if gotDirect < n {
		t.Errorf("%d direct messages did not arrive", n-gotDirect)
	}

	// ---- a model that is new in the group: everybody copies it at once ----
	prof.next("copy")
	// PIEDPEER_SIM_WAIT_COPY=3m: wait that long before the copy, to tell
	// what the copy does from what the steps before it left behind.
	if d, err := time.ParseDuration(os.Getenv("PIEDPEER_SIM_WAIT_COPY")); err == nil && d > 0 {
		t.Logf("waiting %s before the copy", d)
		time.Sleep(d)
	}
	// PIEDPEER_SIM_SNAP=<dir>: four minutes into the copy, what the nodes
	// are doing is written there: where goroutines stand, and 30 seconds
	// of processor time, of waiting for locks and of waiting at all. For
	// a copy that does not end, which leaves no profile otherwise.
	if dir := os.Getenv("PIEDPEER_SIM_SNAP"); dir != "" && os.MkdirAll(dir, 0o755) == nil {
		go func() {
			time.Sleep(4 * time.Minute)
			write := func(name string) {
				if f, err := os.Create(filepath.Join(dir, name+".prof")); err == nil {
					_ = pprof.Lookup(name).WriteTo(f, 0)
					f.Close()
				}
			}
			write("goroutine")
			runtime.SetMutexProfileFraction(10)
			runtime.SetBlockProfileRate(100_000)
			if f, err := os.Create(filepath.Join(dir, "cpu.prof")); err == nil && pprof.StartCPUProfile(f) == nil {
				time.Sleep(30 * time.Second)
				pprof.StopCPUProfile()
				f.Close()
			}
			write("mutex")
			write("block")
			runtime.SetMutexProfileFraction(0)
			runtime.SetBlockProfileRate(0)
		}()
	}
	const size = 3*manifest.PieceSize + 777 // four pieces
	id := importModel(t, owner, "big", size, false)
	start = time.Now()
	for heardOf("big", false) < n && time.Since(start) < 3*time.Minute {
		time.Sleep(500 * time.Millisecond)
	}
	rep.add("  hearing of the new model", fmt.Sprintf("%d of %d nodes know a member that has it after %s", heardOf("big", false), n, time.Since(start).Round(100*time.Millisecond)))
	start = time.Now()
	// PIEDPEER_SIM_PROFILE=<file>: where the processor's time goes in the
	// first 40 seconds of the copy.
	if out := os.Getenv("PIEDPEER_SIM_PROFILE"); out != "" {
		if f, err := os.Create(out); err == nil && pprof.StartCPUProfile(f) == nil {
			go func() {
				time.Sleep(40 * time.Second)
				pprof.StopCPUProfile()
				f.Close()
			}()
		}
	}
	var pullFail, pullAgain atomic.Int64
	var pullWhy tally
	pullErrs := map[string]int{}
	var took []time.Duration
	each(nodes[1:], n, func(_ int, nd *testNode) {
		t0 := time.Now()
		var err error
		// At first one member has the model and everybody asks it. A
		// node that cannot get through starts again, as a person would.
		for try := 0; try < 40; try++ {
			if err = nd.Node.Pull(ctx, "big", "", nil); err == nil || ctx.Err() != nil {
				break
			}
			pullAgain.Add(1)
			pullWhy.add(err.Error())
			time.Sleep(3 * time.Second)
		}
		latMu.Lock()
		defer latMu.Unlock()
		if err != nil {
			pullFail.Add(1)
			msg := err.Error()
			if len(msg) > 90 {
				msg = msg[:90]
			}
			pullErrs[msg]++
			return
		}
		took = append(took, time.Since(t0))
	})
	done := 0
	var sentOwner, sentOthers int64
	givers := 0
	for i, nd := range nodes {
		if i > 0 && complete(nd, id) {
			done++
		}
		s := nd.Status().Totals[StatSentBytes]
		if i == 0 {
			sentOwner = s
		} else {
			sentOthers += s
			if s > 0 {
				givers++
			}
		}
	}
	rep.add("Copying a model", fmt.Sprintf("%d MB to %d nodes at once: %d complete and verified in %s (median %s, slowest %s)",
		size>>20, n-1, done, time.Since(start).Round(100*time.Millisecond), percentile(took, 0.5), percentile(took, 1)))
	rep.add("  who sent the data", fmt.Sprintf("the first holder sent %d MB, %d other nodes passed on %d MB (%.0f%% of all)",
		sentOwner>>20, givers, sentOthers>>20, 100*float64(sentOthers)/float64(max(1, sentOwner+sentOthers))))
	if pullAgain.Load() > 0 {
		rep.add("  started again", fmt.Sprintf("%d times a download stopped and was started again: %s", pullAgain.Load(), pullWhy.String()))
	}
	for msg, c := range pullErrs {
		rep.add("  failed downloads", fmt.Sprintf("%dx %s", c, msg))
	}
	if done < n-1 {
		t.Errorf("%d downloads did not finish", n-1-done)
	}

	// ---- the owner removes a member ----
	prof.next("remove")
	victim := nodes[n-2]
	start = time.Now()
	if err := owner.Node.GroupRemove(gid, victim.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	dropped := func() int {
		c := 0
		for i, nd := range nodes {
			if i == n-2 {
				continue
			}
			if gg := nd.Groups.Get(gid); gg != nil && !gg.IsMember(victim.ID.ID) {
				c++
			}
		}
		return c
	}
	for dropped() < n-1 && time.Since(start) < time.Minute {
		time.Sleep(100 * time.Millisecond)
	}
	rep.add("Removing a member", fmt.Sprintf("%d of %d remaining nodes dropped it after %s; the removed node knows: %v",
		dropped(), n-1, time.Since(start).Round(10*time.Millisecond), victim.Groups.Get(gid) == nil))
	if dropped() < n-1 {
		t.Errorf("%d nodes still accept the removed member", n-1-dropped())
	}
	if _, err := victim.Route(ctx, RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"tiny","max_tokens":2,"messages":[]}`)}); err == nil {
		t.Errorf("the removed member still got an answer from the group")
	}

	prof.next("")
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	used, _ := relay.UsedToday()
	rep.add("Relay", fmt.Sprintf("passed on %d MB", used>>20))
	var whole, deltas, wholeB, deltaB, deltaBad, resumed int64
	for _, nd := range nodes {
		w, d, wb, db, bad := nd.Host.RosterStats()
		whole, deltas, wholeB, deltaB, deltaBad = whole+w, deltas+d, wholeB+wb, deltaB+db, deltaBad+bad
		resumed += nd.Host.PiecesResumed()
	}
	rep.add("Member lists sent", fmt.Sprintf("%d whole (%d MB), %d as what changed (%d kB); %d of those gave no valid list and were sent whole",
		whole, wholeB>>20, deltas, deltaB>>10, deltaBad))
	rep.add("Pieces continued", fmt.Sprintf("%d times a member was asked for the rest of a piece after a connection broke", resumed))
	var answers, named, allHeard int64
	for _, nd := range nodes {
		answers += nd.Node.known.answers.Load()
		named += nd.Node.known.named.Load()
		allHeard += nd.Node.known.full.Load()
	}
	if answers > 0 {
		rep.add("What have you heard", fmt.Sprintf("%d answers to links named %d members, %.1f each; naming all that was heard every time would have been %d, %.1f each",
			answers, named, float64(named)/float64(answers), allHeard, float64(allHeard)/float64(answers)))
	}
	conns, most := 0, 0
	for _, nd := range nodes {
		c := len(nd.Host.H.Network().Conns())
		conns += c
		most = max(most, c)
	}
	rep.add("Connections at the end", fmt.Sprintf("%d per node on average, %d at the node with the most", conns/n, most))
	// What the nodes wrote to disk, by kind of file.
	var disk int64
	kinds := map[string]int64{}
	_ = filepath.Walk(filepath.Dir(dir), func(p string, fi os.FileInfo, err error) error {
		if err == nil && fi.Mode().IsRegular() {
			disk += fi.Size()
			k := filepath.Ext(p)
			if k == "" {
				k = "other"
			}
			kinds[k] += fi.Size()
		}
		return nil
	})
	var parts []string
	for k, v := range kinds {
		if v > disk/50 {
			parts = append(parts, fmt.Sprintf("%s %d MB", k, v>>20))
		}
	}
	slices.Sort(parts)
	rep.add("Disk", fmt.Sprintf("%d MB written by all nodes together (%s)", disk>>20, strings.Join(parts, ", ")))
	rep.add("This process", fmt.Sprintf("%d goroutines, %d MB of memory in use, whole run %s", runtime.NumGoroutine(), ms.HeapInuse>>20, time.Since(began).Round(time.Second)))

	if out := os.Getenv("PIEDPEER_SIM_REPORT"); out != "" {
		f, err := os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err == nil {
			result := "passed"
			if t.Failed() {
				result = "FAILED"
			}
			kind := "every fifth node behind the relay"
			if relayOnly {
				kind = "every node behind the relay"
			}
			fmt.Fprintf(f, "\n### %d nodes, %s: %s\n\n| What | Result |\n|---|---|\n%s\n", n, kind, result, strings.Join(rep.lines, "\n"))
			f.Close()
		}
	}
}
