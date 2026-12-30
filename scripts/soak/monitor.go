package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type monState struct {
	mu       sync.Mutex
	files    map[string]*csv.Writer
	raw      []*os.File
	n        int
	llamaT   map[int]time.Time // first time an engine process was seen
	llamaSeg map[string]int    // engine processes seen for one node
	llamaOf  map[int]int       // pid -> its number for its node
	logOff   map[string]int64
	noSlot   map[string]int // samples in a row in which a private node showed no slot on a relay it is connected to
}

var mon = &monState{files: map[string]*csv.Writer{}, llamaT: map[int]time.Time{}, llamaSeg: map[string]int{}, llamaOf: map[int]int{}, logOff: map[string]int64{}, noSlot: map[string]int{}}

func (h *Harness) csvw(name string, header ...string) *csv.Writer {
	if w := mon.files[name]; w != nil {
		return w
	}
	f, err := os.OpenFile(filepath.Join(h.out, "csv", name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		panic(err)
	}
	w := csv.NewWriter(f)
	_ = w.Write(header)
	mon.files[name], mon.raw = w, append(mon.raw, f)
	return w
}

// monitor samples every 30 s until the run is cancelled.
func (h *Harness) monitor(minFree float64) {
	h.sample(true)
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-tick.C:
			mon.mu.Lock()
			n := mon.n
			mon.mu.Unlock()
			h.sample(n%4 == 0)
			if g := freeGB(h.out); g >= 0 && g < minFree {
				h.fail("disk_low", "harness", fmt.Sprintf("%.1f GB free, below %.0f GB: the run is stopped", g, minFree), nil)
				h.cancel(fmt.Errorf("disk below %.0f GB free", minFree))
				return
			}
		}
	}
}

func run(timeout time.Duration, name string, args ...string) string {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, _ := exec.CommandContext(ctx, name, args...).Output()
	return string(out)
}

type procRow struct {
	name, kind string
	pid, seg   int
	started    time.Time
}

var lineRe = regexp.MustCompile(`level=(WARN|ERROR)`)

// sample writes one row per process and node into the CSV files.
func (h *Harness) sample(withFDs bool) {
	mon.mu.Lock()
	defer mon.mu.Unlock()
	mon.n++
	now := time.Now()
	ts, rel := strconv.FormatInt(now.Unix(), 10), fmt.Sprintf("%.0f", h.rel(now))

	// Processes.
	type psInfo struct {
		ppid, rss, vsz int
		cpu            string
		comm           string
	}
	ps := map[int]psInfo{}
	for _, line := range strings.Split(run(10*time.Second, "ps", "-axo", "pid=,ppid=,rss=,vsz=,%cpu=,comm="), "\n") {
		f := strings.Fields(line)
		if len(f) < 6 {
			continue
		}
		pid, _ := strconv.Atoi(f[0])
		pp, _ := strconv.Atoi(f[1])
		rss, _ := strconv.Atoi(f[2])
		vsz, _ := strconv.Atoi(f[3])
		ps[pid] = psInfo{pp, rss, vsz, f[4], strings.Join(f[5:], " ")}
	}
	var rows []procRow
	if h.relay != nil {
		if pid, seg, t, alive := h.relay.snapshot(); alive {
			rows = append(rows, procRow{"relay", "relay", pid, seg, t})
		}
	}
	nodePID := map[int]*Person{}
	for _, p := range h.people {
		if pid, seg, t, alive := p.proc.snapshot(); alive {
			rows = append(rows, procRow{p.Name, "node", pid, seg, t})
			nodePID[pid] = p
		}
	}
	for pid, in := range ps {
		p := nodePID[in.ppid]
		if p == nil || !strings.Contains(in.comm, "llama-server") {
			continue
		}
		if _, ok := mon.llamaT[pid]; !ok {
			mon.llamaT[pid] = now
			mon.llamaSeg[p.Name]++
			mon.llamaOf[pid] = mon.llamaSeg[p.Name]
			h.allPIDs.Store(pid, p.Name+"/llama-server")
			fmt.Fprintf(h.pidF, "%s seen  %s/llama-server pid=%d\n", now.Format(time.RFC3339), p.Name, pid)
		}
		rows = append(rows, procRow{p.Name + "/llama", "llama", pid, mon.llamaOf[pid], mon.llamaT[pid]})
	}
	fds := map[int]int{}
	if withFDs && len(rows) > 0 {
		var pids []string
		for _, r := range rows {
			pids = append(pids, strconv.Itoa(r.pid))
		}
		for _, line := range strings.Split(run(60*time.Second, "lsof", "-n", "-P", "-p", strings.Join(pids, ",")), "\n") {
			f := strings.Fields(line)
			if len(f) < 4 || len(f[3]) == 0 || f[3][0] < '0' || f[3][0] > '9' {
				continue // not an open descriptor (cwd, program text, the header)
			}
			pid, _ := strconv.Atoi(f[1])
			fds[pid]++
		}
	}
	w := h.csvw("proc.csv", "ts", "t_s", "name", "kind", "pid", "seg", "uptime_s", "rss_kb", "vsz_kb", "cpu_pct", "threads", "fds")
	for _, r := range rows {
		in, ok := ps[r.pid]
		if !ok {
			continue
		}
		threads := strings.Count(strings.TrimSpace(run(5*time.Second, "ps", "-M", "-p", strconv.Itoa(r.pid))), "\n")
		fd := ""
		if withFDs {
			fd = strconv.Itoa(fds[r.pid])
		}
		_ = w.Write([]string{ts, rel, r.name, r.kind, strconv.Itoa(r.pid), strconv.Itoa(r.seg), fmt.Sprintf("%.0f", now.Sub(r.started).Seconds()),
			strconv.Itoa(in.rss), strconv.Itoa(in.vsz), in.cpu, strconv.Itoa(threads), fd})
	}

	// Nodes, from their own API.
	nw := h.csvw("node.csv", "ts", "t_s", "name", "seg", "api_ok", "status_ms", "groups", "members", "connected", "relayed", "online", "active", "unread",
		"relays_reserved", "local_model", "serving", "free_slots", "paused")
	res := make([][]string, len(h.people))
	noSlot := make([]bool, len(h.people))
	var wg sync.WaitGroup
	for i, p := range h.people {
		if !p.isUp() {
			continue
		}
		wg.Add(1)
		go func(i int, p *Person) {
			defer wg.Done()
			_, seg, _, _ := p.proc.snapshot()
			t := time.Now()
			st, err := p.status()
			d := time.Since(t)
			if err != nil {
				res[i] = []string{ts, rel, p.Name, strconv.Itoa(seg), "0", fmt.Sprintf("%.1f", ms(d)), "", "", "", "", "", "", "", "", "", "", "", ""}
				return
			}
			members, conn, relayed, online, active := 0, 0, 0, 0, 0
			seen := map[string]bool{}
			for _, g := range st.Groups {
				online += g.Online
				active += g.Active
				for _, m := range g.Members {
					if m.Self || seen[m.ID] {
						continue
					}
					seen[m.ID] = true
					members++
					if m.Connected {
						conn++
						if m.Relayed {
							relayed++
						}
					}
				}
			}
			reserved := 0
			for _, r := range st.Relays {
				if r.Reserved {
					reserved++
				}
			}
			// A node behind the relay asks for a slot every few seconds
			// until it has one; its status must say so.
			relayUp := false
			for _, r := range st.Relays {
				relayUp = relayUp || r.Connected
			}
			noSlot[i] = p.Private && relayUp && reserved == 0 && len(st.Groups) > 0 && p.sinceStart() > 90
			local, serving, free := 0, 0, ""
			if lm, err := p.localModel(); err == nil && lm != nil {
				local = 1
				if lm.Serving {
					serving = 1
					free = strconv.Itoa(lm.FreeSlots)
				}
			}
			paused := 0
			if st.Paused {
				paused = 1
			}
			res[i] = []string{ts, rel, p.Name, strconv.Itoa(seg), "1", fmt.Sprintf("%.1f", ms(d)), strconv.Itoa(len(st.Groups)), strconv.Itoa(members),
				strconv.Itoa(conn), strconv.Itoa(relayed), strconv.Itoa(online), strconv.Itoa(active), strconv.Itoa(st.Unread), strconv.Itoa(reserved),
				strconv.Itoa(local), strconv.Itoa(serving), free, strconv.Itoa(paused)}
		}(i, p)
	}
	wg.Wait()
	for i, r := range res {
		if r != nil {
			_ = nw.Write(r)
		}
		name := h.people[i].Name
		if !noSlot[i] {
			mon.noSlot[name] = 0
		} else if mon.noSlot[name]++; mon.noSlot[name] == 2 {
			h.fail("relay_slot_not_shown", name, "a node behind the relay, up for more than 90 s and connected to the relay, says in two samples in a row that it holds no slot there (status: Reserved false)", nil)
		}
	}

	// Data directories.
	dw := h.csvw("disk.csv", "ts", "t_s", "name", "total_bytes", "db_bytes", "wal_bytes", "models_bytes")
	dirs := []string{"relay"}
	for _, p := range h.people {
		p.mu.Lock()
		if p.started {
			dirs = append(dirs, p.Name)
		}
		p.mu.Unlock()
	}
	for _, name := range dirs {
		root := filepath.Join(h.out, "nodes", name)
		var total, db, wal, models int64
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			total += fi.Size()
			rel, _ := filepath.Rel(root, path)
			switch {
			case rel == "node.db":
				db = fi.Size()
			case rel == "node.db-wal":
				wal = fi.Size()
			case strings.HasPrefix(rel, "models"+string(filepath.Separator)):
				models += fi.Size()
			}
			return nil
		})
		_ = dw.Write([]string{ts, rel, name, strconv.FormatInt(total, 10), strconv.FormatInt(db, 10), strconv.FormatInt(wal, 10), strconv.FormatInt(models, 10)})
	}

	// The computer.
	sw := h.csvw("system.csv", "ts", "t_s", "free_mb", "inactive_mb", "active_mb", "wired_mb", "compressed_mb", "load1", "load5", "load15", "disk_free_gb", "nodes_up")
	page := 16384.0
	vm := map[string]float64{}
	for _, line := range strings.Split(run(5*time.Second, "vm_stat"), "\n") {
		if i := strings.Index(line, "page size of "); i >= 0 {
			if v, err := strconv.ParseFloat(strings.Fields(line[i+13:])[0], 64); err == nil {
				page = v
			}
		}
		if k, v, ok := strings.Cut(line, ":"); ok {
			if f, err := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(v), "."), 64); err == nil {
				vm[k] = f
			}
		}
	}
	mb := func(k string) string { return fmt.Sprintf("%.0f", vm[k]*page/(1<<20)) }
	load := strings.Fields(strings.Trim(strings.TrimSpace(run(5*time.Second, "sysctl", "-n", "vm.loadavg")), "{} "))
	for len(load) < 3 {
		load = append(load, "")
	}
	up := 0
	for _, p := range h.people {
		if p.isUp() {
			up++
		}
	}
	_ = sw.Write([]string{ts, rel, fmt.Sprintf("%.0f", (vm["Pages free"]+vm["Pages speculative"])*page/(1<<20)), mb("Pages inactive"), mb("Pages active"),
		mb("Pages wired down"), mb("Pages occupied by compressor"), load[0], load[1], load[2], fmt.Sprintf("%.2f", freeGB(h.out)), strconv.Itoa(up)})

	// New WARN and ERROR lines of every log since the last sample.
	lw := h.csvw("logcounts.csv", "ts", "t_s", "name", "warn", "error", "panic", "race")
	logs, _ := filepath.Glob(filepath.Join(h.out, "logs", "*.log"))
	agg := map[string][4]int{}
	for _, lf := range logs {
		f, err := os.Open(lf)
		if err != nil {
			continue
		}
		off := mon.logOff[lf]
		st, _ := f.Stat()
		if st == nil || st.Size() <= off {
			f.Close()
			continue
		}
		buf := make([]byte, st.Size()-off)
		n, _ := f.ReadAt(buf, off)
		f.Close()
		buf = buf[:n]
		if i := bytes.LastIndexByte(buf, '\n'); i >= 0 {
			buf = buf[:i+1]
		} else {
			continue
		}
		mon.logOff[lf] = off + int64(len(buf))
		name := strings.SplitN(filepath.Base(lf), ".", 2)[0]
		c := agg[name]
		for _, m := range lineRe.FindAllSubmatch(buf, -1) {
			if string(m[1]) == "WARN" {
				c[0]++
			} else {
				c[1]++
			}
		}
		c[2] += bytes.Count(buf, []byte("panic:")) + bytes.Count(buf, []byte("fatal error:")) + bytes.Count(buf, []byte("http: panic serving"))
		c[3] += bytes.Count(buf, []byte("DATA RACE"))
		agg[name] = c
	}
	for name, c := range agg {
		if c[0]+c[1]+c[2]+c[3] > 0 {
			_ = lw.Write([]string{ts, rel, name, strconv.Itoa(c[0]), strconv.Itoa(c[1]), strconv.Itoa(c[2]), strconv.Itoa(c[3])})
		}
	}
	for _, w := range mon.files {
		w.Flush()
	}
}
