package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Thresholds of the leak analysis. Growth is called a suspected leak only
// when it is steady (the medians of the four quarters of the segment rise
// each time) and faster than these.
const (
	leakRSSMBh     = 20.0
	leakFDh        = 20.0
	leakThreadsH   = 5.0
	leakWALMBh     = 20.0
	leakDBMBh      = 20.0
	warmupFullS    = 600.0  // the first 10 minutes of a segment are left out
	minSegFullS    = 1800.0 // a segment must be 30 minutes long
	latencyWindowS = 1800.0
)

type pt struct{ x, y float64 }

type series struct {
	name, kind string
	seg        int
	pts        map[string][]pt // metric -> points (x = seconds since the activity began)
}

func readCSV(path string) ([]map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	all, err := r.ReadAll()
	if err != nil || len(all) == 0 {
		return nil, err
	}
	var out []map[string]string
	for _, rec := range all[1:] {
		m := map[string]string{}
		for i, k := range all[0] {
			if i < len(rec) {
				m[k] = rec[i]
			}
		}
		out = append(out, m)
	}
	return out, nil
}

func num(s string) (float64, bool) {
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	return v, err == nil
}

// slope is the least-squares slope of y over x.
func slope(p []pt) float64 {
	n := float64(len(p))
	if n < 2 {
		return 0
	}
	var sx, sy, sxx, sxy float64
	for _, q := range p {
		sx += q.x
		sy += q.y
		sxx += q.x * q.x
		sxy += q.x * q.y
	}
	d := n*sxx - sx*sx
	if d == 0 {
		return 0
	}
	return (n*sxy - sx*sy) / d
}

func quantile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return math.NaN()
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	i := q * float64(len(s)-1)
	lo, hi := int(math.Floor(i)), int(math.Ceil(i))
	return s[lo] + (s[hi]-s[lo])*(i-float64(lo))
}

// steady says whether the medians of the four quarters rise each time.
func steady(p []pt) bool {
	if len(p) < 8 {
		return false
	}
	var med [4]float64
	for i := 0; i < 4; i++ {
		var ys []float64
		for _, q := range p[i*len(p)/4 : (i+1)*len(p)/4] {
			ys = append(ys, q.y)
		}
		med[i] = quantile(ys, 0.5)
	}
	return med[0] < med[1] && med[1] < med[2] && med[2] < med[3]
}

type trend struct {
	n                       int
	first, last, max, perHr float64
	steady                  bool
	hours                   float64
}

func trendOf(p []pt, from float64) (t trend, ok bool) {
	var q []pt
	for _, x := range p {
		if x.x >= from {
			q = append(q, x)
		}
	}
	if len(q) < 4 {
		return t, false
	}
	t.n, t.first, t.last = len(q), q[0].y, q[len(q)-1].y
	for _, x := range q {
		t.max = math.Max(t.max, x.y)
	}
	t.perHr = slope(q) * 3600
	t.steady = steady(q)
	t.hours = (q[len(q)-1].x - q[0].x) / 3600
	return t, true
}

type action struct {
	TS      float64 `json:"t_s"`
	Actor   string  `json:"actor"`
	Kind    string  `json:"kind"`
	Result  string  `json:"result"`
	Code    string  `json:"code"`
	Status  int     `json:"status"`
	DurMs   float64 `json:"dur_ms"`
	TTFBMs  float64 `json:"ttfb_ms"`
	Stream  bool    `json:"stream"`
	Served  string  `json:"served_by"`
	Conv    int64   `json:"conv"`
	Burst   bool    `json:"burst"`
	Detail  string  `json:"detail"`
	Servers int     `json:"servers_avail"`
}

var (
	reMsg   = regexp.MustCompile(`level=(WARN|ERROR) msg=("(?:[^"\\]|\\.)*"|\S+)`)
	reErr   = regexp.MustCompile(` err(?:or)?=("(?:[^"\\]|\\.)*"|\S+)`)
	rePeer  = regexp.MustCompile(`(12D3Koo|Qm)[A-Za-z0-9]{20,}`)
	reHex   = regexp.MustCompile(`\b[0-9a-f]{8,}\b`)
	reDigit = regexp.MustCompile(`\d+`)
)

func normalise(s string) string {
	s = rePeer.ReplaceAllString(s, "PEER")
	s = reHex.ReplaceAllString(s, "HEX")
	s = reDigit.ReplaceAllString(s, "N")
	if len(s) > 150 {
		s = s[:150] + "…"
	}
	return s
}

func f1(v float64) string {
	if math.IsNaN(v) {
		return "–"
	}
	return fmt.Sprintf("%.1f", v)
}

func f0(v float64) string {
	if math.IsNaN(v) {
		return "–"
	}
	return fmt.Sprintf("%.0f", v)
}

func analyze(dir string) error {
	var sum struct {
		Seed     int64    `json:"seed"`
		People   int      `json:"people"`
		Duration float64  `json:"duration_s"`
		T0       string   `json:"t0"`
		End      string   `json:"end"`
		Command  []string `json:"command"`
		Persons  []struct {
			Name      string       `json:"name"`
			Private   bool         `json:"private"`
			Server    bool         `json:"server"`
			LongLived bool         `json:"long_lived"`
			Late      bool         `json:"late"`
			Removed   bool         `json:"removed"`
			Starts    int          `json:"starts"`
			Pulls     int          `json:"pulls"`
			Ups       [][2]float64 `json:"ups_t_s"`
		} `json:"persons"`
		Failures int64   `json:"failures"`
		LogFiles int     `json:"log_files"`
		Tokens   int     `json:"invite_tokens_issued"`
		TokHits  int     `json:"invite_token_hits_in_logs"`
		MarkHits int     `json:"soakmark_hits_in_logs"`
		MsgHits  int     `json:"soakmsg_hits_in_logs"`
		FreeGB   float64 `json:"free_disk_gb_end"`
		Stopped  string  `json:"stopped_early"`
		Scale    float64 `json:"scale"`
	}
	if b, err := os.ReadFile(filepath.Join(dir, "summary.json")); err != nil {
		return fmt.Errorf("summary.json (written when the run ends): %w", err)
	} else if err := json.Unmarshal(b, &sum); err != nil {
		return err
	}
	D := sum.Duration
	sc := math.Min(1, D/7200)
	warm, minSeg, win := warmupFullS*sc, minSegFullS*sc, math.Min(latencyWindowS, D/4)
	var md strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&md, format+"\n", a...) }
	role := map[string]string{}
	for _, p := range sum.Persons {
		var r []string
		if p.Name == "p01" {
			r = append(r, "owner")
		}
		if p.Server {
			r = append(r, "serves")
		}
		if p.Private {
			r = append(r, "behind the relay")
		} else {
			r = append(r, "direct")
		}
		if p.LongLived {
			r = append(r, "never restarted")
		}
		if p.Late {
			r = append(r, "joined late")
		}
		if p.Removed {
			r = append(r, "removed by the owner")
		}
		role[p.Name] = strings.Join(r, ", ")
	}

	// ---- actions
	var acts []action
	if f, err := os.Open(filepath.Join(dir, "actions.jsonl")); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 8<<20)
		for sc.Scan() {
			var a action
			if json.Unmarshal(sc.Bytes(), &a) == nil {
				acts = append(acts, a)
			}
		}
		f.Close()
	}
	byKR := map[string]map[string]int{}
	convs := map[int64]bool{}
	for _, a := range acts {
		if byKR[a.Kind] == nil {
			byKR[a.Kind] = map[string]int{}
		}
		byKR[a.Kind][a.Result]++
		if a.Kind == "chat" {
			convs[a.Conv] = true
		}
	}
	w("# Soak test report")
	w("")
	w("Run folder: `%s`", dir)
	w("")
	w("- Seed: **%d**. Command: `%s`", sum.Seed, strings.Join(sum.Command, " "))
	w("- Activity: %s to %s, planned %.0f minutes, %d people at the start and 2 who joined later, one relay. Ended: %s.", sum.T0, sum.End, D/60, sum.People, sum.Stopped)
	w("- Correctness failures recorded by the harness: **%d** (`failures.jsonl`).", sum.Failures)
	w("- Free disk at the end of the run: %.1f GB.", sum.FreeGB)
	w("")
	// What a person wrote about this run (FINDINGS.md beside the data) comes first.
	if b, err := os.ReadFile(filepath.Join(dir, "FINDINGS.md")); err == nil {
		w("%s", strings.TrimSpace(string(b)))
		w("")
	}
	w("## The cast")
	w("")
	w("| Person | Role | Starts | Pulls done |")
	w("|---|---|---|---|")
	for _, p := range sum.Persons {
		w("| %s | %s | %d | %d |", p.Name, role[p.Name], p.Starts, p.Pulls)
	}
	w("")
	w("## Totals")
	w("")
	chat := byKR["chat"]
	turns := 0
	for _, n := range chat {
		turns += n
	}
	w("- Chat conversations started: %d; turns sent: %d (answered whole: %d, cancelled by the person midway: %d). Burst requests: %d.",
		len(convs), turns, chat["ok"], chat["cancelled"], total(byKR["chat_burst"]))
	w("- Room messages sent: %d; direct messages sent: %d; times the messages were read: %d.", byKR["msg_room"]["ok"], byKR["msg_direct"]["ok"], total(byKR["msg_read"]))
	w("- Model downloads finished: %d (failed or interrupted: %d); `model rm`: %d.", byKR["pull"]["ok"], total(byKR["pull"])-byKR["pull"]["ok"], total(byKR["model_rm"]))
	w("- Nodes closed with SIGTERM: %d; crashed with SIGKILL: %d; restarts: %d.", total(byKR["stop_sigterm"]), total(byKR["crash_sigkill"]), total(byKR["restart"]))
	w("")
	w("### Every kind of action and its results")
	w("")
	w("| Action | Count | Results |")
	w("|---|---|---|")
	var kinds []string
	for k := range byKR {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, k := range kinds {
		var rs []string
		for r, n := range byKR[k] {
			rs = append(rs, fmt.Sprintf("%s %d", r, n))
		}
		sort.Strings(rs)
		w("| %s | %d | %s |", k, total(byKR[k]), strings.Join(rs, ", "))
	}
	w("")
	w("What the results mean: `ok` the action did what it should; `cancelled` the person closed a streaming answer midway; `refused_ok` a request of the removed member was refused, as it must be; `busy` a request of a burst got 429 or 503; `error_no_server` no member served the model at that moment (all paused, stopped or offline); `error_server_change` a serving member stopped, paused or unloaded within 10 s before or during the request; `error_warmup` the asking node had been up for less than 30 s; `interrupted` the person's own node was stopped during the action; `error`, `bad_answer` are failures.")
	w("")
	// errors by status/code
	codes := map[string]int{}
	served := map[string]int{}
	for _, a := range acts {
		if !strings.HasPrefix(a.Kind, "chat") && a.Kind != "removed_check_chat" {
			continue
		}
		if a.Result == "ok" || a.Result == "cancelled" {
			served[a.Served]++
			continue
		}
		codes[fmt.Sprintf("%s | %d | %s", a.Result, a.Status, a.Code)]++
	}
	w("### Chat requests that were not answered, by result, HTTP status and error code")
	w("")
	if len(codes) == 0 {
		w("None.")
	} else {
		w("| Result | HTTP status | Code | Count |")
		w("|---|---|---|---|")
		for _, k := range sortedKeys(codes) {
			w("| %s | %d |", k, codes[k])
		}
	}
	w("")
	w("Answers by serving member: %s.", joinCounts(served))
	w("")

	// ---- latency
	lat := func(from, to float64, stream bool, field string) []float64 {
		var v []float64
		for _, a := range acts {
			if a.Kind != "chat" || a.Result != "ok" || a.Stream != stream || a.TS < from || a.TS >= to {
				continue
			}
			if field == "ttfb" {
				v = append(v, a.TTFBMs)
			} else {
				v = append(v, a.DurMs)
			}
		}
		return v
	}
	w("## Latency: the first %.0f minutes against the last %.0f minutes", win/60, win/60)
	w("")
	w("Chat turns that were answered whole. Milliseconds, measured by the harness at the node's local API.")
	w("")
	w("| Measure | First: n | median | p95 | Last: n | median | p95 | Median change |")
	w("|---|---|---|---|---|---|---|---|")
	for _, m := range []struct {
		label  string
		stream bool
		field  string
	}{{"Streaming: time to first text", true, "ttfb"}, {"Streaming: whole answer", true, "dur"}, {"Not streaming: whole answer", false, "dur"}} {
		a, b := lat(0, win, m.stream, m.field), lat(D-win, D+1, m.stream, m.field)
		ch := "–"
		if len(a) > 0 && len(b) > 0 {
			ch = fmt.Sprintf("%+.0f %%", 100*(quantile(b, 0.5)/quantile(a, 0.5)-1))
		}
		w("| %s | %d | %s | %s | %d | %s | %s | %s |", m.label, len(a), f0(quantile(a, 0.5)), f0(quantile(a, 0.95)), len(b), f0(quantile(b, 0.5)), f0(quantile(b, 0.95)), ch)
	}
	w("")
	var pullD []float64
	for _, a := range acts {
		if a.Kind == "pull" && a.Result == "ok" {
			pullD = append(pullD, a.DurMs/1000)
		}
	}
	if len(pullD) > 0 {
		w("Model downloads (about 100 MB): n=%d, median %.1f s, p95 %.1f s, longest %.1f s. Each line of `actions.jsonl` with `\"kind\":\"pull\"` says how many members it came from and how many of them through the relay.", len(pullD), quantile(pullD, 0.5), quantile(pullD, 0.95), quantile(pullD, 1))
		w("")
	}

	// ---- messages
	msgs, _ := readCSV(filepath.Join(dir, "csv", "messages.csv"))
	type mk struct{ kind, class string }
	delays := map[mk][]float64{}
	verd := map[string]int{}
	var allDelays []float64
	for _, m := range msgs {
		verd[m["kind"]+" "+m["verdict"]]++
		if m["verdict"] == "ok" || m["verdict"] == "late" {
			d, _ := num(m["delay_ms"])
			delays[mk{m["kind"], m["class"]}] = append(delays[mk{m["kind"], m["class"]}], d)
			allDelays = append(allDelays, d)
		}
	}
	w("## Messages between members")
	w("")
	w("One row of `csv/messages.csv` is one message and one member that had to get it. `online`: the member's node was up when the message was written (limit 30 s). `catchup`: it was offline, and the delay is counted from the moment its API answered again (for a direct message: from the moment both nodes were up; limit 60 s).")
	w("")
	w("| Kind | Class | Deliveries | Median ms | p95 ms | Longest ms |")
	w("|---|---|---|---|---|---|")
	var mks []mk
	for k := range delays {
		mks = append(mks, k)
	}
	sort.Slice(mks, func(i, j int) bool { return mks[i].kind+mks[i].class < mks[j].kind+mks[j].class })
	for _, k := range mks {
		v := delays[k]
		w("| %s | %s | %d | %s | %s | %s |", k.kind, k.class, len(v), f0(quantile(v, 0.5)), f0(quantile(v, 0.95)), f0(quantile(v, 1)))
	}
	w("")
	w("Verdicts: %s. (`skipped`: the member was never online long enough after the message; not judged.)", joinCounts(verd))
	w("")

	// ---- failures
	w("## Correctness failures")
	w("")
	type failure struct {
		Check, Actor, Detail string
		TS                   float64 `json:"t_s"`
	}
	fails := map[string][]failure{}
	if f, err := os.Open(filepath.Join(dir, "failures.jsonl")); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 8<<20)
		for sc.Scan() {
			var m map[string]any
			if json.Unmarshal(sc.Bytes(), &m) != nil {
				continue
			}
			fl := failure{Check: fmt.Sprint(m["check"]), Actor: fmt.Sprint(m["actor"]), Detail: fmt.Sprint(m["detail"])}
			fl.TS, _ = m["t_s"].(float64)
			fails[fl.Check] = append(fails[fl.Check], fl)
		}
		f.Close()
	}
	if len(fails) == 0 {
		w("None recorded.")
	} else {
		w("| Check | Count | First examples (minute, who, what) |")
		w("|---|---|---|")
		var cks []string
		for k := range fails {
			cks = append(cks, k)
		}
		sort.Strings(cks)
		for _, k := range cks {
			var ex []string
			for i, fl := range fails[k] {
				if i == 3 {
					break
				}
				ex = append(ex, fmt.Sprintf("min %.1f %s: %s", fl.TS/60, fl.Actor, strings.ReplaceAll(clip(fl.Detail, 220), "|", "/")))
			}
			w("| %s | %d | %s |", k, len(fails[k]), strings.Join(ex, "<br>"))
		}
		w("")
		w("Every failure with its details is a line of `failures.jsonl`.")
	}
	w("")

	// ---- processes
	rows, _ := readCSV(filepath.Join(dir, "csv", "proc.csv"))
	sers := map[string]*series{}
	var order []string
	for _, r := range rows {
		key := r["name"] + "#" + r["seg"]
		s := sers[key]
		if s == nil {
			seg, _ := strconv.Atoi(r["seg"])
			s = &series{name: r["name"], kind: r["kind"], seg: seg, pts: map[string][]pt{}}
			sers[key] = s
			order = append(order, key)
		}
		x, _ := num(r["t_s"])
		if v, ok := num(r["rss_kb"]); ok {
			s.pts["rss"] = append(s.pts["rss"], pt{x, v / 1024})
		}
		if v, ok := num(r["vsz_kb"]); ok {
			s.pts["vsz"] = append(s.pts["vsz"], pt{x, v / 1024})
		}
		if v, ok := num(r["threads"]); ok && v > 0 {
			s.pts["threads"] = append(s.pts["threads"], pt{x, v})
		}
		if v, ok := num(r["fds"]); ok {
			s.pts["fds"] = append(s.pts["fds"], pt{x, v})
		}
		if v, ok := num(r["cpu_pct"]); ok {
			s.pts["cpu"] = append(s.pts["cpu"], pt{x, v})
		}
	}
	sort.Strings(order)
	w("## Memory, file descriptors and threads")
	w("")
	w("One row is one continuous life of a process (a restart begins a new one). Only lives of at least %.0f minutes are listed; the first %.0f minutes of each are left out as warm-up. Slope: least squares over the samples (every 30 s; descriptors every 2 minutes). \"Suspected leak\" needs both: the medians of the four quarters of the life rise each time, and the slope is above %.0f MB/h (memory), %.0f/h (descriptors) or %.0f/h (threads). Goroutines: not measured (the node's API does not give the number).", minSeg/60, warm/60, leakRSSMBh, leakFDh, leakThreadsH)
	w("")
	w("| Process | Life (h, after warm-up) | RSS MB first / last / max | RSS MB/h | Descriptors first / last / max | per h | Threads first / last / max | per h | Verdict |")
	w("|---|---|---|---|---|---|---|---|---|")
	suspects := 0
	for _, key := range order {
		s := sers[key]
		p := s.pts["rss"]
		if len(p) < 2 || p[len(p)-1].x-p[0].x < minSeg {
			continue
		}
		from := p[0].x + warm
		tr, ok := trendOf(p, from)
		if !ok {
			continue
		}
		tf, okf := trendOf(s.pts["fds"], from)
		tt, okt := trendOf(s.pts["threads"], from)
		if !okf {
			tf = trend{first: math.NaN(), last: math.NaN(), max: math.NaN()}
		}
		if !okt {
			tt = trend{first: math.NaN(), last: math.NaN(), max: math.NaN()}
		}
		var why []string
		if tr.steady && tr.perHr > leakRSSMBh {
			why = append(why, fmt.Sprintf("memory +%.0f MB/h, steady", tr.perHr))
		}
		if tf.steady && tf.perHr > leakFDh {
			why = append(why, fmt.Sprintf("descriptors +%.0f/h, steady", tf.perHr))
		}
		if tt.steady && tt.perHr > leakThreadsH {
			why = append(why, fmt.Sprintf("threads +%.0f/h, steady", tt.perHr))
		}
		verdict := "no leak seen"
		if len(why) > 0 {
			verdict = "**suspected leak**: " + strings.Join(why, "; ")
			suspects++
		}
		name := s.name
		if s.seg > 1 || s.kind != "relay" {
			name = fmt.Sprintf("%s (start %d)", s.name, s.seg)
		}
		if r := role[s.name]; r != "" {
			name += " — " + r
		}
		w("| %s | %.2f | %s / %s / %s | %+.1f | %s / %s / %s | %+.1f | %s / %s / %s | %+.1f | %s |", name, tr.hours,
			f0(tr.first), f0(tr.last), f0(tr.max), tr.perHr, f0(tf.first), f0(tf.last), f0(tf.max), tf.perHr, f0(tt.first), f0(tt.last), f0(tt.max), tt.perHr, verdict)
	}
	w("")
	w("Suspected leaks: **%d**.", suspects)
	w("")

	// ---- disk
	drows, _ := readCSV(filepath.Join(dir, "csv", "disk.csv"))
	disk := map[string]map[string][]pt{}
	for _, r := range drows {
		n := r["name"]
		if disk[n] == nil {
			disk[n] = map[string][]pt{}
		}
		x, _ := num(r["t_s"])
		for _, k := range []string{"db_bytes", "wal_bytes", "total_bytes", "models_bytes"} {
			if v, ok := num(r[k]); ok {
				disk[n][k] = append(disk[n][k], pt{x, v / (1 << 20)})
			}
		}
	}
	w("## Database and write-ahead log")
	w("")
	w("Sizes of `node.db` and `node.db-wal` in each data directory, every 30 s, over the whole run (a restart does not split the row; the first %.0f minutes after the node's first start are left out). Flagged when the growth is steady and above %.0f MB/h.", warm/60, leakWALMBh)
	w("")
	w("| Node | Database MB first / last / max | MB/h | Log (WAL) MB first / last / max | MB/h | Verdict |")
	w("|---|---|---|---|---|---|")
	var dn []string
	for n := range disk {
		if n != "relay" {
			dn = append(dn, n)
		}
	}
	sort.Strings(dn)
	walFlag := 0
	for _, n := range dn {
		db, wal := disk[n]["db_bytes"], disk[n]["wal_bytes"]
		if len(db) < 4 {
			continue
		}
		from := db[0].x + warm
		td, ok1 := trendOf(db, from)
		tw, ok2 := trendOf(wal, from)
		if !ok1 || !ok2 {
			continue
		}
		v := "bounded"
		if (tw.steady && tw.perHr > leakWALMBh) || (td.steady && td.perHr > leakDBMBh) {
			v = "**grows without a bound seen**"
			walFlag++
		}
		w("| %s | %.2f / %.2f / %.2f | %+.2f | %.2f / %.2f / %.2f | %+.2f | %s |", n, td.first, td.last, td.max, td.perHr, tw.first, tw.last, tw.max, tw.perHr, v)
	}
	w("")

	// ---- node API
	nrows, _ := readCSV(filepath.Join(dir, "csv", "node.csv"))
	type nstat struct {
		ok, bad            int
		conn, members, lat []float64
		latFirst, latLast  []float64
	}
	ns := map[string]*nstat{}
	for _, r := range nrows {
		s := ns[r["name"]]
		if s == nil {
			s = &nstat{}
			ns[r["name"]] = s
		}
		if r["api_ok"] != "1" {
			s.bad++
			continue
		}
		s.ok++
		x, _ := num(r["t_s"])
		if v, ok := num(r["connected"]); ok {
			s.conn = append(s.conn, v)
		}
		if v, ok := num(r["members"]); ok {
			s.members = append(s.members, v)
		}
		if v, ok := num(r["status_ms"]); ok {
			s.lat = append(s.lat, v)
			if x < win {
				s.latFirst = append(s.latFirst, v)
			}
			if x >= D-win {
				s.latLast = append(s.latLast, v)
			}
		}
	}
	w("## What the nodes said about themselves")
	w("")
	w("From `GET /admin/status` every 30 s (`csv/node.csv`). \"Connected\" is the number of other members the node listed as connected. Queue length and goroutines: not measured (not in the API).")
	w("")
	w("| Node | Samples (failed) | Members median | Connected min / median / max | Status call ms: median first / last window | p95 whole run |")
	w("|---|---|---|---|---|---|")
	var nn []string
	for n := range ns {
		nn = append(nn, n)
	}
	sort.Strings(nn)
	for _, n := range nn {
		s := ns[n]
		w("| %s | %d (%d) | %s | %s / %s / %s | %s / %s | %s |", n, s.ok, s.bad, f0(quantile(s.members, 0.5)), f0(quantile(s.conn, 0)), f0(quantile(s.conn, 0.5)), f0(quantile(s.conn, 1)),
			f1(quantile(s.latFirst, 0.5)), f1(quantile(s.latLast, 0.5)), f1(quantile(s.lat, 0.95)))
	}
	w("")

	// ---- system
	srows, _ := readCSV(filepath.Join(dir, "csv", "system.csv"))
	var freeMB, load1, diskFree []float64
	var sysFree, sysLoad []pt
	for _, r := range srows {
		x, _ := num(r["t_s"])
		if v, ok := num(r["free_mb"]); ok {
			freeMB = append(freeMB, v)
			sysFree = append(sysFree, pt{x, v})
		}
		if v, ok := num(r["load1"]); ok {
			load1 = append(load1, v)
			sysLoad = append(sysLoad, pt{x, v})
		}
		if v, ok := num(r["disk_free_gb"]); ok {
			diskFree = append(diskFree, v)
		}
	}
	w("## The computer")
	w("")
	w("- Free memory (free + speculative pages): lowest %s MB, median %s MB. Other programs ran on the computer during the test.", f0(quantile(freeMB, 0)), f0(quantile(freeMB, 0.5)))
	w("- Load average (1 min): median %s, highest %s.", f1(quantile(load1, 0.5)), f1(quantile(load1, 1)))
	w("- Free disk: lowest %s GB, at the last sample %s GB.", f1(quantile(diskFree, 0)), f1(lastOf(diskFree)))
	w("")

	// ---- logs
	type logKey struct{ level, msg string }
	logN := map[logKey]int{}
	logNodes := map[logKey]map[string]bool{}
	panics, races, warnT, errT := 0, 0, 0, 0
	var panicFiles []string
	logs, _ := filepath.Glob(filepath.Join(dir, "logs", "*.log"))
	for _, lf := range logs {
		f, err := os.Open(lf)
		if err != nil {
			continue
		}
		node := strings.SplitN(filepath.Base(lf), ".", 2)[0]
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 16<<20)
		hit := false
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "panic:") || strings.HasPrefix(line, "fatal error:") || strings.Contains(line, "http: panic serving") {
				panics++
				hit = true
			}
			if strings.Contains(line, "DATA RACE") {
				races++
				hit = true
			}
			m := reMsg.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			if m[1] == "WARN" {
				warnT++
			} else {
				errT++
			}
			msg := strings.Trim(m[2], `"`)
			if e := reErr.FindStringSubmatch(line); e != nil {
				msg += " — err: " + strings.Trim(e[1], `"`)
			}
			k := logKey{m[1], normalise(msg)}
			logN[k]++
			if logNodes[k] == nil {
				logNodes[k] = map[string]bool{}
			}
			logNodes[k][node] = true
		}
		f.Close()
		if hit {
			panicFiles = append(panicFiles, filepath.Base(lf))
		}
	}
	w("## Logs")
	w("")
	w("- %d log files (one per start of a process). WARN lines: %d. ERROR lines: %d. Panics or fatal errors: %d. \"DATA RACE\" reports: %d (the binary of the main run is built without the race detector, so none can appear there).%s", len(logs), warnT, errT, panics, races,
		map[bool]string{true: " Files: " + strings.Join(panicFiles, ", ") + ".", false: ""}[len(panicFiles) > 0])
	w("- Invite tokens issued: %d. Times one of them appears in a log: **%d**. Prompt markers (`SOAKMARK-`) in logs: **%d**. Message markers (`SOAKMSG-`) in logs: **%d**.", sum.Tokens, sum.TokHits, sum.MarkHits, sum.MsgHits)
	w("")
	w("Most frequent distinct WARN and ERROR messages (numbers and IDs replaced):")
	w("")
	w("| Level | Count | Nodes | Message |")
	w("|---|---|---|---|")
	var lks []logKey
	for k := range logN {
		lks = append(lks, k)
	}
	sort.Slice(lks, func(i, j int) bool {
		if logN[lks[i]] != logN[lks[j]] {
			return logN[lks[i]] > logN[lks[j]]
		}
		return lks[i].msg < lks[j].msg
	})
	for i, k := range lks {
		if i == 20 {
			break
		}
		w("| %s | %d | %d | %s |", k.level, logN[k], len(logNodes[k]), strings.ReplaceAll(k.msg, "|", "/"))
	}
	w("")
	w("## Files")
	w("")
	w("- `charts.html`: the charts (open the file in a browser; it loads nothing from the network).")
	w("- `csv/proc.csv` (processes), `csv/node.csv` (node API), `csv/disk.csv` (data directories), `csv/system.csv` (the computer), `csv/logcounts.csv` (WARN/ERROR per 30 s), `csv/messages.csv` (deliveries).")
	w("- `actions.jsonl` (every action), `failures.jsonl` (every failed check), `harness.log`, `pids.txt` (every process started and its exit), `logs/` (node and relay output), `summary.json`.")
	if err := os.WriteFile(filepath.Join(dir, "REPORT.md"), []byte(md.String()), 0o644); err != nil {
		return err
	}

	// ---- charts
	var ch charts
	ch.title = fmt.Sprintf("Soak test: %d people, %.0f minutes, seed %d", sum.People, D/60, sum.Seed)
	long := map[string]bool{}
	for _, p := range sum.Persons {
		if p.LongLived {
			long[p.Name] = true
		}
	}
	group := func(kind, metric string, onlyLong bool) []line {
		var ls []line
		for _, key := range order {
			s := sers[key]
			if s.kind != kind || len(s.pts[metric]) == 0 {
				continue
			}
			base := strings.TrimSuffix(s.name, "/llama")
			ls = append(ls, line{name: s.name, key: s.name, pts: mins(s.pts[metric]), bg: !long[base] && kind != "relay"})
		}
		return ls
	}
	ch.add("Memory (RSS) of the nodes", "MB", "One line per node; a gap is the time a node was offline. The six nodes that were never restarted are coloured, the others grey.", group("node", "rss", false))
	ch.add("Memory (RSS) of the llama-server processes", "MB", "One line per engine process. Engines of the never-restarted serving nodes are coloured.", group("llama", "rss", false))
	ch.add("Memory (RSS) of the relay", "MB", "", group("relay", "rss", false))
	ch.add("Open file descriptors of the nodes", "descriptors", "Sampled every 2 minutes with lsof.", group("node", "fds", false))
	ch.add("Open file descriptors of the relay", "descriptors", "", group("relay", "fds", false))
	ch.add("Threads of the nodes", "threads", "", group("node", "threads", false))
	ch.add("Threads of the llama-server processes and the relay", "threads", "", append(group("llama", "threads", false), group("relay", "threads", false)...))
	diskLines := func(k string) []line {
		var ls []line
		for _, n := range dn {
			ls = append(ls, line{name: n, key: n, pts: mins(disk[n][k]), bg: !long[n]})
		}
		return ls
	}
	ch.add("Write-ahead log (node.db-wal) size", "MB", "One line per node.", diskLines("wal_bytes"))
	ch.add("Database (node.db) size", "MB", "One line per node.", diskLines("db_bytes"))
	// latency per 5 minutes
	bucket := 300.0 * math.Max(sc, 0.1)
	latLine := func(stream bool, field string, q float64, name string) line {
		b := map[int][]float64{}
		for _, a := range acts {
			if a.Kind == "chat" && a.Result == "ok" && a.Stream == stream && a.TS >= 0 {
				v := a.DurMs
				if field == "ttfb" {
					v = a.TTFBMs
				}
				b[int(a.TS/bucket)] = append(b[int(a.TS/bucket)], v)
			}
		}
		var ks []int
		for k := range b {
			ks = append(ks, k)
		}
		sort.Ints(ks)
		l := line{name: name, key: name}
		for _, k := range ks {
			l.pts = append(l.pts, pt{(float64(k) + 0.5) * bucket / 60, quantile(b[k], q)})
		}
		return l
	}
	ch.add(fmt.Sprintf("Streaming chat: time to first text, per %s minutes", fmtTick(bucket/60)), "ms", "", []line{latLine(true, "ttfb", 0.5, "median"), latLine(true, "ttfb", 0.95, "p95")})
	ch.add(fmt.Sprintf("Chat: time for the whole answer, per %s minutes", fmtTick(bucket/60)), "ms", "Streaming and not streaming answers.",
		[]line{latLine(true, "dur", 0.5, "streaming median"), latLine(true, "dur", 0.95, "streaming p95"), latLine(false, "dur", 0.5, "not streaming median"), latLine(false, "dur", 0.95, "not streaming p95")})
	// errors over time
	errB := map[string]map[int]int{}
	for _, a := range acts {
		if !strings.HasPrefix(a.Kind, "chat") || a.Result == "ok" || a.Result == "cancelled" || a.TS < 0 {
			continue
		}
		if errB[a.Result] == nil {
			errB[a.Result] = map[int]int{}
		}
		errB[a.Result][int(a.TS/bucket)]++
	}
	var el []line
	nb := int(D/bucket) + 1
	for _, k := range sortedKeysM(errB) {
		l := line{name: k, key: k}
		for i := 0; i < nb; i++ {
			l.pts = append(l.pts, pt{(float64(i) + 0.5) * bucket / 60, float64(errB[k][i])})
		}
		el = append(el, l)
	}
	ch.add(fmt.Sprintf("Chat requests not answered, per %s minutes, by result", fmtTick(bucket/60)), "requests", "See REPORT.md for what each result means.", el)
	// log warnings over time
	lrows, _ := readCSV(filepath.Join(dir, "csv", "logcounts.csv"))
	wb, eb := map[int]float64{}, map[int]float64{}
	for _, r := range lrows {
		x, _ := num(r["t_s"])
		if x < 0 {
			x = 0
		}
		a, _ := num(r["warn"])
		b, _ := num(r["error"])
		wb[int(x/bucket)] += a
		eb[int(x/bucket)] += b
	}
	lw, le := line{name: "WARN", key: "WARN"}, line{name: "ERROR", key: "ERROR"}
	for i := 0; i < nb+1; i++ {
		lw.pts = append(lw.pts, pt{(float64(i) + 0.5) * bucket / 60, wb[i]})
		le.pts = append(le.pts, pt{(float64(i) + 0.5) * bucket / 60, eb[i]})
	}
	ch.add(fmt.Sprintf("WARN and ERROR log lines of all processes, per %s minutes", fmtTick(bucket/60)), "lines", "", []line{lw, le})
	ch.add("The computer: free memory", "MB", "Free and speculative pages (vm_stat).", []line{{name: "free", key: "free", pts: mins(sysFree)}})
	ch.add("The computer: load average (1 minute)", "load", "", []line{{name: "load", key: "load", pts: mins(sysLoad)}})
	// delivery histogram
	edges := []float64{0, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000, 60000, math.Inf(1)}
	labels := []string{"<50 ms", "50–100", "100–250", "250–500", "0.5–1 s", "1–2 s", "2–5 s", "5–10 s", "10–30 s", "30–60 s", ">60 s"}
	hist := func(class string) []float64 {
		c := make([]float64, len(labels))
		for _, m := range msgs {
			if m["class"] != class || (m["verdict"] != "ok" && m["verdict"] != "late") {
				continue
			}
			d, _ := num(m["delay_ms"])
			for i := range labels {
				if d >= edges[i] && d < edges[i+1] {
					c[i]++
				}
			}
		}
		return c
	}
	ch.addBars("Message delivery delay: member online when the message was written", "deliveries", labels, hist("online"))
	ch.addBars("Message delivery delay: member was offline (counted from its return)", "deliveries", labels, hist("catchup"))
	return os.WriteFile(filepath.Join(dir, "charts.html"), []byte(ch.html()), 0o644)
}

func mins(p []pt) []pt {
	out := make([]pt, len(p))
	for i, q := range p {
		out[i] = pt{q.x / 60, q.y}
	}
	return out
}

func lastOf(v []float64) float64 {
	if len(v) == 0 {
		return math.NaN()
	}
	return v[len(v)-1]
}

func total(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

func sortedKeys(m map[string]int) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool {
		if m[ks[i]] != m[ks[j]] {
			return m[ks[i]] > m[ks[j]]
		}
		return ks[i] < ks[j]
	})
	return ks
}

func sortedKeysM(m map[string]map[int]int) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func joinCounts(m map[string]int) string {
	var s []string
	for _, k := range sortedKeys(m) {
		name := k
		if name == "" {
			name = "(none named)"
		}
		s = append(s, fmt.Sprintf("%s %d", name, m[k]))
	}
	if len(s) == 0 {
		return "none"
	}
	return strings.Join(s, ", ")
}
