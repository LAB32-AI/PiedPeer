package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// An engine process must not outlive the node that started it: it holds
// the model in memory and a port. A node that ends in the ordinary way
// stops its engines (Stop). For a node that is killed there are two
// things, on macOS and Linux:
//
//  1. Beside every engine process runs a small one (startGuard) that
//     waits on a pipe from the node. The pipe ends when the node is gone,
//     however it went, and then the engine is killed.
//  2. Every engine process is written down in the node's data directory
//     (RunDir). A node that starts looks there (StopLeftEngines) and stops
//     what an earlier node of the same directory left: after a crash of
//     the whole session, or when the small process was killed too.
//
// The engine stays the node's own child: its PID, its output, the
// measuring of its memory and Stop are what they were.
//
// Not chosen: Pdeathsig on Linux. It is for Linux only, and it is tied
// to the thread that started the process, not to the node: Go ends
// threads while the node lives, so the start would need a thread of its
// own kept for the engine's whole life.

// engineRecord is what is written down about one engine process.
type engineRecord struct {
	PID    int    `json:"pid"`
	Start  string `json:"start"` // when the process began, as procIdent gives it
	Binary string `json:"binary"`
	Port   int    `json:"port"`
	// The node that started it: an engine is "left" only when this
	// process is gone.
	NodePID   int    `json:"node_pid"`
	NodeStart string `json:"node_start"`
}

const (
	recordMaxBytes = 4 << 10
	recordsMax     = 256 // files looked at in one RunDir
)

func recordPath(dir string, pid int) string {
	return filepath.Join(dir, strconv.Itoa(pid)+".json")
}

// record writes the engine process down, if the engine has a RunDir.
func (l *Llama) record(pid int, bin string, port int) {
	if l.RunDir == "" {
		return
	}
	start, _, err := procIdent(pid)
	nodeStart, _, err2 := procIdent(os.Getpid())
	if err = errors.Join(err, err2); err == nil {
		err = os.MkdirAll(l.RunDir, 0o700)
	}
	if err == nil {
		b, _ := json.Marshal(engineRecord{PID: pid, Start: start, Binary: bin, Port: port, NodePID: os.Getpid(), NodeStart: nodeStart})
		err = os.WriteFile(recordPath(l.RunDir, pid), b, 0o600)
	}
	if err != nil {
		l.log().Warn("engine process not written down; if this node is killed and its engine stays, the next start does not find it", "pid", pid, "err", err)
	}
}

func (l *Llama) unrecord(pid int) {
	if l.RunDir != "" {
		_ = os.Remove(recordPath(l.RunDir, pid))
	}
}

// leftEngine says whether the process a record names is to be killed: it
// is still the engine that was written down, and the node that started
// it is gone. keep: the record stays (its node runs). ident is procIdent.
//
// Nothing else is ever killed: a PID that another program got since has
// another start time or another command line.
func leftEngine(r engineRecord, ident func(pid int) (start, command string, err error)) (kill, keep bool, why string) {
	if r.PID <= 1 || r.Start == "" || r.Binary == "" || r.Port <= 0 || r.NodePID <= 1 || r.NodeStart == "" {
		return false, false, "the record is not understood"
	}
	if s, _, err := ident(r.NodePID); err == nil && s == r.NodeStart {
		return false, true, "the node that started it is running"
	}
	start, command, err := ident(r.PID)
	switch {
	case err != nil:
		return false, false, "the process is gone"
	case start != r.Start:
		return false, false, "the process with this number began at another time: it is another program"
	case !strings.Contains(command, r.Binary):
		return false, false, "the process is not the engine binary that was written down"
	}
	f := strings.Fields(command)
	for i := 0; i+1 < len(f); i++ {
		if f[i] == "--port" && f[i+1] == strconv.Itoa(r.Port) {
			return true, false, ""
		}
	}
	return false, false, "the process does not have the port that was written down"
}

// StopLeftEngines kills the engine processes that an earlier node of this
// data directory wrote down in dir and left running, and returns how
// many. A node calls it when it starts.
func StopLeftEngines(dir string, log *slog.Logger) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0 // no engine was ever started here
	}
	killed := 0
	for i, e := range entries {
		if i >= recordsMax {
			break
		}
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		var r engineRecord
		if b, err := readSmall(path, recordMaxBytes); err == nil {
			_ = json.Unmarshal(b, &r)
		}
		kill, keep, why := leftEngine(r, procIdent)
		if keep {
			continue
		}
		if kill {
			if err := killProcess(r.PID); err != nil {
				log.Warn("an engine process left by an earlier run could not be stopped", "pid", r.PID, "err", err)
			} else {
				killed++
				log.Warn("stopped an engine process left by an earlier run of this node", "pid", r.PID, "port", r.Port)
				for range 20 { // its port and memory are free when it is gone
					if _, _, err := procIdent(r.PID); err != nil {
						break
					}
					time.Sleep(100 * time.Millisecond)
				}
			}
		} else {
			log.Debug("engine record removed", "pid", r.PID, "why", why)
		}
		_ = os.Remove(path)
	}
	return killed
}

func readSmall(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err == nil && int64(len(b)) > limit {
		err = fmt.Errorf("%s: larger than %d bytes", path, limit)
	}
	return b, err
}

// statStart is the start time in a line of Linux's /proc/<pid>/stat:
// field 22, in clock ticks since the computer started. The second field
// is the program's name in brackets and may hold spaces and brackets, so
// the fields are counted after the last ")".
func statStart(stat string) (string, error) {
	i := strings.LastIndexByte(stat, ')')
	f := strings.Fields(stat[i+1:])
	if i < 0 || len(f) < 20 {
		return "", errors.New("stat: not understood")
	}
	return f[19], nil // field 3 is f[0]
}
