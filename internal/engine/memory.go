package engine

import (
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// The memory of the engine process is bounded (finding R2-FILES-4). A
// model file decides what the engine allocates: its chat template is a
// program (jinja) that llama-server runs while it loads the model and
// again for every chat request, and a template of 150 bytes that doubles
// a text made build 12359 hold 1.8 GB for a model of 100 MB, and 16 GB
// with four more doublings. Nothing in the template's text says how much
// it will take, so the node does not judge the text: it measures the
// process and stops it.
//
// The limit is for resident memory, in bytes:
//
//	file size x 3/2  +  context tokens x bytes per token  +  320 MiB
//
// The weights are resident once (mapped, or copied to the GPU); half of
// the file size on top is for the engine's work buffers, which grow with
// the model. The bytes per token are those of the key and value cache (16
// bit floats): 4 x layers x width x (key-value heads / heads), from the
// file's own numbers. 320 MiB is for the engine itself and a small
// model's buffers.
//
// The file does not decide its own limit. What it says is used only where
// it is plausible and agrees with the file (memPlausible), and the result
// is never more than
//
//	file size x 4 + 1 GiB   and   3/4 of the computer's memory
//
// whatever the file says: bytes of a file are what its writer pays for
// (they are downloaded and hashed). The context is the owner's
// (engine.context_size) or, without one, the file's up to
// DefaultContext for each slot, and the engine is started with exactly
// that context. Only the owner raises the limit: engine.memory_limit_mb.
//
// Measured on 2026-12-28 (macOS 27 arm64, 64 GB, Metal, llama.cpp build
// 12359) with SmolLM2-135M Q4_K_M (100.6 MB): with one slot of 2048
// tokens the engine holds 256 MiB when ready and its limit is 515 MiB;
// with two slots of 2048 it holds 306 MiB after requests, limit 560 MiB;
// with two slots of the model's own 8192 tokens it holds 575 MiB when
// ready, limit 830 MiB. Not measured with a large model.
const (
	memFixed = 320 << 20
	// How often the process is measured: while the model loads and for
	// memBusy after a request was given to it (the template runs at the
	// start of a request), and at other times. A measurement is one `ps`
	// on macOS (2 ms) and one read of /proc on Linux.
	//
	// What the process holds above its limit when it is stopped is what
	// it can take between two measurements. Measured with the doubling
	// template (same computer, other tests running): up to 180 MiB above
	// the limit at 25 ms and 634 MiB at 100 ms, so about 6 GiB a second,
	// and up to 1.5 GiB at 250 ms, which a template reaches only if it
	// waits out memBusy first.
	memSampleLoading = 10 * time.Millisecond
	memSampleBusy    = 25 * time.Millisecond
	memSampleIdle    = 250 * time.Millisecond
	memBusy          = 5 * time.Second
	// memRestartWait is how long the supervisor waits before it starts an
	// engine again that was stopped for its memory while it answered (1 s
	// after a crash).
	memRestartWait = 5 * time.Second
	// So many measurements in a row may fail before the engine is stopped
	// because its memory cannot be measured.
	memMaxUnmeasured = 20

	// DefaultContext is the most context, in tokens for each slot, that
	// an engine is started with when the owner set none: the file's own
	// context length if that is smaller. (llama-server would take the
	// file's value, whatever it is, for each slot.) unknownContext is
	// used for a file that names none.
	DefaultContext = 32768
	unknownContext = 4096

	// The most a file's own numbers may be for them to be used.
	memMaxBlocks    = 1024
	memMaxEmbedding = 65536
)

// ErrMemoryLimit: the engine process was stopped because it held more
// memory than its limit, or because its memory could not be measured.
var ErrMemoryLimit = errors.New("the engine was stopped: memory limit")

// memPlausible says whether the file's layers and width can be used for
// its limit: within bounds, and no more than the file's tensors and size
// can hold. A layer of width d has at least 2 d x d parameters (two of
// its attention matrices), and a parameter takes at least one bit of the
// file. So a file that names many wide layers has to be that large.
func memPlausible(info *manifest.GGUFInfo, size int64) bool {
	l, d := info.BlockCount, info.EmbeddingLength
	if l == 0 || d == 0 || l > memMaxBlocks || d > memMaxEmbedding || info.ParameterCount <= 0 {
		return false
	}
	return 2*float64(l)*float64(d)*float64(d) <= float64(info.ParameterCount) && float64(info.ParameterCount) <= 8*float64(size)
}

// contextFor is the context an engine is started with, in tokens for all
// slots together: the owner's for each slot if set, else the file's own
// up to DefaultContext.
func contextFor(info *manifest.GGUFInfo, perSlot, slots int) int {
	slots = max(slots, 1)
	if perSlot <= 0 {
		perSlot = unknownContext
		if info != nil && info.ContextLength > 0 {
			perSlot = int(min(info.ContextLength, DefaultContext))
		}
	}
	return int(min(int64(perSlot)*int64(slots), math.MaxInt32))
}

// memoryLimitFor is the limit for the resident memory of an engine that
// runs a model file of size bytes with a context of ctxTokens tokens in
// all slots together. info is what the file says (nil: not read), and
// physical the computer's memory (0: not known).
func memoryLimitFor(info *manifest.GGUFInfo, size int64, ctxTokens int, physical int64) int64 {
	limit := float64(size)*1.5 + memFixed
	if info != nil && memPlausible(info, size) && ctxTokens > 0 {
		perToken := 4 * float64(info.BlockCount) * float64(info.EmbeddingLength)
		if info.HeadCount > 0 && info.HeadCountKV > 0 && info.HeadCountKV < info.HeadCount {
			perToken *= float64(info.HeadCountKV) / float64(info.HeadCount)
		}
		limit += perToken * float64(ctxTokens)
	} else {
		limit += float64(size) // the file's numbers are not used: its size once more
	}
	limit = min(limit, float64(size)*4+1<<30)
	if physical > 0 {
		limit = min(limit, float64(physical)*3/4)
	}
	return int64(limit)
}

// plan reads the model file and returns the context the engine is
// started with (all slots together) and the limit of its memory (0: none).
func (l *Llama) plan() (ctxTokens int, limit int64) {
	var size int64
	if st, err := os.Stat(l.ModelPath); err == nil {
		size = st.Size()
	}
	info, err := manifest.ReadGGUF(l.ModelPath)
	if err != nil {
		info = nil
	}
	ctxTokens = contextFor(info, l.Context, l.Parallel)
	switch {
	case l.MemoryLimit > 0:
		limit = l.MemoryLimit
	case l.MemoryLimit == 0:
		limit = memoryLimitFor(info, size, ctxTokens, physicalMemory())
	}
	return ctxTokens, limit
}

// memoryLimit is the limit of this engine: MemoryLimit if it is set, none
// (0) if it is negative, and else the one derived from the file.
func (l *Llama) memoryLimit() int64 {
	_, limit := l.plan()
	return limit
}

// watchMemory measures the process until it ends, and stops it when it
// holds more than limit bytes. It runs for the whole life of the process:
// a chat template runs again for every request.
func (l *Llama) watchMemory(pid int, exited <-chan struct{}, limit int64, request <-chan struct{}) {
	unmeasured := 0
	var lastRequest time.Time
	for {
		every := memSampleIdle
		switch {
		case !l.ready.Load():
			every = memSampleLoading
		case time.Since(lastRequest) < memBusy:
			every = memSampleBusy
		}
		select {
		case <-exited:
			return
		case <-request: // a request ends the long wait
			lastRequest = time.Now()
			continue
		case <-time.After(every):
		}
		rss, err := processRSS(pid)
		select {
		case <-exited: // the measurement of a process that has ended says nothing
			return
		default:
		}
		switch {
		case err != nil:
			if unmeasured++; unmeasured < memMaxUnmeasured {
				continue
			}
			l.overLimit(fmt.Errorf("%w: the memory of the engine process cannot be measured on this computer (%v), so its limit of %d MiB cannot be kept; "+
				"engine.memory_limit_mb = -1 runs the engine without a limit", ErrMemoryLimit, err, limit>>20), false)
			return
		case rss > limit:
			l.overLimit(fmt.Errorf("%w: the engine process held %d MiB and its limit for this model is %d MiB. "+
				"A model file can make the engine take memory without end (its chat template is a program); "+
				"if this model honestly needs more, set engine.memory_limit_mb", ErrMemoryLimit, rss>>20, limit>>20), l.ready.Load())
			return
		}
		unmeasured = 0
	}
}

// overLimit stops the process at once.
//
// While the model was being loaded (serving is false) that is for good:
// the file itself takes the memory, the process is not started again by
// the supervisor, and Start reports why.
//
// While the model was answering (serving) the supervisor starts it again,
// after memRestartWait: what took the memory may have been one request,
// and whoever sent it must not be able to take the model away from
// everybody. The engine's owner is told each time and decides what
// follows (the node: see engineOverLimit).
func (l *Llama) overLimit(why error, serving bool) {
	if serving {
		if l.BeforeMemoryStop != nil {
			l.BeforeMemoryStop()
		}
		l.ready.Store(false)
		l.memHit.Store(true)
		l.mu.Lock()
		cmd := l.cmd
		l.mu.Unlock()
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		l.log().Warn("engine process stopped while answering: memory limit; it is started again", "wait", memRestartWait.String(), "err", why)
		if l.OnMemoryLimit != nil {
			l.OnMemoryLimit(why, true)
		}
		return
	}
	l.stopping.Store(true)
	l.ready.Store(false)
	told := make(chan struct{})
	defer close(told)
	l.mu.Lock()
	cmd := l.cmd
	l.limitErr, l.limitTold = why, told
	l.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	l.log().Warn("engine process stopped: memory limit", "err", why)
	if l.OnMemoryLimit != nil {
		l.OnMemoryLimit(why, false)
	}
}
