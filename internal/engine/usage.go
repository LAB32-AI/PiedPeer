package engine

import (
	"bytes"
	"encoding/json"
)

// UsageScanner watches a response body as it is forwarded and extracts token
// counts. It never stores or logs content.
type UsageScanner struct {
	stream  bool
	total   int64 // bytes seen
	lost    bool  // some bytes were not kept for parsing
	line    []byte
	whole   []byte
	chunks  int64
	content int64 // bytes of generated text seen in stream chunks
	usage   *usageBlock
	timings *timingsBlock
}

type usageBlock struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type timingsBlock struct {
	PromptN            int64   `json:"prompt_n"`
	PredictedN         int64   `json:"predicted_n"`
	PredictedPerSecond float64 `json:"predicted_per_second"`
}

type contentProbe struct {
	Choices []struct {
		Delta struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
		} `json:"delta"`
		Text string `json:"text"`
	} `json:"choices"`
}

type usageProbe struct {
	Usage   *usageBlock   `json:"usage"`
	Timings *timingsBlock `json:"timings"`
}

const maxScanBuffer = 1 << 20

// SetContentType tells the scanner how to read the body. Call it before the
// first Write if the type was not known when the scanner was created.
func (u *UsageScanner) SetContentType(contentType string) {
	u.stream = bytes.HasPrefix([]byte(contentType), []byte("text/event-stream"))
}

func NewUsageScanner(contentType string) *UsageScanner {
	return &UsageScanner{stream: bytes.HasPrefix([]byte(contentType), []byte("text/event-stream"))}
}

// Write feeds forwarded bytes to the scanner.
func (u *UsageScanner) Write(p []byte) {
	u.total += int64(len(p))
	if !u.stream {
		if len(u.whole)+len(p) <= maxScanBuffer {
			u.whole = append(u.whole, p...)
		} else {
			u.lost = true
		}
		return
	}
	for len(p) > 0 {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			if len(u.line)+len(p) <= maxScanBuffer {
				u.line = append(u.line, p...)
			} else {
				u.lost = true
			}
			return
		}
		line := p[:i]
		if len(u.line) > 0 {
			line = append(u.line, line...)
		}
		u.scanLine(line)
		u.line = u.line[:0]
		p = p[i+1:]
	}
}

func (u *UsageScanner) scanLine(line []byte) {
	line = bytes.TrimSpace(line)
	if !bytes.HasPrefix(line, []byte("data:")) {
		return
	}
	data := bytes.TrimSpace(line[5:])
	if len(data) == 0 || data[0] != '{' {
		return
	}
	u.chunks++
	// Count the generated text itself, so a stream that packs many tokens
	// into one chunk is not counted as one token.
	var c contentProbe
	if json.Unmarshal(data, &c) == nil {
		for _, ch := range c.Choices {
			u.content += int64(len(ch.Delta.Content) + len(ch.Delta.ReasoningContent) + len(ch.Text))
		}
	}
	if !bytes.Contains(data, []byte(`"usage"`)) && !bytes.Contains(data, []byte(`"timings"`)) {
		return
	}
	u.probe(data)
}

func (u *UsageScanner) probe(data []byte) {
	var p usageProbe
	if json.Unmarshal(data, &p) != nil {
		return
	}
	if p.Usage != nil {
		u.usage = p.Usage
	}
	if p.Timings != nil {
		u.timings = p.Timings
	}
}

// Tokens returns prompt and completion token counts.
//
// If the engine reported nothing we estimate, and the estimate errs on the
// high side: accounting must fail closed, or an oversized or unparsable
// response would be a way around the daily quota.
func (u *UsageScanner) Tokens() (prompt, completion int64) {
	if !u.stream && !u.lost && u.usage == nil && u.timings == nil && len(u.whole) > 0 {
		u.probe(u.whole)
	}
	switch {
	case u.usage != nil && !u.lost:
		return u.usage.PromptTokens, u.usage.CompletionTokens
	case u.timings != nil && !u.lost:
		return u.timings.PromptN, u.timings.PredictedN
	}
	if u.stream && !u.lost {
		// A stream that ended without a usage block (usually: cancelled).
		// Take the larger of the chunk count (one chunk is normally one
		// token) and half the bytes of generated text, which is on the high
		// side of real token density. SSE and JSON framing is not counted.
		est := u.chunks
		if u.content/2 > est {
			est = u.content / 2
		}
		return 0, est
	}
	// Nothing reliable to go on. Two bytes per token is about twice the
	// usual density of text, so this errs on the high side.
	est := u.total / 2
	if u.chunks > est {
		est = u.chunks
	}
	return 0, est
}

// Reported says whether the engine itself stated the token counts. If not,
// Tokens returns an estimate.
func (u *UsageScanner) Reported() bool {
	if !u.stream && !u.lost && u.usage == nil && u.timings == nil && len(u.whole) > 0 {
		u.probe(u.whole)
	}
	return !u.lost && (u.usage != nil || u.timings != nil)
}

// Speed limits for samples that feed routing and accounting.
const (
	MinSpeedSampleTokens = 32
	MaxPlausibleTPS      = 500
)

// Speed returns tokens per second as reported by the engine, or 0.
//
// Only generations of at least MinSpeedSampleTokens count, and the value is
// clamped. Whoever sends requests shapes these samples, so a peer must not
// be able to push the node's speed figure to an extreme with tiny requests.
func (u *UsageScanner) Speed() float64 {
	if u.timings == nil || u.timings.PredictedN < MinSpeedSampleTokens || u.timings.PredictedPerSecond <= 0 {
		return 0
	}
	if u.timings.PredictedPerSecond > MaxPlausibleTPS {
		return MaxPlausibleTPS
	}
	return u.timings.PredictedPerSecond
}
