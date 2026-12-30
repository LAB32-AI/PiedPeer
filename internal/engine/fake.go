package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"
)

// Fake is a deterministic engine for tests and demos without a GPU.
// A chat or completion request produces the tokens "tok0 tok1 ..." up to
// max_tokens (default 8).
type Fake struct {
	Model      string
	Slots      int
	TokenDelay time.Duration
	// CacheFigures makes the answers carry what llama-server adds to them:
	// "timings" and "usage.prompt_tokens_details".
	CacheFigures atomic.Bool

	Active    atomic.Int64 // requests generating now
	Cancelled atomic.Int64 // requests stopped by cancellation
	Completed atomic.Int64
	started   atomic.Bool
}

func (f *Fake) Start(context.Context) error { f.started.Store(true); return nil }
func (f *Fake) Stop() error                 { f.started.Store(false); return nil }

func (f *Fake) Health(context.Context) error {
	if !f.started.Load() {
		return ErrNotReady
	}
	return nil
}

func (f *Fake) Capabilities() Caps {
	slots := f.Slots
	if slots == 0 {
		slots = 2
	}
	return Caps{Name: "fake", Version: "1", Slots: slots, Context: 4096, Features: []string{"streaming", "embeddings"}, PromptCache: true}
}

type fakeReq struct {
	Stream              bool `json:"stream"`
	MaxTokens           *int `json:"max_tokens"`
	MaxCompletionTokens *int `json:"max_completion_tokens"`
}

func (f *Fake) Do(ctx context.Context, ep Endpoint, body []byte) (*Response, error) {
	if !f.started.Load() {
		return nil, ErrNotReady
	}
	var req fakeReq
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonResp(400, map[string]any{"error": map[string]any{"message": "invalid JSON", "type": "invalid_request_error"}}), nil
	}
	if ep == Embeddings {
		return jsonResp(200, map[string]any{
			"object": "list", "model": f.Model,
			"data":  []any{map[string]any{"object": "embedding", "index": 0, "embedding": []float64{0.1, 0.2, 0.3}}},
			"usage": map[string]any{"prompt_tokens": 1, "total_tokens": 1},
		}), nil
	}
	n := 8
	if req.MaxTokens != nil {
		n = *req.MaxTokens
	}
	if req.MaxCompletionTokens != nil {
		n = *req.MaxCompletionTokens
	}
	pr, pw := io.Pipe()
	f.Active.Add(1)
	go f.generate(ctx, ep, req.Stream, n, pw)
	ct := "application/json"
	if req.Stream {
		ct = "text/event-stream"
	}
	return &Response{Status: 200, ContentType: ct, Body: pr}, nil
}

func (f *Fake) generate(ctx context.Context, ep Endpoint, stream bool, n int, pw *io.PipeWriter) {
	defer f.Active.Add(-1)
	object, chunkObject := "chat.completion", "chat.completion.chunk"
	if ep == Completions {
		object, chunkObject = "text_completion", "text_completion"
	}
	var text strings.Builder
	for i := 0; i < n; i++ {
		if f.TokenDelay > 0 {
			select {
			case <-ctx.Done():
				f.Cancelled.Add(1)
				pw.CloseWithError(ctx.Err())
				return
			case <-time.After(f.TokenDelay):
			}
		}
		tok := fmt.Sprintf("tok%d ", i)
		text.WriteString(tok)
		if !stream {
			continue
		}
		choice := map[string]any{"index": 0, "finish_reason": nil}
		if ep == Completions {
			choice["text"] = tok
		} else {
			choice["delta"] = map[string]any{"content": tok}
		}
		if err := writeSSE(pw, map[string]any{"id": "fake-1", "object": chunkObject, "model": f.Model, "choices": []any{choice}}); err != nil {
			f.Cancelled.Add(1)
			return
		}
	}
	usage := map[string]any{"prompt_tokens": 3, "completion_tokens": n, "total_tokens": n + 3}
	var timings map[string]any
	if f.CacheFigures.Load() {
		usage["prompt_tokens_details"] = map[string]any{"cached_tokens": 2}
		timings = map[string]any{"cache_n": 2, "prompt_n": 1, "predicted_n": n, "predicted_per_second": 100.0}
	}
	if stream {
		final := map[string]any{"index": 0, "finish_reason": "length"}
		if ep == Completions {
			final["text"] = ""
		} else {
			final["delta"] = map[string]any{}
		}
		last := map[string]any{"id": "fake-1", "object": chunkObject, "model": f.Model, "choices": []any{final}, "usage": usage}
		if timings != nil {
			last["timings"] = timings
		}
		_ = writeSSE(pw, last)
		_, _ = pw.Write([]byte("data: [DONE]\n\n"))
	} else {
		choice := map[string]any{"index": 0, "finish_reason": "length"}
		if ep == Completions {
			choice["text"] = text.String()
		} else {
			choice["message"] = map[string]any{"role": "assistant", "content": text.String()}
		}
		whole := map[string]any{"id": "fake-1", "object": object, "model": f.Model, "choices": []any{choice}, "usage": usage}
		if timings != nil {
			whole["timings"] = timings
		}
		b, _ := json.Marshal(whole)
		_, _ = pw.Write(b)
	}
	f.Completed.Add(1)
	pw.Close()
}

func writeSSE(w io.Writer, v any) error {
	b, _ := json.Marshal(v)
	_, err := w.Write(append(append([]byte("data: "), b...), '\n', '\n'))
	return err
}

func jsonResp(status int, v any) *Response {
	b, _ := json.Marshal(v)
	return &Response{Status: status, ContentType: "application/json", Body: io.NopCloser(strings.NewReader(string(b)))}
}
