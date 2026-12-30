// Package engine controls inference engines. We do not implement inference:
// every engine speaks the OpenAI HTTP dialect and we pass request and
// response bodies through.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"io"
)

// Endpoint is the path below /v1.
type Endpoint string

const (
	ChatCompletions Endpoint = "chat/completions"
	Completions     Endpoint = "completions"
	Embeddings      Endpoint = "embeddings"
)

// Response is an engine's answer. For streaming requests Body is a
// server-sent-event stream. The caller must close Body; closing it or
// cancelling the request context cancels generation.
type Response struct {
	Status      int
	ContentType string
	Body        io.ReadCloser
}

// Caps are an engine's own claims about itself.
type Caps struct {
	Name     string
	Version  string
	Slots    int
	Context  int
	Features []string
	// PromptCache: the engine reads llama-server's request fields
	// "cache_prompt" and "id_slot", and has one prompt cache for each slot.
	PromptCache bool
}

// Engine is one loaded model behind an OpenAI-compatible interface.
type Engine interface {
	// Start launches the engine and returns when it is ready or failed.
	Start(ctx context.Context) error
	// Stop shuts the engine down and waits for it.
	Stop() error
	// Health returns nil when the engine can accept requests now.
	Health(ctx context.Context) error
	Capabilities() Caps
	// Do runs one request. Cancelling ctx cancels generation.
	Do(ctx context.Context, ep Endpoint, body []byte) (*Response, error)
}

// ErrNotReady is returned by Do while an engine is starting or restarting.
var ErrNotReady = errors.New("engine is not ready")

// SetModelField replaces the "model" value in an OpenAI request body.
func SetModelField(body []byte, model string) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	b, _ := json.Marshal(model)
	m["model"] = b
	return json.Marshal(m)
}
