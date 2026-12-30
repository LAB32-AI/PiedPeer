package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// idleConnTimeout is how long a connection to the engine is kept without
// a request. It is below what llama-server keeps one: build 12359 closes
// a connection 5.0 s after its last request (measured; its answers say
// "Keep-Alive: timeout=5, max=100").
const idleConnTimeout = 3 * time.Second

// HTTP is an engine reached through an OpenAI-compatible URL: vLLM, an
// existing server, or a llama-server child we started ourselves.
type HTTP struct {
	BaseURL       string // ends with /v1
	APIKey        string
	UpstreamModel string // value sent in the "model" field
	Caps          Caps
	HealthURL     string // optional; GET must return 200

	client *http.Client
}

func (h *HTTP) httpClient() *http.Client {
	if h.client == nil {
		h.client = &http.Client{Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
			ResponseHeaderTimeout: 10 * time.Minute, // prompt processing can be slow
			MaxIdleConnsPerHost:   8,
			IdleConnTimeout:       idleConnTimeout,
			DisableCompression:    true,
		}}
	}
	return h.client
}

func (h *HTTP) Start(ctx context.Context) error { return h.Health(ctx) }
func (h *HTTP) Stop() error                     { return nil }
func (h *HTTP) Capabilities() Caps              { return h.Caps }

func (h *HTTP) Health(ctx context.Context) error {
	url := h.HealthURL
	if url == "" {
		url = strings.TrimSuffix(h.BaseURL, "/") + "/models"
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if h.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+h.APIKey)
	}
	resp, err := h.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrNotReady, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: health returned HTTP %d", ErrNotReady, resp.StatusCode)
	}
	return nil
}

// Do sends the request to the engine. It is sent a second time, on a new
// connection, in one case only: it went to a connection kept from an
// earlier request, the engine had closed that connection, and no byte of
// an answer arrived. The engine closes a kept connection without a word
// (llama-server: after 5 s without a request, and after its 100th
// answer), and net/http does not send a POST again by itself. The engine
// cannot have worked on such a request: it reads nothing from a
// connection it has closed. (An engine that read the request and then
// died gives the same error; the second sending then finds no engine.)
// The second sending goes to the same engine,
// inside the same call, so whatever the caller counts for the request is
// counted once.
func (h *HTTP) Do(ctx context.Context, ep Endpoint, body []byte) (*Response, error) {
	if h.UpstreamModel != "" {
		var err error
		if body, err = SetModelField(body, h.UpstreamModel); err != nil {
			return nil, err
		}
	}
	resp, again, err := h.post(ctx, ep, body)
	if again {
		// The other kept connections are as old as the one that failed.
		h.httpClient().CloseIdleConnections()
		resp, _, err = h.post(ctx, ep, body)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNotReady, err)
	}
	return &Response{Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: resp.Body}, nil
}

// post sends the request once. again: it failed in the way that allows a
// second sending (see Do).
func (h *HTTP) post(ctx context.Context, ep Endpoint, body []byte) (resp *http.Response, again bool, err error) {
	// The transport calls these from its own goroutines.
	var reused, answered atomic.Bool
	tctx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn:              func(info httptrace.GotConnInfo) { reused.Store(info.Reused) },
		GotFirstResponseByte: func() { answered.Store(true) },
	})
	req, err := http.NewRequestWithContext(tctx, http.MethodPost, strings.TrimSuffix(h.BaseURL, "/")+"/"+string(ep), bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	if h.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+h.APIKey)
	}
	// Note: we never set X-Conversation-Id. llama-server treats it as a
	// request for resumable streaming, where a disconnect no longer cancels.
	resp, err = h.httpClient().Do(req)
	if err != nil {
		return nil, reused.Load() && !answered.Load() && ctx.Err() == nil && closedByPeer(err), err
	}
	return resp, false, nil
}

// closedByPeer: the error of a request is that the other side had closed
// the connection. A timeout is not one: the engine may be at work.
func closedByPeer(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		// net/http has no exported value for this one.
		strings.Contains(err.Error(), "server closed idle connection")
}
