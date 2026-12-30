package engine

import (
	"context"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The engine is started without the owner's LLAMA_ARG_ variables, key and
// token, and with the node's own (second review, section 4).
func TestFix2ReqEngineEnv(t *testing.T) {
	base := []string{"PATH=/bin", "HOME=/home/o", "LLAMA_ARG_TOOLS=all", "LLAMA_ARG_AGENT=1", "LLAMA_ARG_CACHE_RAM=4096", "LLAMA_ARG_=x",
		"LLAMA_API_KEY=owners", "HF_TOKEN=hf_secret", "LLAMA_ARGUMENT=kept", "MY_LLAMA_ARG_TOOLS=kept", "llama_arg_tools=kept", "NOVALUE"}
	got := engineEnv(base, "k1")
	want := []string{"PATH=/bin", "HOME=/home/o", "LLAMA_ARGUMENT=kept", "MY_LLAMA_ARG_TOOLS=kept", "llama_arg_tools=kept", "NOVALUE",
		"LLAMA_API_KEY=k1", "LLAMA_ARG_CACHE_RAM=0", "LLAMA_ARG_AGENT=0", "LLAMA_ARG_UI_MCP_PROXY=0"}
	if !slices.Equal(got, want) {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
	if len(base) != 12 || base[2] != "LLAMA_ARG_TOOLS=all" {
		t.Fatal("the node's own environment was changed")
	}
}

// engine.extra_args that switch on tools, MCP, the engine's web page, a
// tunnel or the reading of media stop the engine from starting, and the
// message names the argument.
func TestFix2ReqExtraArgsAreChecked(t *testing.T) {
	for _, arg := range []string{"--tools", "--tools=all", "--tools-runtime", "--allow-unauthenticated-tools", "--mcp-servers-config", "--mcp-servers-json",
		"-ag", "--agent", "--ui-mcp-proxy", "--webui-mcp-proxy", "--ui", "--webui", "--connect", "--connect-code", "--media-path", "--media-allow-private-urls"} {
		args := []string{"--threads", "4", arg, "x"}
		err := checkExtraArgs(args)
		name, _, _ := strings.Cut(arg, "=")
		if err == nil || !strings.Contains(err.Error(), "engine.extra_args holds "+name+",") {
			t.Errorf("%s: %v", arg, err)
		}
		// Start refuses before it looks for the program.
		l := &Llama{Binary: "/nonexistent/llama-server", ModelPath: "/nonexistent.gguf", ExtraArgs: args}
		if serr := l.Start(context.Background()); serr == nil || err == nil || serr.Error() != err.Error() {
			t.Errorf("%s: Start: %v", arg, serr)
		}
	}
	for _, args := range [][]string{nil, {"--threads", "4", "--no-agent", "--no-ui-mcp-proxy", "--no-webui", "--cache-ram", "0", "--flash-attn", "on", "tools", "all", "--jinja"}} {
		if err := checkExtraArgs(args); err != nil {
			t.Errorf("%q: %v", args, err)
		}
	}
}

// fix2ReqTools asks an engine for its list of server tools.
func fix2ReqTools(t *testing.T, base, key string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest("GET", base+"/tools", nil)
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, string(b)
}

// With LLAMA_ARG_TOOLS=all in the node's environment, a llama-server
// started as the node did before lists its server tools; the engine the
// node starts lists none.
func TestFix2ReqRealEngineStartsWithoutTools(t *testing.T) {
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real llama-server test")
	}
	bin, err := exec.LookPath("llama-server")
	if err != nil {
		t.Skip("llama-server is not on PATH")
	}
	t.Setenv("LLAMA_ARG_TOOLS", "all")
	t.Setenv("LLAMA_ARG_MEDIA_ALLOW_PRIVATE_URLS", "1")

	// As before the fix: the node's whole environment.
	port, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-m", model, "--host", "127.0.0.1", "--port", strconv.Itoa(port), "--no-webui", "--offline", "-np", "1")
	cmd.Env = append(os.Environ(), "LLAMA_API_KEY=fix2req-key", "LLAMA_ARG_CACHE_RAM=0")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() }()
	base := "http://127.0.0.1:" + strconv.Itoa(port)
	deadline := time.Now().Add(90 * time.Second)
	for {
		if resp, err := http.Get(base + "/health"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("llama-server did not become ready")
		}
		time.Sleep(200 * time.Millisecond)
	}
	status, list := fix2ReqTools(t, base, "fix2req-key")
	if status != 200 || !strings.Contains(list, "exec_shell_command") {
		t.Skipf("this build does not switch its tools on with LLAMA_ARG_TOOLS=all (HTTP %d): nothing to show", status)
	}
	_ = cmd.Process.Kill()

	l := &Llama{ModelPath: model, Alias: "test-model", Parallel: 1, Sandbox: true}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := l.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer l.Stop()
	l.mu.Lock()
	h := l.http
	l.mu.Unlock()
	status, list = fix2ReqTools(t, strings.TrimSuffix(h.BaseURL, "/v1"), h.APIKey)
	if status == 200 || strings.Contains(list, "exec_shell_command") || strings.Contains(list, "write_file") {
		t.Fatalf("the engine the node started answers /tools with HTTP %d: %.300s", status, list)
	}
	t.Logf("/tools of the node's engine: HTTP %d %.120s", status, list)
	// It still answers.
	resp, err := l.Do(ctx, ChatCompletions, []byte(`{"model":"x","max_tokens":4,"messages":[{"role":"user","content":"Say hello"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.Status != 200 {
		t.Fatalf("status %d", resp.Status)
	}
}
