//go:build !darwin

package engine

// sandboxWrap has no implementation on this OS yet (Linux: Landlock is
// planned; Windows: none). The engine still binds to loopback only, runs with
// --offline and requires a per-run API key.
func sandboxWrap(modelDir string) (string, []string, bool) { return "", nil, false }
