package engine

import (
	"fmt"
	"os"
)

// sandboxExec is named by its full path, not looked up on the PATH: a
// program of that name in another folder must never take its place.
const sandboxExec = "/usr/bin/sandbox-exec"

// sandboxWrap returns a wrapper command that confines the engine on macOS
// using sandbox-exec (deprecated by Apple but still functional).
//
// Enforced: no outbound network except loopback; no file writes except to
// temporary directories and devices. Not enforced: file reads (the engine can
// still read the user's files). See docs/THREAT_MODEL.md.
func sandboxWrap(modelDir string) (string, []string, bool) {
	path := sandboxExec
	if st, err := os.Stat(path); err != nil || st.IsDir() {
		return "", nil, false
	}
	_ = modelDir
	profile := fmt.Sprint(`(version 1)
(allow default)
(deny network-outbound)
(allow network-outbound (remote ip "localhost:*"))
(allow network-outbound (remote unix-socket))
(deny network-inbound)
(allow network-inbound (local ip "localhost:*"))
(deny file-write*)
(allow file-write* (subpath "/dev") (subpath "/private/var/folders") (subpath "/private/tmp") (subpath "/private/var/tmp"))
`)
	return path, []string{"-p", profile}, true
}
