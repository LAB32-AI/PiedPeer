package config

import (
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// EnvOverrides names every setting Load reads from the environment: the
// list is compared with the calls in the source, so that a new override
// cannot be forgotten there.
func TestEnvOverridesListsWhatLoadReads(t *testing.T) {
	src, err := os.ReadFile("config.go")
	if err != nil {
		t.Fatal(err)
	}
	var read []string
	for _, m := range regexp.MustCompile(`env\("([A-Z0-9_]+)"\)`).FindAllStringSubmatch(string(src), -1) {
		read = append(read, m[1])
	}
	listed := append([]string(nil), EnvOverrides...)
	sort.Strings(read)
	sort.Strings(listed)
	if len(read) == 0 || strings.Join(read, " ") != strings.Join(listed, " ") {
		t.Errorf("Load reads %v, EnvOverrides lists %v", read, listed)
	}
}
