package recordlark

import (
	"os"
	"strings"
	"testing"
)

// The SDK is standard library only: an app that imports it must not inherit
// dependencies from us. A require line in go.mod breaks that rule.
func TestModuleHasNoDependencies(t *testing.T) {
	data, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}

	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "require") {
			t.Errorf("go.mod has a dependency (%q); the SDK is standard library only", line)
		}
	}
}
