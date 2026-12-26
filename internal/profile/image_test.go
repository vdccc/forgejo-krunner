package profile

import (
	"strings"
	"testing"
)

func TestImagePin(t *testing.T) {
	pin := "@sha256:" + strings.Repeat("1", 64)
	if !ValidImageDigest("registry.example:5000/org/name:v1" + pin) || !ValidImageDigest("alpine"+pin) {
		t.Fatal("rejected a valid pinned image")
	}
	for _, image := range []string{"job:latest", pin, "a b" + pin, "job" + pin + "0", "job@foo" + pin} {
		if ValidImageDigest(image) {
			t.Errorf("accepted %q", image)
		}
	}
}
