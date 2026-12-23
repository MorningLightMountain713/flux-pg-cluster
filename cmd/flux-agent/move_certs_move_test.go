package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestThePeerBundleChangesOnlyWhenItsCAsDo(t *testing.T) {
	dir := t.TempDir()
	own, target := filepath.Join(dir, "own.crt"), filepath.Join(dir, "target.crt")
	_ = os.WriteFile(own, []byte("OWN\n"), 0o644)
	_ = os.WriteFile(target, []byte("TARGET\n"), 0o644)
	out := filepath.Join(dir, "peers", "bundle.crt")
	if changed, err := refreshPeerCABundle(out, []string{own}); err != nil || !changed {
		t.Fatalf("first bundle: %v %v", changed, err)
	}
	if changed, err := refreshPeerCABundle(out, []string{own}); err != nil || changed {
		t.Fatalf("the same CAs rewrote the bundle: %v %v", changed, err)
	}
	if changed, err := refreshPeerCABundle(out, []string{own, target}); err != nil || !changed {
		t.Fatalf("a CA added did not reach the bundle: %v %v", changed, err)
	}
	if b, _ := os.ReadFile(out); string(b) != "OWN\nTARGET\n" {
		t.Fatalf("bundle %q", b)
	}
	if _, err := os.Stat(out + ".next"); !os.IsNotExist(err) {
		t.Fatal("a staging file was left behind")
	}
}
