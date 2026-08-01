package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVersionAndInitialize(t *testing.T) {
	var out, errOut bytes.Buffer
	code := Run([]string{"version"}, strings.NewReader(""), &out, &errOut,
		Build{Version: "v0.1.0", Commit: "abc", Date: "today"})
	if code != 0 || !strings.Contains(out.String(), "v0.1.0") {
		t.Fatalf("version: code=%d out=%s err=%s", code, out.String(), errOut.String())
	}
	out.Reset()
	db := filepath.Join(t.TempDir(), "cli.db")
	code = Run([]string{"init", "--db", db}, strings.NewReader(""), &out, &errOut, Build{})
	if code != 0 || !strings.Contains(out.String(), "version 2") {
		t.Fatalf("init: code=%d out=%s err=%s", code, out.String(), errOut.String())
	}
}

func TestValidateRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(path, []byte("version: 1\nunknown: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	code := Run([]string{"validate", "--config", path}, strings.NewReader(""), &out, &errOut, Build{})
	if code == 0 || !strings.Contains(errOut.String(), "unknown") {
		t.Fatalf("validate: code=%d err=%s", code, errOut.String())
	}
}
