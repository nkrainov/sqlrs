package mongo

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sqlrs/cli/internal/inputset"
)

func writeScript(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestNormalizeArgsHandlesFileForms(t *testing.T) {
	root := t.TempDir()
	writeScript(t, filepath.Join(root, "a.js"), "a")
	writeScript(t, filepath.Join(root, "b.js"), "b")
	resolver := inputset.NewWorkspaceResolver(root, root, nil)

	args, err := NormalizeArgs([]string{"--quiet", "a.js", "--file=b.js", "--eval", "db.stats()"}, resolver)
	if err != nil {
		t.Fatalf("NormalizeArgs: %v", err)
	}
	want := []string{"--quiet", filepath.Join(root, "a.js"), "--file=" + filepath.Join(root, "b.js"), "--eval", "db.stats()"}
	if strings.Join(args, "|") != strings.Join(want, "|") {
		t.Fatalf("args = %q, want %q", strings.Join(args, "|"), strings.Join(want, "|"))
	}
}

func TestBuildRunStepsDeliversFileContentThroughEval(t *testing.T) {
	root := t.TempDir()
	writeScript(t, filepath.Join(root, "q.js"), "db.c.find()")
	resolver := inputset.NewWorkspaceResolver(root, root, nil)

	steps, err := BuildRunSteps([]string{"q.js", "--eval", "db.stats()"}, resolver, inputset.OSFileSystem{})
	if err != nil {
		t.Fatalf("BuildRunSteps: %v", err)
	}
	if len(steps) != 2 {
		t.Fatalf("expected 2 steps, got %d", len(steps))
	}
	if steps[0].Stdin != nil {
		t.Fatalf("stdin must not be used as a script transport, got %+v", steps[0])
	}
	if steps[0].Args[len(steps[0].Args)-2] != "--eval" || steps[0].Args[len(steps[0].Args)-1] != "db.c.find()" {
		t.Fatalf("expected script content as --eval value, got %v", steps[0].Args)
	}
	if steps[1].Stdin != nil || steps[1].Args[len(steps[1].Args)-1] != "db.stats()" {
		t.Fatalf("unexpected eval step %+v", steps[1])
	}

	steps, err = BuildRunSteps([]string{"--quiet"}, resolver, inputset.OSFileSystem{})
	if err != nil || len(steps) != 1 || len(steps[0].Args) != 1 {
		t.Fatalf("expected single shared step, got %+v %v", steps, err)
	}
}

func TestValidateArgs(t *testing.T) {
	root := t.TempDir()
	writeScript(t, filepath.Join(root, "a.js"), "a")
	resolver := inputset.NewWorkspaceResolver(root, root, nil)
	fs := inputset.OSFileSystem{}

	if issues := ValidateArgs([]string{"a.js", "--file=a.js", "--quiet"}, resolver, fs); len(issues) != 0 {
		t.Fatalf("expected no issues, got %+v", issues)
	}
	if issues := ValidateArgs([]string{"missing.js"}, resolver, fs); len(issues) != 1 || issues[0].Code != "missing_path" {
		t.Fatalf("expected missing_path issue, got %+v", issues)
	}
	if issues := ValidateArgs([]string{"--file"}, resolver, fs); len(issues) != 1 {
		t.Fatalf("expected missing value issue, got %+v", issues)
	}
	if issues := ValidateArgs([]string{root}, resolver, fs); len(issues) != 1 || issues[0].Code != "expected_file" {
		t.Fatalf("expected expected_file issue, got %+v", issues)
	}
}

func TestCollect(t *testing.T) {
	root := t.TempDir()
	writeScript(t, filepath.Join(root, "a.js"), "db.a.insertOne({})")
	writeScript(t, filepath.Join(root, "b.js"), "db.b.insertOne({})")
	resolver := inputset.NewWorkspaceResolver(root, root, nil)
	fs := inputset.OSFileSystem{}

	set, err := Collect([]string{"a.js", "--file=b.js", "a.js", "--eval", "db.stats()"}, resolver, fs)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(set.Entries) != 2 || set.Entries[0].Path != "a.js" || set.Entries[1].Path != "b.js" {
		t.Fatalf("unexpected input set %+v", set.Entries)
	}
	if set.Entries[0].Hash != inputset.HashContent([]byte("db.a.insertOne({})")) {
		t.Fatalf("unexpected hash %q", set.Entries[0].Hash)
	}
	if _, err := Collect([]string{"--eval", "db.stats()"}, resolver, fs); err == nil {
		t.Fatalf("expected error when no script file is given")
	}
}
