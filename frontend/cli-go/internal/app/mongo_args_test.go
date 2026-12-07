package app

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestRebaseMongoshFileArgs(t *testing.T) {
	dir := filepath.Join("repo", "aliases")
	got := rebaseMongoshFileArgs([]string{"seed.js", "--file", "q.js", "--file=r.js", "--eval", "db.stats()", "-e", "db.a.drop()", "--quiet"}, dir)
	want := []string{
		filepath.Join(dir, "seed.js"),
		"--file", filepath.Join(dir, "q.js"),
		"--file=" + filepath.Join(dir, "r.js"),
		"--eval", "db.stats()",
		"-e", "db.a.drop()",
		"--quiet",
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %q, want %q", strings.Join(got, "|"), strings.Join(want, "|"))
	}
}

func TestRebaseAliasArgsDispatchMongoshKinds(t *testing.T) {
	aliasPath := filepath.Join("repo", "aliases", "seed.yml")
	if got := rebasePrepareAliasArgs("mongo", []string{"seed.js"}, aliasPath); got[0] != filepath.Join(filepath.Dir(aliasPath), "seed.js") {
		t.Fatalf("prepare:mongo args not rebased: %v", got)
	}
	if got := rebaseRunAliasArgs("mongosh", []string{"q.js"}, aliasPath); got[0] != filepath.Join(filepath.Dir(aliasPath), "q.js") {
		t.Fatalf("run:mongosh args not rebased: %v", got)
	}
}

func TestRewriteMongoshFileArgsToRoot(t *testing.T) {
	logical := filepath.Join(string(filepath.Separator), "log", "ws")
	stage := filepath.Join(string(filepath.Separator), "stage", "root")
	got := rewriteMongoshFileArgsToRoot([]string{filepath.Join(logical, "a.js"), "--file", filepath.Join(logical, "b.js"), "--eval", "x", "rel.js", "--outside", "--file=" + filepath.Join(string(filepath.Separator), "elsewhere", "c.js")}, logical, stage)
	want := []string{filepath.Join(stage, "a.js"), "--file", filepath.Join(stage, "b.js"), "--eval", "x", "rel.js", "--outside", "--file=" + filepath.Join(string(filepath.Separator), "elsewhere", "c.js")}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %q, want %q", strings.Join(got, "|"), strings.Join(want, "|"))
	}
}
