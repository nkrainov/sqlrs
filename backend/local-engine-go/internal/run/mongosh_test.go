package run

import (
	"strings"
	"testing"
)

func TestHasMongoshConnectionArgs(t *testing.T) {
	for _, args := range [][]string{
		{"--host", "localhost"},
		{"--port=27018"},
		{"-u", "root"},
		{"-psecret"},
		{"--authenticationDatabase", "admin"},
		{"mongodb://127.0.0.1:27017"},
	} {
		if !hasMongoshConnectionArgs(args) {
			t.Fatalf("expected connection args: %v", args)
		}
	}
	for _, args := range [][]string{
		{"--quiet", "script.js"},
		{"--eval", "db.stats()"},
		{"--eval", "const u = \"mongodb://x\"; print(u)"},
		{" ", ""},
	} {
		if hasMongoshConnectionArgs(args) {
			t.Fatalf("unexpected connection args: %v", args)
		}
	}
}

func TestMongoshIsKnownKind(t *testing.T) {
	if !isKnownKind(kindMongosh) || isKnownKind("mongosh ") {
		t.Fatalf("expected exact mongosh kind to be known")
	}
	if defaultCommand(kindMongosh) != "mongosh" {
		t.Fatalf("expected mongosh command")
	}
	got := buildExecArgs(kindMongosh, "mongosh", []string{"--eval", "db.stats()"})
	want := []string{"mongosh", "--quiet", defaultMongoURI(), "--eval", "db.stats()"}
	if len(got) != len(want) {
		t.Fatalf("unexpected args: %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestBuildMongoshManagedArgs(t *testing.T) {
	plain := []string{"mongosh", "--quiet", "mongodb://127.0.0.1:27017/sqlrs", "--eval", "db.stats()"}
	managed, err := buildMongoshManagedArgs(plain)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	for _, arg := range managed[1:] {
		if arg == "mongosh" {
			t.Fatalf("interpreter duplicated in managed args: %v", managed)
		}
	}
	if strings.Join(managed[7:], " ") != "--eval db.stats()" {
		t.Fatalf("user arguments lost: %v", managed)
	}
	if _, err := buildMongoshManagedArgs([]string{"mongosh", "--quiet"}); err == nil {
		t.Fatalf("expected missing connection string error")
	}
}
