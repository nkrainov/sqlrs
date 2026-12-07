package prepare

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrepareMongoArgsKeepsFileArgumentForms(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"a.js", "b.js"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("db.x.insertOne({})"), 0o600); err != nil {
			t.Fatalf("write script: %v", err)
		}
	}
	a, b := filepath.Join(dir, "a.js"), filepath.Join(dir, "b.js")
	prepared, err := prepareMongoArgs([]string{a, "--file", b}, nil)
	if err != nil {
		t.Fatalf("prepareMongoArgs: %v", err)
	}
	if len(prepared.steps) != 2 {
		t.Fatalf("expected one step per script file, got %+v", prepared.steps)
	}
	if got := strings.Join(prepared.steps[0].args, " "); !strings.HasSuffix(got, " "+a) || strings.Contains(got, "--file") {
		t.Fatalf("positional file must stay positional: %q", got)
	}
	if got := strings.Join(prepared.steps[1].args, " "); !strings.HasSuffix(got, " --file "+b) {
		t.Fatalf("--file form must be preserved: %q", got)
	}
}

func TestPrepareMongoArgsFile(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "seed.js")
	if err := os.WriteFile(script, []byte("db.c.insertOne({a:1})"), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	prepared, err := prepareMongoArgs([]string{script}, nil)
	if err != nil {
		t.Fatalf("prepareMongoArgs: %v", err)
	}
	if len(prepared.inputs) != 1 || prepared.inputs[0].kind != "file" {
		t.Fatalf("unexpected inputs: %+v", prepared.inputs)
	}
	if len(prepared.steps) != 1 || len(prepared.steps[0].inputs) != 1 {
		t.Fatalf("unexpected steps: %+v", prepared.steps)
	}
	if !strings.HasPrefix(prepared.argsNormalized, "--quiet ") {
		t.Fatalf("expected --quiet to lead the normalized args: %q", prepared.argsNormalized)
	}
	if !strings.HasPrefix(strings.Join(prepared.steps[0].args, " "), "--quiet ") {
		t.Fatalf("expected the step to carry the shared --quiet flag: %v", prepared.steps[0].args)
	}
	if len(prepared.filePaths) != 1 {
		t.Fatalf("expected script file path for the mount")
	}
}

func TestPrepareMongoArgsEvalSteps(t *testing.T) {
	prepared, err := prepareMongoArgs([]string{"--quiet", "--eval", "db.a.insertOne({})", "--eval=db.b.insertOne({})"}, nil)
	if err != nil {
		t.Fatalf("prepareMongoArgs: %v", err)
	}
	if len(prepared.steps) != 2 {
		t.Fatalf("expected one step per eval, got %d", len(prepared.steps))
	}
	for i, step := range prepared.steps {
		if len(step.inputs) != 1 || step.inputs[0].kind != "command" {
			t.Fatalf("step %d: unexpected inputs %+v", i, step.inputs)
		}
	}
	if strings.Count(prepared.argsNormalized, "--quiet") != 1 {
		t.Fatalf("expected a single --quiet, got %q", prepared.argsNormalized)
	}
}

func TestPrepareMongoArgsRejectsStdin(t *testing.T) {
	// mongosh reads stdin only in REPL mode, which swallows script errors.
	stdin := "db.c.insertOne({})"
	if _, err := prepareMongoArgs(nil, &stdin); err == nil {
		t.Fatalf("expected stdin-only recipe to be rejected")
	}
	if _, err := prepareMongoArgs([]string{"--file", "-"}, nil); err == nil {
		t.Fatalf("expected --file - to be rejected")
	}
}

func TestPrepareMongoArgsRejects(t *testing.T) {
	stdin := "db.c.insertOne({})"
	cases := []struct {
		name string
		args []string
	}{
		{"connection flag", []string{"--host", "other"}},
		{"connection string", []string{"mongodb://127.0.0.1:27017"}},
		{"relative path", []string{"seed.js"}},
		{"missing file", []string{filepath.Join(t.TempDir(), "missing.js")}},
		{"no inputs", nil},
		{"positional after --", []string{"--", "x"}},
		{"stdin file flag", []string{"--file", "-"}},
		{"eval value that looks like a uri", []string{"mongodb://127.0.0.1/x"}},
	}
	for _, tc := range cases {
		if _, err := prepareMongoArgs(tc.args, nil); err == nil {
			t.Fatalf("%s: expected validation error", tc.name)
		}
	}
	if _, err := prepareMongoArgs([]string{"--eval", "db.a.insertOne({})"}, &stdin); err == nil {
		t.Fatalf("expected stdin combined with scripts to be rejected")
	}
}

func TestBuildMongoshExecArgs(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "seed.js")
	args, workdir, err := buildMongoshExecArgs([]string{"--quiet", script}, &scriptMount{HostRoot: dir, ContainerRoot: containerScriptsRoot})
	if err != nil {
		t.Fatalf("buildMongoshExecArgs: %v", err)
	}
	want := []string{"mongosh", "--quiet", "mongodb://127.0.0.1:27017/sqlrs", "--quiet", containerScriptsRoot + "/seed.js"}
	if strings.Join(args, " ") != strings.Join(want, " ") {
		t.Fatalf("args = %v, want %v", args, want)
	}
	if workdir != containerScriptsRoot {
		t.Fatalf("workdir = %q", workdir)
	}

	if _, _, err := buildMongoshExecArgs([]string{filepath.Join(dir, "..", "outside.js")}, &scriptMount{HostRoot: dir, ContainerRoot: containerScriptsRoot}); err == nil {
		t.Fatalf("expected path outside script root to be rejected")
	}
	if args, _, err := buildMongoshExecArgs([]string{"--eval", "db.stats()"}, nil); err != nil || len(args) != 5 {
		t.Fatalf("eval-only args without mount: %v %v", args, err)
	}
}

func TestEngineStateMarkers(t *testing.T) {
	dir := t.TempDir()
	if ok, err := stateReadyMarkerPresent("mongo:9.0", dir); ok || err != nil {
		t.Fatalf("expected empty dir to be unready: ok=%v err=%v", ok, err)
	}
	if path := stateDirtyLockPath("mongo:9.0", dir); path != "" {
		t.Fatalf("expected clean state, got %q", path)
	}
	if err := os.WriteFile(filepath.Join(dir, "mongod.lock"), []byte("12345"), 0o600); err != nil {
		t.Fatalf("write lock: %v", err)
	}
	if path := stateDirtyLockPath("mongo:9.0", dir); path == "" {
		t.Fatalf("expected non-empty mongod.lock to mark dirty state")
	}
	if path := stateDirtyLockPath("postgres:17", dir); path != "" {
		t.Fatalf("postgres must ignore mongod.lock")
	}
	if err := os.WriteFile(filepath.Join(dir, "mongod.lock"), nil, 0o600); err != nil {
		t.Fatalf("truncate lock: %v", err)
	}
	if path := stateDirtyLockPath("mongo:9.0", dir); path != "" {
		t.Fatalf("expected empty mongod.lock to be clean")
	}
	if err := os.WriteFile(filepath.Join(dir, "WiredTiger.wt"), []byte("x"), 0o600); err != nil {
		t.Fatalf("write marker: %v", err)
	}
	if ok, _ := stateReadyMarkerPresent("mongo:9.0", dir); !ok {
		t.Fatalf("expected WiredTiger.wt to mark ready state")
	}
	if ok, _ := stateReadyMarkerPresent("postgres:17", dir); ok {
		t.Fatalf("postgres must ignore WiredTiger.wt")
	}
}

func TestBuildResultDSN(t *testing.T) {
	if got := buildResultDSN("mongo:9.0", "127.0.0.1", 5000); got != "mongodb://127.0.0.1:5000/sqlrs" {
		t.Fatalf("unexpected mongo dsn %q", got)
	}
	if got := buildResultDSN("postgres:17", "127.0.0.1", 5000); got != buildDSN("127.0.0.1", 5000) {
		t.Fatalf("unexpected postgres dsn %q", got)
	}
}

func TestMongoshTaskArgsSummary(t *testing.T) {
	req := &Request{PrepareKind: "mongo", MongoshArgs: []string{"--eval", "db.a.insertOne({})"}}
	if got := mongoshTaskArgsSummary("execute-0", req); got != "--eval db.a.insertOne({})" {
		t.Fatalf("unexpected summary %q", got)
	}
	if got := mongoshTaskArgsSummary("execute-0", &Request{PrepareKind: "psql"}); got != "" {
		t.Fatalf("psql request must not produce mongosh summary")
	}
}
