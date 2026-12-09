// Package mongotests contains black-box reproducibility scenario tests for the
// MongoDB adapter. The tests treat sqlrs as an external system: they build the
// CLI and engine binaries, drive them through their public command line, and
// compare results through the CLI output and external inspection of instance
// data. No internal packages of the engine or CLI are imported.
package mongotests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const mongoImage = "mongo:9.0"

var (
	binDir   string
	repoRoot string
	dockerOK bool
)

func TestMain(m *testing.M) {
	var err error
	repoRoot, err = filepath.Abs(filepath.Join(".", "..", ".."))
	if err != nil {
		fmt.Printf("resolve repo root: %v\n", err)
		os.Exit(2)
	}

	dockerOK = probeDocker()

	binDir, err = os.MkdirTemp("", "sqlrs-mongo-tests-bin-")
	if err != nil {
		fmt.Printf("create bin dir: %v\n", err)
		os.Exit(2)
	}

	code := 2
	if buildBinaries() {
		code = m.Run()
	}
	os.RemoveAll(binDir)
	os.Exit(code)
}

func probeDocker() bool {
	cmd := exec.Command("docker", "info", "--format", "{{.ServerVersion}}")
	cmd.Stderr = nil
	return cmd.Run() == nil
}

func buildBinaries() bool {
	targets := []struct{ dir, pkg, out string }{
		{filepath.Join(repoRoot, "frontend", "cli-go"), "./cmd/sqlrs", filepath.Join(binDir, "sqlrs")},
		{filepath.Join(repoRoot, "backend", "local-engine-go"), "./cmd/sqlrs-engine", filepath.Join(binDir, "sqlrs-engine")},
	}
	for _, target := range targets {
		cmd := exec.Command("go", "build", "-o", target.out, target.pkg)
		cmd.Dir = target.dir
		// The engine module only builds inside the repository workspace; point
		// nested builds at it explicitly so the harness works even when the
		// test module itself is built with GOWORK=off.
		cmd.Env = setEnv(os.Environ(), "GOWORK", filepath.Join(repoRoot, "go.work"))
		if out, err := cmd.CombinedOutput(); err != nil {
			fmt.Printf("build %s failed: %v\n%s", target.pkg, err, out)
			return false
		}
	}
	return true
}

func requireDocker(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping docker scenario in -short mode")
	}
	if !dockerOK {
		t.Skip("docker daemon is not available")
	}
	if _, err := os.Stat(filepath.Join(binDir, "sqlrs")); err != nil {
		t.Skipf("binaries were not built: %v", err)
	}
	ensureImage(t, mongoImage)
}

func ensureImage(t *testing.T, image string) {
	t.Helper()
	if err := exec.Command("docker", "image", "inspect", image).Run(); err == nil {
		return
	}
	pull := exec.Command("docker", "pull", image)
	out, err := pull.CombinedOutput()
	if err != nil {
		t.Fatalf("docker pull %s failed: %v\n%s", image, err, out)
	}
}

// scenarioEnv returns the process environment for an isolated scenario root:
// the state dir (engine.json), the state store, and the engine binary all live
// under root, so scenarios never touch the developer's own sqlrs state.
//
// Configuration is written before the first CLI invocation so engines never
// start with defaults that would reject small filesystems: the cache capacity
// is bounded for the scenario store, and the engine startup timeout is
// generous enough for busy hosts.
func scenarioEnv(t *testing.T, root string) []string {
	t.Helper()
	storeDir := filepath.Join(root, "store")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatalf("create store dir: %v", err)
	}
	storeConfig := `{
  "cache": { "capacity": { "maxBytes": 4294967296, "reserveBytes": 1073741824 } }
}
`
	if err := os.WriteFile(filepath.Join(storeDir, "config.json"), []byte(storeConfig), 0o644); err != nil {
		t.Fatalf("write store config: %v", err)
	}
	cliConfigDir := filepath.Join(root, "xdg", "sqlrs")
	if err := os.MkdirAll(cliConfigDir, 0o755); err != nil {
		t.Fatalf("create cli config dir: %v", err)
	}
	cliConfig := `orchestrator:
  startupTimeout: 60s
`
	if err := os.WriteFile(filepath.Join(cliConfigDir, "config.yaml"), []byte(cliConfig), 0o644); err != nil {
		t.Fatalf("write cli config: %v", err)
	}
	env := os.Environ()
	env = setEnv(env, "XDG_STATE_HOME", filepath.Join(root, "xdg"))
	env = setEnv(env, "XDG_CONFIG_HOME", filepath.Join(root, "xdg"))
	env = setEnv(env, "SQLRS_STATE_STORE", storeDir)
	env = setEnv(env, "SQLRS_DAEMON_PATH", filepath.Join(binDir, "sqlrs-engine"))
	return env
}

func setEnv(environ []string, key, value string) []string {
	prefix := key + "="
	out := environ[:0:0]
	replaced := false
	for _, entry := range environ {
		if strings.HasPrefix(entry, prefix) {
			out = append(out, prefix+value)
			replaced = true
			continue
		}
		out = append(out, entry)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}

func writeWorkspace(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := scenarioRoot(t)
	for name, content := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir for %s: %v", name, err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	return dir
}

// scenarioRoot returns a fresh directory for one scenario (a workspace and
// engine state root). Directories are kept after the test run so that engine
// logs remain available for diagnosis.
func scenarioRoot(t *testing.T) string {
	t.Helper()
	base := os.Getenv("SQLRS_MONGO_TESTS_ROOT")
	if base == "" {
		base = os.TempDir()
	}
	dir, err := os.MkdirTemp(base, "sqlrs-mongo-scenario-")
	if err != nil {
		t.Fatalf("create scenario root: %v", err)
	}
	return dir
}

func cliRun(t *testing.T, env []string, dir string, args ...string) string {
	t.Helper()
	run := func() ([]byte, []byte, error) {
		var stderr bytes.Buffer
		cmd := exec.Command(filepath.Join(binDir, "sqlrs"), args...)
		cmd.Dir = dir
		cmd.Env = env
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		return out, stderr.Bytes(), err
	}
	out, stderr, err := run()
	if err == nil {
		return string(out)
	}
	// A freshly spawned engine can miss its startup timeout when the host is
	// busy; one retry keeps the scenario deterministic.
	if strings.Contains(string(stderr), "did not become healthy") {
		out, stderr, err = run()
		if err == nil {
			return string(out)
		}
	}
	if exit, ok := err.(*exec.ExitError); ok {
		_ = exit
		t.Fatalf("sqlrs %s failed: %v\nstdout:\n%s\nstderr:\n%s", strings.Join(args, " "), err, out, stderr)
	}
	t.Fatalf("sqlrs %s failed: %v\n%s", strings.Join(args, " "), err, out)
	return ""
}

// prepareMongo prepares a recipe directly against an image and returns the DSN
// line the CLI prints on success.
func prepareMongo(t *testing.T, env []string, dir string, files ...string) string {
	t.Helper()
	args := append([]string{"prepare:mongo", "--image", mongoImage, "--"}, files...)
	out := cliRun(t, env, dir, args...)
	dsn, ok := parseDSN(out)
	if !ok {
		t.Fatalf("prepare:mongo produced no DSN line\noutput:\n%s", out)
	}
	return dsn
}

func parseDSN(out string) (string, bool) {
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if value, ok := strings.CutPrefix(line, "DSN="); ok && value != "" {
			return value, true
		}
	}
	return "", false
}

type instanceEntry struct {
	InstanceID string `json:"instance_id"`
	StateID    string `json:"state_id"`
	Status     string `json:"status"`
}

type stateEntry struct {
	StateID  string `json:"state_id"`
	UseCount *int64 `json:"use_count"`
}

type lsResult struct {
	Instances []instanceEntry `json:"instances"`
	States    []stateEntry    `json:"states"`
}

func lsJSON(t *testing.T, env []string, dir, mode string) lsResult {
	t.Helper()
	out := cliRun(t, env, dir, "--output", "json", "ls", mode)
	var result lsResult
	if err := json.Unmarshal([]byte(out), &result); err != nil {
		t.Fatalf("parse ls %s json failed: %v\noutput:\n%s", mode, err, out)
	}
	return result
}

func stateIDs(entries []stateEntry) []string {
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.StateID)
	}
	return ids
}

func instanceIDs(entries []instanceEntry) []string {
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.InstanceID)
	}
	return ids
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	sortedA := append([]string(nil), a...)
	sortedB := append([]string(nil), b...)
	sortStrings(sortedA)
	sortStrings(sortedB)
	for i := range sortedA {
		if sortedA[i] != sortedB[i] {
			return false
		}
	}
	return true
}

func sortStrings(values []string) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}

// cleanupStates removes every state (and descendant instances) created in a
// scenario store, stopping the containers behind them.
func cleanupStates(t *testing.T, env []string, dir string, states []stateEntry) {
	t.Helper()
	for _, state := range states {
		cliRun(t, env, dir, "rm", "-r", "-f", state.StateID)
	}
}

const dumpScript = `const out = { collections: {}, indexes: {}, validators: {}, views: {} };
const infos = db.getCollectionInfos({}).sort(function(a, b) { return a.name < b.name ? -1 : 1; });
for (const info of infos) {
  if (info.name.indexOf("system.") === 0) continue;
  if (info.type === "view") {
    out.views[info.name] = info.options;
    continue;
  }
  const coll = db.getCollection(info.name);
  out.collections[info.name] = coll.find({}).sort({ _id: 1 }).toArray();
  const indexes = coll.getIndexes().map(function(i) { return { key: i.key, name: i.name, unique: i.unique === true }; });
  indexes.sort(function(a, b) { return a.name < b.name ? -1 : 1; });
  out.indexes[info.name] = indexes;
  if (info.options && info.options.validator) {
    out.validators[info.name] = info.options.validator;
  }
}
print(JSON.stringify(out));
`

// dumpData runs the canonical dump script on an instance through the CLI and
// returns the printed JSON document.
func dumpData(t *testing.T, env []string, dir, instanceID string) string {
	t.Helper()
	dumpPath := filepath.Join(dir, "scripts", "dump.js")
	if err := os.MkdirAll(filepath.Dir(dumpPath), 0o755); err != nil {
		t.Fatalf("mkdir scripts: %v", err)
	}
	if err := os.WriteFile(dumpPath, []byte(dumpScript), 0o644); err != nil {
		t.Fatalf("write dump script: %v", err)
	}
	out := cliRun(t, env, dir, "run:mongosh", "--instance", instanceID, "--", "scripts/dump.js")
	line := strings.TrimSpace(out)
	if line == "" {
		t.Fatalf("dump script produced no output for instance %s", instanceID)
	}
	return line
}

const (
	seedV1 = `db.createCollection("users");
db.users.insertMany([
  { _id: NumberInt(1), name: "alice", age: NumberInt(30) },
  { _id: NumberInt(2), name: "bob", age: NumberInt(41) }
]);
db.users.createIndex({ name: 1 }, { unique: true });
db.users.createIndex({ age: 1, name: 1 });
db.createCollection("orders", {
  validator: { $jsonSchema: {
    bsonType: "object",
    required: ["user_id", "qty"],
    properties: {
      user_id: { bsonType: "int" },
      qty: { bsonType: "int", minimum: 1 }
    }
  } }
});
db.orders.insertOne({ _id: NumberInt(1), user_id: NumberInt(1), qty: NumberInt(2) });
db.createView("order_summary", "orders", [
  { $group: { _id: "$user_id", total_qty: { $sum: "$qty" }, items: { $sum: 1 } } }
]);
`
	seedV2 = `db.createCollection("users");
db.users.insertMany([
  { _id: NumberInt(1), name: "alice", age: NumberInt(30) },
  { _id: NumberInt(2), name: "bob", age: NumberInt(41) },
  { _id: NumberInt(3), name: "carol", age: NumberInt(25) }
]);
db.users.createIndex({ name: 1 }, { unique: true });
db.users.createIndex({ age: 1, name: 1 });
db.createCollection("orders", {
  validator: { $jsonSchema: {
    bsonType: "object",
    required: ["user_id", "qty"],
    properties: {
      user_id: { bsonType: "int" },
      qty: { bsonType: "int", minimum: 1 }
    }
  } }
});
db.orders.insertOne({ _id: NumberInt(1), user_id: NumberInt(1), qty: NumberInt(2) });
db.createView("order_summary", "orders", [
  { $group: { _id: "$user_id", total_qty: { $sum: "$qty" }, items: { $sum: 1 } } }
]);
`
	seedNondeterministic = `db.createCollection("events");
db.events.insertOne({ kind: "hit", ref: ObjectId(), at: new Date() });
`
	seedDeterministic = `db.createCollection("events");
db.events.insertOne({ _id: ObjectId("000000000000000000000001"), kind: "hit", ref: ObjectId("000000000000000000000002"), at: new Date(1700000000000) });
`
)
