package mongotests

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestChangedInputCreatesNewState prepares a recipe, changes a significant
// input (the seed content), prepares again in the same store, and requires a
// new state to be recorded and the new data to be present.
func TestChangedInputCreatesNewState(t *testing.T) {
	requireDocker(t)

	workspace := writeWorkspace(t, map[string]string{"db/seed.js": seedV1})
	root := scenarioRoot(t)
	env := scenarioEnv(t, root)

	prepareMongo(t, env, workspace, "db/seed.js")
	lsFirst := lsJSON(t, env, workspace, "-s")
	idsFirst := stateIDs(lsFirst.States)
	if len(idsFirst) != 1 {
		t.Fatalf("expected one state after first prepare, got %v", idsFirst)
	}
	instFirst := lsJSON(t, env, workspace, "-i").Instances
	dumpFirst := dumpData(t, env, workspace, instFirst[0].InstanceID)
	if strings.Contains(dumpFirst, "carol") {
		t.Fatalf("first recipe already contained the added document: %s", dumpFirst)
	}

	if err := os.WriteFile(filepath.Join(workspace, "db", "seed.js"), []byte(seedV2), 0o644); err != nil {
		t.Fatalf("update recipe: %v", err)
	}
	prepareMongo(t, env, workspace, "db/seed.js")

	lsSecond := lsJSON(t, env, workspace, "-s")
	idsSecond := stateIDs(lsSecond.States)
	if len(idsSecond) != 2 {
		t.Fatalf("expected the original and a new state after input change, got %v", idsSecond)
	}
	changedIDs := 0
	for _, id := range idsSecond {
		if !containsString(idsFirst, id) {
			changedIDs++
		}
	}
	if changedIDs != 1 {
		t.Fatalf("changed input did not produce exactly one new state:\nfirst: %v\nsecond: %v", idsFirst, idsSecond)
	}

	instSecond := lsJSON(t, env, workspace, "-i").Instances
	if len(instSecond) != 2 {
		t.Fatalf("expected two instances after input change, got %d", len(instSecond))
	}
	dumpSecond := dumpData(t, env, workspace, instSecond[len(instSecond)-1].InstanceID)
	if !strings.Contains(dumpSecond, "carol") {
		t.Fatalf("second recipe data lacks the added document: %s", dumpSecond)
	}

	t.Cleanup(func() {
		cleanupStates(t, env, workspace, lsSecond.States)
	})
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
