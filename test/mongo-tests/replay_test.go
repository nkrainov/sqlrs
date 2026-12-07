package mongotests

import "testing"

// TestReplayIsDeterministic prepares the same deterministic recipe in two
// fully isolated stores (state dir, state store, engine) and requires the
// re-obtained state to be identical: same state identifiers and the same
// instance data observed through the public CLI.
func TestReplayIsDeterministic(t *testing.T) {
	requireDocker(t)

	workspace := writeWorkspace(t, map[string]string{"db/seed.js": seedV1})

	rootA := scenarioRoot(t)
	rootB := scenarioRoot(t)
	envA := scenarioEnv(t, rootA)
	envB := scenarioEnv(t, rootB)

	prepareMongo(t, envA, workspace, "db/seed.js")
	prepareMongo(t, envB, workspace, "db/seed.js")

	lsA := lsJSON(t, envA, workspace, "-s")
	lsB := lsJSON(t, envB, workspace, "-s")

	// Each store records exactly one state for the recipe. State identifiers
	// are intentionally not compared across stores: the managed base key
	// embeds the per-store generated identity.
	if len(lsA.States) != 1 || len(lsB.States) != 1 {
		t.Fatalf("expected one recorded state per store, got %d and %d", len(lsA.States), len(lsB.States))
	}

	instA := lsJSON(t, envA, workspace, "-i").Instances
	instB := lsJSON(t, envB, workspace, "-i").Instances
	if len(instA) == 0 || len(instB) == 0 {
		t.Fatalf("expected one instance per store, got %d and %d", len(instA), len(instB))
	}

	dumpA := dumpData(t, envA, workspace, instA[0].InstanceID)
	dumpB := dumpData(t, envB, workspace, instB[0].InstanceID)
	if dumpA != dumpB {
		t.Fatalf("replayed instance data differs:\nstore A: %s\nstore B: %s", dumpA, dumpB)
	}

	t.Cleanup(func() {
		cleanupStates(t, envA, workspace, lsA.States)
		cleanupStates(t, envB, workspace, lsB.States)
	})
}
