package mongotests

import "testing"

// TestReuseHitsCache prepares the same recipe twice in one store and
// requires the second prepare to reuse the recorded state instead of
// executing again: the state set must not grow, the recorded state must be
// used again, and the resulting instance data must stay identical.
func TestReuseHitsCache(t *testing.T) {
	requireDocker(t)

	workspace := writeWorkspace(t, map[string]string{"db/seed.js": seedV1})
	root := scenarioRoot(t)
	env := scenarioEnv(t, root)

	prepareMongo(t, env, workspace, "db/seed.js")
	lsFirst := lsJSON(t, env, workspace, "-s")
	idsFirst := stateIDs(lsFirst.States)
	if len(idsFirst) != 1 {
		t.Fatalf("expected exactly one recorded state after first prepare, got %v", idsFirst)
	}
	instFirst := lsJSON(t, env, workspace, "-i").Instances
	if len(instFirst) != 1 {
		t.Fatalf("expected exactly one instance after first prepare, got %d", len(instFirst))
	}
	originalID := instFirst[0].InstanceID

	prepareMongo(t, env, workspace, "db/seed.js")
	lsSecond := lsJSON(t, env, workspace, "-s")
	idsSecond := stateIDs(lsSecond.States)
	if !equalStringSlices(idsFirst, idsSecond) {
		t.Fatalf("second prepare created additional states:\nfirst: %v\nsecond: %v", idsFirst, idsSecond)
	}

	useCountFirst := useCountOf(lsFirst.States, idsFirst[0])
	useCountSecond := useCountOf(lsSecond.States, idsSecond[0])
	if useCountSecond <= useCountFirst {
		t.Fatalf("state use count did not grow on reuse: first=%d second=%d", useCountFirst, useCountSecond)
	}

	instSecond := lsJSON(t, env, workspace, "-i").Instances
	firstIDs := make(map[string]struct{}, len(instFirst))
	for _, inst := range instFirst {
		firstIDs[inst.InstanceID] = struct{}{}
	}
	var newIDs []string
	for _, inst := range instSecond {
		if _, seen := firstIDs[inst.InstanceID]; !seen {
			newIDs = append(newIDs, inst.InstanceID)
		}
	}
	if len(newIDs) != 1 {
		t.Fatalf("expected exactly one new instance after reuse, got %v", newIDs)
	}
	dumpOriginal := dumpData(t, env, workspace, originalID)
	dumpReused := dumpData(t, env, workspace, newIDs[0])
	if dumpOriginal != dumpReused {
		t.Fatalf("reused instance state differs from original:\noriginal: %s\nreused: %s", dumpOriginal, dumpReused)
	}

	t.Cleanup(func() {
		cleanupStates(t, env, workspace, lsSecond.States)
	})
}

func useCountOf(states []stateEntry, stateID string) int64 {
	for _, state := range states {
		if state.StateID == stateID {
			if state.UseCount == nil {
				return 0
			}
			return *state.UseCount
		}
	}
	return 0
}
