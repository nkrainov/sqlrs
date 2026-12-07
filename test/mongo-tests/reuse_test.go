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

	instFirst := lsJSON(t, env, workspace, "-i").Instances
	instSecond := lsJSON(t, env, workspace, "-i").Instances
	if len(instSecond) < 2 {
		t.Fatalf("expected two instances after repeated prepare, got %d", len(instSecond))
	}
	dumpFirst := dumpData(t, env, workspace, instFirst[0].InstanceID)
	dumpSecond := dumpData(t, env, workspace, instSecond[len(instSecond)-1].InstanceID)
	if dumpFirst != dumpSecond {
		t.Fatalf("reused instance data differs from original:\nfirst: %s\nsecond: %s", dumpFirst, dumpSecond)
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
