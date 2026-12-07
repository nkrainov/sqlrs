package mongotests

import "testing"

// TestNondeterministicInputs demonstrates typical nondeterministic recipe
// cases. A recipe that omits explicit values for ObjectId and timestamps
// produces different instance data on replay. The same recipe with explicit
// values replays to identical data, showing that explicit values restore
// reproducibility.
func TestNondeterministicInputs(t *testing.T) {
	requireDocker(t)

	nondetWorkspace := writeWorkspace(t, map[string]string{"db/seed.js": seedNondeterministic})
	nondetA := scenarioRoot(t)
	nondetB := scenarioRoot(t)
	envA := scenarioEnv(t, nondetA)
	envB := scenarioEnv(t, nondetB)

	prepareMongo(t, envA, nondetWorkspace, "db/seed.js")
	prepareMongo(t, envB, nondetWorkspace, "db/seed.js")

	instA := lsJSON(t, envA, nondetWorkspace, "-i").Instances
	instB := lsJSON(t, envB, nondetWorkspace, "-i").Instances
	dumpA := dumpData(t, envA, nondetWorkspace, instA[0].InstanceID)
	dumpB := dumpData(t, envB, nondetWorkspace, instB[0].InstanceID)
	if dumpA == dumpB {
		t.Fatalf("nondeterministic recipe unexpectedly produced identical data: %s", dumpA)
	}

	lsA := lsJSON(t, envA, nondetWorkspace, "-s")
	lsB := lsJSON(t, envB, nondetWorkspace, "-s")
	t.Cleanup(func() {
		cleanupStates(t, envA, nondetWorkspace, lsA.States)
		cleanupStates(t, envB, nondetWorkspace, lsB.States)
	})

	detWorkspace := writeWorkspace(t, map[string]string{"db/seed.js": seedDeterministic})
	detA := scenarioRoot(t)
	detB := scenarioRoot(t)
	envDetA := scenarioEnv(t, detA)
	envDetB := scenarioEnv(t, detB)

	prepareMongo(t, envDetA, detWorkspace, "db/seed.js")
	prepareMongo(t, envDetB, detWorkspace, "db/seed.js")

	instDetA := lsJSON(t, envDetA, detWorkspace, "-i").Instances
	instDetB := lsJSON(t, envDetB, detWorkspace, "-i").Instances
	dumpDetA := dumpData(t, envDetA, detWorkspace, instDetA[0].InstanceID)
	dumpDetB := dumpData(t, envDetB, detWorkspace, instDetB[0].InstanceID)
	if dumpDetA != dumpDetB {
		t.Fatalf("deterministic recipe produced differing data:\nA: %s\nB: %s", dumpDetA, dumpDetB)
	}

	lsDetA := lsJSON(t, envDetA, detWorkspace, "-s")
	lsDetB := lsJSON(t, envDetB, detWorkspace, "-s")
	t.Cleanup(func() {
		cleanupStates(t, envDetA, detWorkspace, lsDetA.States)
		cleanupStates(t, envDetB, detWorkspace, lsDetB.States)
	})
}
