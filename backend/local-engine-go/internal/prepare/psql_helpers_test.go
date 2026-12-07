package prepare

import "testing"

func psqlOutputStateID(t *testing.T, mgr *PrepareService, prepared preparedRequest, input TaskInput) string {
	t.Helper()
	digest, err := computeCommandContentDigest(prepared.commandInputs, prepared.commandWorkDir)
	if err != nil {
		t.Fatalf("computeCommandContentDigest: %v", err)
	}
	taskHash := commandTaskHash(prepared.request.PrepareKind, digest.hash, mgr.version)
	outputID, _ := mgr.computeOutputStateID(input.Kind, input.ID, taskHash)
	return outputID
}

func psqlOutputStateIDForStep(t *testing.T, mgr *PrepareService, prepared preparedRequest, input TaskInput, taskID string) string {
	t.Helper()
	step, err := commandStepForTask(prepared.commandSteps, taskID)
	if err != nil {
		t.Fatalf("commandStepForTask: %v", err)
	}
	digest, err := computeCommandContentDigest(step.inputs, prepared.commandWorkDir)
	if err != nil {
		t.Fatalf("computeCommandContentDigest: %v", err)
	}
	taskHash := commandTaskHash(prepared.request.PrepareKind, digest.hash, mgr.version)
	outputID, _ := mgr.computeOutputStateID(input.Kind, input.ID, taskHash)
	return outputID
}
