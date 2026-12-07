package prepare

import (
	"context"
	"strings"

	"github.com/sqlrs/engine-local/internal/managedidentity"
	"github.com/sqlrs/engine-local/internal/prepare/queue"
	"github.com/sqlrs/engine-local/internal/runtime"
	"github.com/sqlrs/engine-local/internal/statefs"
	"github.com/sqlrs/engine-local/internal/store"
)

func managedEngineKind(image string) string {
	if runtime.EngineFromImageID(image) == runtime.EngineMongo {
		return managedidentity.EngineMongo
	}
	return managedidentity.EnginePostgres
}

// managedImageDigest uses the immutable image component shared by the lineage
// selector and cache validation. Repository spelling is not part of identity;
// see managed-database-identity-internals.md, atomicity, cache and recovery.
// The identity owner validates the resulting digest before binding a request.
func managedImageDigest(image string) string {
	if at := strings.LastIndexByte(image, '@'); at >= 0 {
		return image[at+1:]
	}
	return image
}

// bindManagedRequest selects metadata before hashing/publication and restores a
// queued job by exact reference without a reservation fallback. The owner is a
// required dependency of this managed path; startup wiring remains coordinated
// with runtime/access cutover. See managed-database-identity-internals.md.
func (m *PrepareService) bindManagedRequest(ctx context.Context, prepared *preparedRequest, job *queue.JobRecord) error {
	if m.identity == nil || prepared == nil {
		return managedidentity.ErrUnavailable
	}
	engine := managedEngineKind(prepared.effectiveImageID())
	image := managedImageDigest(prepared.effectiveImageID())
	var selected managedidentity.BaseSelection
	var err error
	if job != nil {
		selected, err = m.identity.RestoreStoredFor(ctx, engine, image, job.LineageRef, job.IdentityDigest)
	} else if prepared.managed.IdentityDigest != "" {
		selected, err = m.identity.RestoreBaseFor(ctx, engine, image, prepared.managed.IdentityBinding)
	} else {
		selected, err = m.identity.ResolveBaseFor(ctx, engine, image)
	}
	if err != nil {
		return err
	}
	prepared.managed = selected
	return nil
}

// isManagedStateCached checks identity as well as key existence. Corrupt cache
// metadata is an error; it cannot be treated as a miss and silently overwritten.
func (m *PrepareService) isManagedStateCached(stateID string, prepared preparedRequest) (bool, error) {
	if m.identity == nil {
		return m.isStateCached(stateID)
	}
	entry, found, err := m.loadManagedState(context.Background(), stateID, prepared)
	if err == nil && found && prepared.liquibaseFingerprint != "" {
		q, ok := m.queue.(interface {
			GetLiquibaseStateExecution(context.Context, string) (string, bool, error)
		})
		if !ok {
			return false, queue.ErrLiquibaseBinding
		}
		fingerprint, bound, readErr := q.GetLiquibaseStateExecution(context.Background(), stateID)
		if readErr != nil {
			return false, readErr
		}
		if !bound || fingerprint != prepared.liquibaseFingerprint {
			return false, queue.ErrLiquibaseBinding
		}
		paths, pathErr := resolveStatePaths(m.stateStoreRoot, entry.ImageID, stateID, m.statefs)
		if pathErr != nil {
			return false, pathErr
		}
		if markerErr := statefs.VerifyPublishedMarker(paths.stateDir, snapshotKind(m.statefs)); markerErr != nil {
			return false, markerErr
		}
	}
	return found, err
}

// loadManagedState returns validated cache provenance, including the original
// image reference needed to locate an existing snapshot. Digest aliases must
// reuse that location without moving or relabelling persisted state metadata.
func (m *PrepareService) loadManagedState(ctx context.Context, stateID string, prepared preparedRequest) (store.StateEntry, bool, error) {
	if prepared.managed.Validate() != nil {
		return store.StateEntry{}, false, managedidentity.ErrInvalid
	}
	entry, found, err := m.store.GetState(ctx, stateID)
	if err != nil || !found {
		return store.StateEntry{}, false, err
	}
	if entry.LineageRef != prepared.managed.LineageRef || entry.IdentityDigest != prepared.managed.IdentityDigest || managedImageDigest(entry.ImageID) != managedImageDigest(prepared.effectiveImageID()) {
		return store.StateEntry{}, false, managedidentity.ErrInvalid
	}
	if m.access != nil {
		if err := m.access.CheckSeal(ctx, stateID, prepared.managed.IdentityBinding); err != nil {
			return store.StateEntry{}, false, err
		}
	}
	return entry, true, nil
}

// validateManagedTasks rejects corrupted recovery metadata before cache access or
// replanning can turn it into a different lineage. Each persisted hash must link
// from the selected base through the complete state chain (identity internals).
func (m *PrepareService) validateManagedTasks(prepared preparedRequest, tasks []queue.TaskRecord) error {
	if m.identity == nil {
		return nil
	}
	if prepared.managed.Validate() != nil || prepared.managed.Key == "" {
		return managedidentity.ErrInvalid
	}
	kind, input := "image", prepared.managed.Key
	count := 0
	for _, task := range tasks {
		if task.Type == "resolve_image" && valueOrEmpty(task.ResolvedImageID) != prepared.effectiveImageID() {
			return managedidentity.ErrInvalid
		}
		if task.Type != "state_execute" {
			continue
		}
		if valueOrEmpty(task.InputKind) != kind || valueOrEmpty(task.InputID) != input || valueOrEmpty(task.TaskHash) == "" {
			return managedidentity.ErrInvalid
		}
		output, err := m.computeOutputStateID(kind, input, valueOrEmpty(task.TaskHash))
		if err != nil || output != valueOrEmpty(task.OutputStateID) {
			return managedidentity.ErrInvalid
		}
		kind, input = "state", output
		count++
	}
	if count == 0 {
		return managedidentity.ErrInvalid
	}
	return nil
}
