package queue

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

// TestMainPathInstallationLineageUpgrade covers stores of the previous engine
// generation: prepare_jobs already matches the current target while the
// lineage table still holds the released single-engine shape. Classify must
// report "lineage-upgrade" (not an error), the startup install must migrate
// the table in one transaction, and lineage rows must survive it.
func TestMainPathInstallationLineageUpgrade(t *testing.T) {
	baseline, err := os.ReadFile(filepath.Join("..", "..", "managedstore", "testdata", "issue89-released.sql"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(string(baseline)); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Replay the previous engine generation upgrade: the released→current
	// bridge converts prepare_jobs and leaves the lineage table untouched.
	if _, err := db.Exec("PRAGMA foreign_keys=OFF"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := loadMainPathArtifact(ctx)
	if err != nil {
		t.Fatal(err)
	}
	actual, err := readMainPathCatalog(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	if err := bridgeMainPathJobs(ctx, tx, actual, artifact); err != nil {
		t.Fatal(err)
	}
	// The old upgrade also created every catalog object missing from the
	// released baseline and installed the ownership markers.
	actual, err = readMainPathCatalog(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range artifact.Objects {
		if _, found := actual[o.Name]; found {
			continue
		}
		if _, err := tx.ExecContext(ctx, mainPathStatement(o)); err != nil {
			t.Fatal(err)
		}
	}
	for _, marker := range artifact.Markers {
		if _, err := tx.ExecContext(ctx, marker.SQL); err != nil {
			t.Fatal(err)
		}
	}
	var domain string
	if err := tx.QueryRowContext(ctx, "SELECT domain_ref FROM managed_store_format").Scan(&domain); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO managed_base_lineages (domain_ref,lineage_ref,engine_kind,image_digest,init_spec_digest,policy_version,username,identity_digest,created_at) VALUES ('"+domain+"','lineage_test','postgres','sha256:"+repeat("a", 64)+"','"+repeat("b", 64)+"','postgres-managed-identity.v1','sqlrs_admin_"+repeat("0", 32)+"','"+repeat("c", 64)+"','2026-11-29T00:00:00Z')"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	mode, err := func() (string, error) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return "", err
		}
		defer tx.Rollback()
		return ClassifyLiquibaseMainPathSchema(ctx, tx)
	}()
	if err != nil {
		t.Fatalf("classify prior-current: %v", err)
	}
	if mode != "lineage-upgrade" {
		t.Fatalf("classify = %q, want lineage-upgrade", mode)
	}

	if _, err := db.Exec("PRAGMA foreign_keys=OFF"); err != nil {
		t.Fatal(err)
	}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := InstallLiquibaseMainPathSchema(ctx, tx); err != nil {
		t.Fatalf("install lineage-upgrade: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var rows int
	var engine string
	if err := db.QueryRow("SELECT count(*), engine_kind FROM managed_base_lineages GROUP BY engine_kind").Scan(&rows, &engine); err != nil {
		t.Fatalf("lineage rows after migration: %v", err)
	}
	if rows != 1 || engine != "postgres" {
		t.Fatalf("lineage rows lost: count=%d engine=%s", rows, engine)
	}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	mode, err = ClassifyLiquibaseMainPathSchema(ctx, tx)
	if err != nil || mode != "current" {
		t.Fatalf("classify after migration = %q err=%v, want current", mode, err)
	}
}

func repeat(s string, n int) string {
	out := make([]byte, 0, len(s)*n)
	for i := 0; i < n; i++ {
		out = append(out, s...)
	}
	return string(out)
}
