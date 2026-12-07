package discover

import (
	"testing"

	"github.com/sqlrs/cli/internal/alias"
)

func TestScoreMongoProposals(t *testing.T) {
	seed := scorePrepareMongo(fileRecord{Ext: ".js", LowerPath: "db/seed.js", Content: "db.users.insertmany([{}])"})
	if seed.Score <= 0 || seed.Class != alias.ClassPrepare || seed.Kind != "mongo" {
		t.Fatalf("unexpected seed proposal %+v", seed)
	}
	query := scoreRunMongosh(fileRecord{Ext: ".js", LowerPath: "scripts/smoke.js", Content: "db.users.find({})"})
	if query.Score <= 0 || query.Class != alias.ClassRun || query.Kind != "mongosh" {
		t.Fatalf("unexpected run proposal %+v", query)
	}
	plain := fileRecord{Ext: ".js", LowerPath: "src/app.js", Content: "console.log(1)"}
	if scorePrepareMongo(plain).Score != 0 || scoreRunMongosh(plain).Score != 0 {
		t.Fatalf("generic js must not be proposed")
	}
	if scorePrepareMongo(fileRecord{Ext: ".sql", LowerPath: "seed.sql", Content: "insert into"}).Kind != "mongo" || scorePrepareMongo(fileRecord{Ext: ".sql"}).Score != 0 {
		t.Fatalf("non-js files must not score for mongo")
	}
}

func TestProposeCandidatePrefersMongoPrepareForSeeds(t *testing.T) {
	proposal, ok := proposeCandidate(fileRecord{Ext: ".js", LowerPath: "db/seed.js", Content: "db.users.insertone({})"})
	if !ok || proposal.Kind != "mongo" || proposal.Class != alias.ClassPrepare {
		t.Fatalf("unexpected best proposal %+v ok=%v", proposal, ok)
	}
}

func TestBuildCreateCommandMongo(t *testing.T) {
	if got := buildCreateCommand("ref", alias.ClassPrepare, "mongo", "db/seed.js"); got != "sqlrs alias create ref prepare:mongo -- db/seed.js" {
		t.Fatalf("unexpected prepare command %q", got)
	}
	if got := buildCreateCommand("ref", alias.ClassRun, "mongosh", "q.js"); got != "sqlrs alias create ref run:mongosh -- q.js" {
		t.Fatalf("unexpected run command %q", got)
	}
}

func TestIsSupportedDiscoverExtensionIncludesJs(t *testing.T) {
	if !isSupportedDiscoverExtension(".JS") {
		t.Fatalf("expected .js to be discoverable")
	}
	if isLiquibaseCandidateExtension(".js") {
		t.Fatalf(".js must not be a liquibase candidate")
	}
}
