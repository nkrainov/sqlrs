package runtime

import "testing"

func TestEngineFromImageID(t *testing.T) {
	cases := map[string]Engine{
		"mongo":                           EngineMongo,
		"mongo:9.0":                       EngineMongo,
		"library/mongo:9.0":               EngineMongo,
		"docker.io/library/mongo@sha256:": EngineMongo,
		"localhost:5000/mongo:9.0":        EngineMongo,
		"":                                EnginePostgres,
		"postgres:17":                     EnginePostgres,
		"repo/postgres:15":                EnginePostgres,
		"postgres@sha256:abc":             EnginePostgres,
		"image-1":                         EnginePostgres,
		"my-mongo-custom:1":               EnginePostgres,
	}
	for image, want := range cases {
		if got := EngineFromImageID(image); got != want {
			t.Fatalf("EngineFromImageID(%q) = %q, want %q", image, got, want)
		}
	}
}

func TestExecUserForInstance(t *testing.T) {
	if got := ExecUserForInstance(Instance{ImageID: "mongo:9.0"}); got != MongoUser {
		t.Fatalf("expected mongodb user, got %q", got)
	}
	if got := ExecUserForInstance(Instance{ImageID: "postgres:17"}); got != "postgres" {
		t.Fatalf("expected postgres user, got %q", got)
	}
	if got := ExecUserForInstance(Instance{}); got != "postgres" {
		t.Fatalf("expected default postgres user, got %q", got)
	}
}
