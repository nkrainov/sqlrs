package runtime

import (
	"strings"
)

type Engine string

const (
	EnginePostgres Engine = "postgres"
	EngineMongo    Engine = "mongo"
)

const (
	MongoDataDirRoot = "/data/db"
	MongoPort        = 27017
	MongoUser        = "mongodb"

	PostgresUser = "postgres"
)

func EngineFromImageID(imageID string) Engine {
	repo := imageRepository(imageID)
	if repo == "" {
		return EnginePostgres
	}
	base := repo
	if idx := strings.LastIndex(base, "/"); idx >= 0 && idx < len(base)-1 {
		base = base[idx+1:]
	}
	if strings.EqualFold(base, "mongo") {
		return EngineMongo
	}
	return EnginePostgres
}

// imageRepository strips the tag and digest from an image reference.
// "mongo:9.0" -> "mongo", "repo/postgres:15" -> "repo/postgres",
// "postgres@sha256:..." -> "postgres", "localhost:5000/mongo" keeps the port.
func imageRepository(imageID string) string {
	value := strings.TrimSpace(imageID)
	if value == "" {
		return ""
	}
	if idx := strings.Index(value, "@"); idx >= 0 {
		value = value[:idx]
	}
	if idx := strings.LastIndex(value, ":"); idx >= 0 && !strings.Contains(value[idx:], "/") {
		value = value[:idx]
	}
	return value
}

// ExecUserForInstance returns the container unix user that engine-owned
// commands (database client, lifecycle helpers) must run as.
func ExecUserForInstance(instance Instance) string {
	if EngineFromImageID(instance.ImageID) == EngineMongo {
		return MongoUser
	}
	return PostgresUser
}
