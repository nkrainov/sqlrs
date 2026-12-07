//go:build managedintegration

package dbms

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os/exec"

	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sqlrs/engine-local/internal/managedidentity"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestManagedNativeMongo9(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	run := func(args ...string) string {
		t.Helper()
		output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("fixture Docker command %s failed: %s", args[0], strings.TrimSpace(string(output)))
		}
		return strings.TrimSpace(string(output))
	}
	image := run("image", "inspect", "mongo:9.0", "--format", "{{index .RepoDigests 0}}")
	if !strings.HasPrefix(image, "mongo@sha256:") {
		t.Fatal("official immutable mongo image required")
	}
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		t.Fatal("fixture entropy unavailable")
	}
	suffix := hex.EncodeToString(entropy[:])
	identity := managedidentity.ManagedIdentity{LineageRef: "lineage_" + suffix, EngineKind: managedidentity.EngineMongo, PolicyVersion: managedidentity.PolicyVersion, Username: "sqlrs_admin_" + suffix}
	password := strings.Repeat("ab", 32)

	name := "sqlrs-mongo-proof-test-" + suffix
	run("run", "--detach", "--rm", "--name", name, "--publish", "127.0.0.1::27017", image, "sleep", "infinity")
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 15*time.Second)
		defer done()
		_, _ = exec.CommandContext(cleanup, "docker", "rm", "-f", name).CombinedOutput()
	})

	step := func(label string, args ...string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", append([]string{"exec", "-e", "HOME=/tmp", name}, args...)...).CombinedOutput()
		if err != nil {
			t.Logf("step %s exited nonzero: %v: %s", label, err, strings.TrimSpace(string(out)))
		} else {
			t.Logf("step %s ok: %s", label, strings.TrimSpace(string(out)))
		}
	}
	step("mongod fork", "gosu", "mongodb", "mongod", "--dbpath", "/data/db", "--bind_ip_all", "--port", "27017", "--auth", "--logpath", "/data/db/.sqlrs-mongod.log", "--fork")
	step("create user", "gosu", "mongodb", "mongosh", "--quiet", "mongodb://127.0.0.1:27017/admin",
		"--eval", "db.getSiblingDB('admin').createUser({user: '"+identity.Username+"', pwd: '"+password+"', roles: [{role: 'root', db: 'admin'}]})")
	step("unauth listDatabases", "gosu", "mongodb", "mongosh", "--quiet", "mongodb://127.0.0.1:27017/admin", "--eval", "db.adminCommand({listDatabases:1}).ok")
	step("auth ping", "gosu", "mongodb", "mongosh", "--quiet", "mongodb://"+identity.Username+":"+password+"@127.0.0.1:27017/admin?authSource=admin", "--eval", "db.adminCommand({ping:1}).ok")

	portStr := run("port", name, "27017/tcp")
	var port int
	for _, line := range strings.Split(portStr, "\n") {
		idx := strings.LastIndex(strings.TrimSpace(line), ":")
		if idx < 0 {
			continue
		}
		if parsed, err := strconv.Atoi(strings.TrimSpace(line[idx+1:])); err == nil {
			port = parsed
			break
		}
	}
	if port == 0 {
		t.Fatalf("no published 27017 port in %q", portStr)
	}
	binding := managedidentity.RuntimeBinding{
		RuntimeRef:       name,
		PhysicalIdentity: "physical_" + suffix,
		IdentityBinding:  managedidentity.IdentityBinding{ManagedIdentity: identity, IdentityDigest: identity.Digest()},
	}
	request := ManagedMongoConnection{Binding: binding, Host: "127.0.0.1", Port: uint16(port), Password: password}
	proof, verifyErr := VerifyManagedAccessMongo(ctx, request)
	t.Logf("VerifyManagedAccessMongo err=%v proof=%+v", verifyErr, proof)
	if verifyErr != nil {
		t.Fatalf("managed mongo access verification failed: %v", verifyErr)
	}
	if proof.Binding != binding {
		t.Fatal("proof binding mismatch")
	}
	
	empty := request
	empty.Password = ""
	credential, credErr := managedMongoCredential(empty, nil)
	if credErr == nil {
		credential.Password = ""
		credential.PasswordSet = true
		client, err := mongo.Connect(
			options.Client().
				ApplyURI("mongodb://127.0.0.1:27017/?authSource=admin").
				SetHosts([]string{mongoHost(request)}).
				SetAuth(*credential).
				SetConnectTimeout(3 * time.Second).
				SetServerSelectionTimeout(3 * time.Second),
		)
		if err == nil {
			cmdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			cmdErr := client.Database("admin").RunCommand(cmdCtx, bson.D{{Key: "listDatabases", Value: 1}}).Err()
			_ = client.Disconnect(cmdCtx)
			cancel()
			if cmdErr == nil {
				t.Fatal("empty password authenticated; server does not gate the store")
			}
		}
	}
}
