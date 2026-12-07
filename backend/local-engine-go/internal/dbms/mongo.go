package dbms

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/sqlrs/engine-local/internal/managedidentity"

	"github.com/sqlrs/engine-local/internal/runtime"
)

// MongoConnector implements the snapshot pause/resume contract for mongod
// instances
type MongoConnector struct {
	Runtime  runtime.Runtime
	logLevel func() string
}

type MongoOption func(*MongoConnector)

func WithMongoLogLevel(fn func() string) MongoOption {
	return func(connector *MongoConnector) {
		connector.logLevel = fn
	}
}

func NewMongoConnector(rt runtime.Runtime, opts ...MongoOption) *MongoConnector {
	connector := &MongoConnector{Runtime: rt}
	for _, opt := range opts {
		if opt != nil {
			opt(connector)
		}
	}
	return connector
}

func (c *MongoConnector) PrepareSnapshot(ctx context.Context, instance runtime.Instance) error {
	if c == nil || c.Runtime == nil {
		return fmt.Errorf("runtime is required")
	}
	if c.logInfoEnabled() {
		log.Printf("mongod shutdown start instance=%s", instance.ID)
	}
	shutdownArgs := []string{"mongod", "--dbpath", runtime.MongoDataDirRoot, "--shutdown"}
	managed := instance.Binding != (managedidentity.RuntimeBinding{})
	if managed && instance.Binding.Validate() != nil {
		return fmt.Errorf("mongo snapshot requires a valid managed instance binding")
	}
	if managed {
		shutdownArgs = append(shutdownArgs, "--unixSocketPrefix", "/tmp/sqlrs")
	}
	output, err := c.Runtime.Exec(ctx, instance.ID, runtime.ExecRequest{
		User: runtime.MongoUser,
		Args: shutdownArgs,
	})
	if c.logInfoEnabled() {
		log.Printf("mongod shutdown result instance=%s err=%v output=%q", instance.ID, err, strings.TrimSpace(output))
	}
	if err == nil {
		if verifyErr := c.verifyStopped(ctx, instance); verifyErr != nil {
			if c.logInfoEnabled() {
				log.Printf("mongod shutdown verify failed instance=%s err=%v", instance.ID, verifyErr)
			}
			return verifyErr
		}
		if chmodErr := c.relaxHostSnapshotAccess(ctx, instance); chmodErr != nil {
			return chmodErr
		}
	}
	return err
}

func (c *MongoConnector) ResumeSnapshot(ctx context.Context, instance runtime.Instance) error {
	if c == nil || c.Runtime == nil {
		return fmt.Errorf("runtime is required")
	}
	if c.logInfoEnabled() {
		log.Printf("mongod start start instance=%s", instance.ID)
	}
	managed := instance.Binding != (managedidentity.RuntimeBinding{})
	if managed && instance.Binding.Validate() != nil {
		return fmt.Errorf("mongo snapshot requires a valid managed instance binding")
	}
	var authArgs []string
	if managed {
		if _, err := c.Runtime.Exec(ctx, instance.ID, runtime.ExecRequest{
			Args: []string{"sh", "-c", "mkdir -p /tmp/sqlrs && chown " + runtime.MongoUser + ":" + runtime.MongoUser + " /tmp/sqlrs && chmod 700 /tmp/sqlrs"},
		}); err != nil {
			return err
		}
		authArgs = []string{"--auth", "--unixSocketPrefix", "/tmp/sqlrs"}
	}
	output, err := c.Runtime.Exec(ctx, instance.ID, runtime.ExecRequest{
		User: runtime.MongoUser,
		Args: append([]string{
			"mongod",
			"--dbpath", runtime.MongoDataDirRoot,
			"--bind_ip_all",
			"--port", strconv.Itoa(runtime.MongoPort),
			"--logpath", runtime.MongoDataDirRoot + "/.sqlrs-mongod.log",
		}, append(authArgs, "--fork")...),
	})
	if c.logInfoEnabled() {
		log.Printf("mongod start result instance=%s err=%v output=%q", instance.ID, err, strings.TrimSpace(output))
	}
	if err == nil && managed {
		return c.waitForPing(ctx, instance.ID)
	}
	return err
}

func (c *MongoConnector) waitForPing(ctx context.Context, id string) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		out, err := c.Runtime.Exec(ctx, id, runtime.ExecRequest{
			User: runtime.MongoUser,
			Args: []string{"mongosh", "--quiet", "--eval", "db.adminCommand({ping:1}).ok", "mongodb://127.0.0.1:" + strconv.Itoa(runtime.MongoPort) + "/admin"},
		})
		if err == nil && strings.TrimSpace(out) == "1" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("mongo readiness timed out")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (c *MongoConnector) relaxHostSnapshotAccess(ctx context.Context, instance runtime.Instance) error {
	_, err := c.Runtime.Exec(ctx, instance.ID, runtime.ExecRequest{
		User: runtime.MongoUser,
		Args: []string{"chmod", "-R", "a+rwX", runtime.MongoDataDirRoot},
	})
	if err != nil {
		return fmt.Errorf("cannot relax mongo data permissions: %w", err)
	}
	return nil
}

func (c *MongoConnector) verifyStopped(ctx context.Context, instance runtime.Instance) error {
	output, err := c.Runtime.Exec(ctx, instance.ID, runtime.ExecRequest{
		Args: []string{"sh", "-c", "[ ! -s " + runtime.MongoDataDirRoot + "/mongod.lock ]"},
	})
	if err == nil {
		return nil
	}
	msg := strings.TrimSpace(output)
	if msg == "" {
		msg = err.Error()
	}
	return fmt.Errorf("cannot verify mongod stopped: %s", msg)
}

func (c *MongoConnector) logInfoEnabled() bool {
	level := "debug"
	if c != nil && c.logLevel != nil {
		value := strings.TrimSpace(strings.ToLower(c.logLevel()))
		if value != "" {
			level = value
		}
	}
	switch level {
	case "debug", "info":
		return true
	default:
		return false
	}
}
