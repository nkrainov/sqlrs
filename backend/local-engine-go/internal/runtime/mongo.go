package runtime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func (r *DockerRuntime) startMongo(ctx context.Context, req StartRequest) (Instance, error) {
	if err := r.ensureMongoDataDirOwner(ctx, req.ImageID, req.DataDir); err != nil {
		return Instance{}, err
	}
	args := []string{
		"run", "-d", "--rm",
		"-p", strconv.Itoa(MongoPort),
		"-v", dockerBindSpec(req.DataDir, MongoDataDirRoot, false),
	}
	for _, mount := range req.Mounts {
		if strings.TrimSpace(mount.HostPath) == "" || strings.TrimSpace(mount.ContainerPath) == "" {
			continue
		}
		args = append(args, "-v", dockerBindSpec(mount.HostPath, mount.ContainerPath, mount.ReadOnly))
	}
	if strings.TrimSpace(req.Name) != "" {
		args = append(args, "--name", req.Name)
	}
	args = append(args, req.ImageID, "sleep", "infinity")
	out, err := r.run(ctx, args, nil)
	if err != nil {
		if isDockerUnavailable(err) {
			return Instance{}, fmt.Errorf("docker is not running: %w", err)
		}
		return Instance{}, fmt.Errorf("docker run failed: %w", err)
	}
	containerID := strings.TrimSpace(out)
	if containerID == "" {
		return Instance{}, fmt.Errorf("docker run returned empty container id")
	}
	r.containerEngines.Store(containerID, EngineMongo)

	ready, err := r.mongoDataReadyInContainer(ctx, containerID)
	if err != nil {
		_ = r.Stop(ctx, containerID)
		return Instance{}, err
	}
	if !ready && !req.AllowInitdb {
		_ = r.Stop(ctx, containerID)
		return Instance{}, fmt.Errorf("mongo data directory is not initialized (missing WiredTiger.wt)")
	}
	if err := r.startMongod(ctx, containerID); err != nil {
		_ = r.Stop(ctx, containerID)
		return Instance{}, err
	}
	if err := r.waitForMongoReady(ctx, containerID, 30*time.Second); err != nil {
		_ = r.Stop(ctx, containerID)
		return Instance{}, err
	}
	portOut, err := r.run(ctx, []string{"port", containerID, "27017/tcp"}, nil)
	if err != nil {
		_ = r.Stop(ctx, containerID)
		return Instance{}, fmt.Errorf("docker port failed: %w", err)
	}
	port, err := parseHostPort(portOut)
	if err != nil {
		_ = r.Stop(ctx, containerID)
		return Instance{}, err
	}
	return Instance{
		ID:      containerID,
		Host:    "127.0.0.1",
		Port:    port,
		ImageID: req.ImageID,
	}, nil
}

func (r *DockerRuntime) ensureMongoDataDirOwner(ctx context.Context, imageID string, dataDir string) error {
	ensureHostDataDirAccess(dataDir)
	args := []string{
		"run", "--rm",
		"-v", dockerBindSpec(dataDir, MongoDataDirRoot, false),
		imageID,
		"mkdir", "-p", MongoDataDirRoot,
	}
	if err := r.runPermissionCommand(ctx, args); err != nil {
		return err
	}
	args = []string{
		"run", "--rm",
		"-v", dockerBindSpec(dataDir, MongoDataDirRoot, false),
		imageID,
		"chown", "-R", MongoUser + ":" + MongoUser, MongoDataDirRoot,
	}
	if err := r.runPermissionCommand(ctx, args); err != nil {
		return err
	}
	return nil
}

func (r *DockerRuntime) mongoDataReadyInContainer(ctx context.Context, id string) (bool, error) {
	_, err := r.Exec(ctx, id, ExecRequest{
		Args: []string{"test", "-f", filepath.ToSlash(filepath.Join(MongoDataDirRoot, "WiredTiger.wt"))},
	})
	if err == nil {
		return true, nil
	}
	if isDockerUnavailable(err) {
		return false, fmt.Errorf("docker is not running: %w", err)
	}
	return false, nil
}

func (r *DockerRuntime) startMongod(ctx context.Context, id string) error {
	_, err := r.Exec(ctx, id, ExecRequest{
		User: MongoUser,
		Args: []string{
			"mongod",
			"--dbpath", MongoDataDirRoot,
			"--bind_ip_all",
			"--port", strconv.Itoa(MongoPort),
			"--logpath", MongoDataDirRoot + "/.sqlrs-mongod.log",
			"--fork",
		},
	})
	if err != nil {
		if isDockerUnavailable(err) {
			return fmt.Errorf("docker is not running: %w", err)
		}
		return fmt.Errorf("mongod start failed: %w", err)
	}
	return nil
}

// initMongoBase initializes an empty base state directory: mongod runs once
// to create the WiredTiger files and shuts down cleanly right after.
func (r *DockerRuntime) initMongoBase(ctx context.Context, imageID string, dataDir string) error {
	if err := r.ensureMongoDataDirOwner(ctx, imageID, dataDir); err != nil {
		return err
	}
	if HasWiredTigerMarker(dataDir) {
		return nil
	}
	script := "set -e; " +
		"mongod --dbpath " + MongoDataDirRoot + " --bind_ip 127.0.0.1 --port " + strconv.Itoa(MongoPort) + " --logpath /tmp/sqlrs-mongo-init.log --fork; " +
		"mongod --dbpath " + MongoDataDirRoot + " --shutdown"
	args := []string{
		"run", "--rm",
		"-u", MongoUser,
		"-v", dockerBindSpec(dataDir, MongoDataDirRoot, false),
		imageID,
		"sh", "-c", script,
	}
	if _, err := r.run(ctx, args, nil); err != nil {
		if isDockerUnavailable(err) {
			return fmt.Errorf("docker is not running: %w", err)
		}
		return fmt.Errorf("mongod init failed: %w", err)
	}
	if !HasWiredTigerMarker(dataDir) {
		return fmt.Errorf("mongod init did not produce WiredTiger.wt (check docker WSL integration and store path)")
	}
	// Keep the stopped base files host-readable so state cloning works.
	args = []string{
		"run", "--rm",
		"-v", dockerBindSpec(dataDir, MongoDataDirRoot, false),
		imageID,
		"chmod", "-R", "a+rwX", MongoDataDirRoot,
	}
	return r.runPermissionCommand(ctx, args)
}

func HasWiredTigerMarker(dataDir string) bool {
	if strings.TrimSpace(dataDir) == "" {
		return false
	}
	_, err := os.Stat(filepath.Join(dataDir, "WiredTiger.wt"))
	return err == nil
}

func (r *DockerRuntime) waitForMongoReady(ctx context.Context, id string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	deadline := time.Now().Add(timeout)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		out, err := r.Exec(ctx, id, ExecRequest{
			User: MongoUser,
			Args: []string{"mongosh", "--quiet", "--eval", "db.adminCommand({ping:1}).ok", "mongodb://127.0.0.1:" + strconv.Itoa(MongoPort) + "/sqlrs"},
		})
		if err == nil && strings.TrimSpace(out) == "1" {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("mongo readiness failed: %w", err)
			}
			return fmt.Errorf("mongo readiness timed out")
		}
		time.Sleep(200 * time.Millisecond)
	}
}
