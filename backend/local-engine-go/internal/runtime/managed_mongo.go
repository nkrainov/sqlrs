package runtime

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/sqlrs/engine-local/internal/managedidentity"
)

const managedMongoInit = `set -eu
d='` + MongoDataDirRoot + `'
if [ -d "$d" ]; then [ -z "$(find "$d" -mindepth 1 -maxdepth 1 -print -quit)" ] || exit 1; fi
mkdir -p "$d"
chown ` + MongoUser + `:` + MongoUser + ` "$d"
chmod 700 "$d"
umask 077
t=/tmp/sqlrs
mkdir -p "$t"
chown ` + MongoUser + `:` + MongoUser + ` "$t"
chmod 700 "$t"
j="$t/create-user.js"
IFS= read -r SQLRS_PASS
cat > "$j"
chown ` + MongoUser + `:` + MongoUser + ` "$j"
export HOME="$t"
gosu ` + MongoUser + ` mongod --dbpath "$d" --bind_ip 127.0.0.1 --port PORT --unixSocketPrefix "$t" --logpath "$t/mongod.log" --auth --fork >/dev/null
SQLRS_PASS="$SQLRS_PASS" gosu ` + MongoUser + ` mongosh --quiet --file "$j" mongodb://127.0.0.1:PORT/admin >/dev/null
gosu ` + MongoUser + ` mongod --dbpath "$d" --shutdown >/dev/null
`

const managedMongoCreateUser = `const admin = db.getSiblingDB("admin");
admin.createUser({ user: process.env.SQLRS_USER, pwd: process.env.SQLRS_PASS, roles: [{ role: "root", db: "admin" }] });
`

const ManagedMongoConnectEval = "SQLRS_DB = connect(process.env.SQLRS_URI).getSiblingDB(\"sqlrs\")"
const ManagedMongoDBEval = "db = SQLRS_DB"

const ManagedMongoUserEnv = "SQLRS_USER"

const ManagedMongoURLEnv = "SQLRS_URI"

func ManagedMongoArgs() []string {
	return []string{"mongosh", "--quiet", "--nodb", "--eval", ManagedMongoConnectEval, "--eval", ManagedMongoDBEval}
}

func (r *DockerRuntime) InitManagedMongoBase(ctx context.Context, req ManagedInitRequest) error {
	if req.Identity.EngineKind != managedidentity.EngineMongo || req.ImageID == "" {
		return ErrManagedRuntime
	}
	if req.Identity.Validate() != nil || req.Bootstrap.Validate() != nil {
		return ErrManagedRuntime
	}
	if req.Bootstrap.OwnerRef != req.Identity.LineageRef ||
		req.Bootstrap.IdentityDigest != req.Identity.IdentityDigest ||
		req.Bootstrap.Purpose != "bootstrap" {
		return ErrManagedRuntime
	}
	if r.managedSecrets == nil || r.managedPaths(req.DataDir, nil) != nil {
		return ErrManagedRuntime
	}
	secret, err := r.managedSecrets.Resolve(req.Bootstrap)
	if err != nil {
		return ErrManagedRuntime
	}
	port := strconv.Itoa(MongoPort)
	script := strings.NewReplacer("PORT", port).Replace(managedMongoInit)
	input := secret.Password + "\n" + managedMongoCreateUser
	_, err = r.privateRun(ctx, []string{"run", "--rm", "-i", "--entrypoint", "sh",
		"--tmpfs", "/tmp:rw,noexec,nosuid,nodev,mode=0711",
		"-e", "SQLRS_USER=" + req.Identity.Username,
		"-v", dockerBindSpec(req.DataDir, MongoDataDirRoot, false),
		req.ImageID, "-c", script}, &input)
	if err != nil {
		return err
	}
	_, err = r.privateRun(ctx, []string{"run", "--rm", "-v", dockerBindSpec(req.DataDir, MongoDataDirRoot, false), req.ImageID, "chmod", "-R", "a+rwX", MongoDataDirRoot}, nil)
	return err
}

func (r *DockerRuntime) StartManagedMongo(ctx context.Context, req ManagedStartRequest) (Instance, error) {
	binding := managedidentity.RuntimeBinding{RuntimeRef: "pending", PhysicalIdentity: req.PhysicalIdentity, IdentityBinding: req.Identity}
	if binding.Validate() != nil || req.ImageID == "" || req.AllowInitdb || r.managedPaths(req.DataDir, req.Mounts) != nil || req.Identity.EngineKind != managedidentity.EngineMongo {
		return Instance{}, ErrManagedRuntime
	}
	port := strconv.Itoa(MongoPort)
	args := []string{"run", "-d", "--rm", "-p", managedPublishHost() + "::" + port, "-v", dockerBindSpec(req.DataDir, MongoDataDirRoot, false)}
	args = append(args, "--label", "sqlrs.managed.identity="+req.Identity.IdentityDigest, "--label", "sqlrs.managed.physical="+req.PhysicalIdentity)
	for _, mount := range req.Mounts {
		if mount.ContainerPath == "" {
			return Instance{}, ErrManagedRuntime
		}
		args = append(args, "-v", dockerBindSpec(mount.HostPath, mount.ContainerPath, mount.ReadOnly))
	}
	if req.Name != "" {
		args = append(args, "--name", req.Name)
	}
	args = append(args, "--entrypoint", "sleep", req.ImageID, "infinity")
	out, err := r.privateRun(ctx, args, nil)
	if err != nil {
		return Instance{}, err
	}
	id := strings.TrimSpace(out)
	if !managedContainerID.MatchString(id) {
		return Instance{}, ErrManagedRuntime
	}
	success := false
	defer func() {
		if !success {
			_, _ = r.privateRun(context.WithoutCancel(ctx), []string{"rm", "-f", id}, nil)
		}
	}()
	_, err = r.privateRun(ctx, []string{"exec", id, "chown", "-R", MongoUser + ":" + MongoUser, MongoDataDirRoot}, nil)
	if err != nil {
		return Instance{}, err
	}
	_, err = r.privateRun(ctx, []string{"exec", id, "sh", "-c", "mkdir -p /tmp/sqlrs && chown " + MongoUser + ":" + MongoUser + " /tmp/sqlrs && chmod 700 /tmp/sqlrs"}, nil)
	if err != nil {
		return Instance{}, err
	}
	_, err = r.privateRun(ctx, []string{"exec", "-e", "HOME=/tmp/sqlrs", id, "gosu", MongoUser, "mongod", "--dbpath", MongoDataDirRoot, "--bind_ip_all", "--port", port, "--unixSocketPrefix", "/tmp/sqlrs", "--auth", "--logpath", MongoDataDirRoot + "/.sqlrs-mongod.log", "--fork"}, nil)
	if err != nil {
		return Instance{}, err
	}
	if err := r.waitForMongoCommandReady(ctx, id); err != nil {
		return Instance{}, err
	}
	out, err = r.privateRun(ctx, []string{"port", id, port + "/tcp"}, nil)
	if err != nil {
		return Instance{}, err
	}
	hostPort, err := parseHostPort(out)
	if err != nil {
		return Instance{}, ErrManagedRuntime
	}
	binding.RuntimeRef = id
	r.managedContainers.Store(id, binding)
	r.containerEngines.Store(id, EngineMongo)
	success = true
	return Instance{ID: id, Host: managedEndpointHost(), Port: hostPort, ImageID: req.ImageID, Binding: binding}, nil
}

func (r *DockerRuntime) InspectManagedMongo(ctx context.Context, b managedidentity.RuntimeBinding) (Instance, error) {
	if b.Validate() != nil || !managedContainerID.MatchString(b.RuntimeRef) {
		return Instance{}, ErrManagedRuntime
	}
	out, err := r.privateRun(ctx, []string{"inspect", "--format", `{{.Id}} {{index .Config.Labels "sqlrs.managed.identity"}} {{index .Config.Labels "sqlrs.managed.physical"}} {{.State.Running}}`, b.RuntimeRef}, nil)
	if err != nil || strings.TrimSpace(out) != b.RuntimeRef+" "+b.IdentityDigest+" "+b.PhysicalIdentity+" true" {
		return Instance{}, ErrManagedRuntime
	}
	out, err = r.privateRun(ctx, []string{"port", b.RuntimeRef, strconv.Itoa(MongoPort) + "/tcp"}, nil)
	if err != nil {
		return Instance{}, err
	}
	port, err := parseHostPort(out)
	if err != nil {
		return Instance{}, ErrManagedRuntime
	}
	r.managedContainers.Store(b.RuntimeRef, b)
	r.containerEngines.Store(b.RuntimeRef, EngineMongo)
	return Instance{ID: b.RuntimeRef, Host: managedEndpointHost(), Port: port, ImageID: "mongo", Binding: b}, nil
}

func (r *DockerRuntime) managedMongoExec(ctx context.Context, id string, req ExecRequest) (string, error) {
	if req.Secret == nil || r.managedSecrets == nil || len(req.Args) < len(ManagedMongoArgs()) {
		return "", ErrManagedRuntime
	}
	for i, want := range ManagedMongoArgs() {
		if req.Args[i] != want {
			return "", ErrManagedRuntime
		}
	}
	username := strings.TrimSpace(req.Env[ManagedMongoUserEnv])
	if !managedidentity.ValidManagedUsername(username) {
		return "", ErrManagedRuntime
	}
	secret, err := r.managedSecrets.Resolve(*req.Secret)
	if err != nil {
		return "", ErrManagedRuntime
	}
	env := make(map[string]string, len(req.Env)+1)
	for key, value := range req.Env {
		if strings.HasPrefix(strings.ToUpper(key), "PG") || key == ManagedMongoUserEnv && value != username {
			return "", ErrManagedRuntime
		}
		env[key] = value
	}
	env[ManagedMongoURLEnv] = managedMongoURI(username, secret.Password)
	args := []string{"exec"}
	if req.User != "" {
		args = append(args, "-u", req.User)
	}
	if req.Dir != "" {
		args = append(args, "-w", req.Dir)
	}
	for key, value := range env {
		args = append(args, "-e", key+"="+value)
	}
	if req.Stdin != nil {
		args = append(args, "-i")
	}
	args = append(args, id)
	args = append(args, req.Args...)
	input := ""
	if req.Stdin != nil {
		input = *req.Stdin
	}
	var output string
	if streaming, ok := r.runner.(streamingRunner); ok && logSinkFromContext(ctx) != nil {
		sink := logSinkFromContext(ctx)
		output, err = streaming.RunStreaming(ctx, r.binary, args, &input, func(line string) { sink(RedactManagedOutput(line, secret.Password)) })
	} else {
		output, err = r.runner.Run(ctx, r.binary, args, &input)
	}
	output = RedactManagedOutput(output, secret.Password)
	if err != nil {
		if ctx.Err() != nil {
			return output, ctx.Err()
		}

		return output, ErrManagedRuntime
	}
	return output, nil
}

func managedMongoURI(username, password string) string {
	return "mongodb://" + username + ":" + password + "@127.0.0.1:" + strconv.Itoa(MongoPort) + "/sqlrs?authSource=admin"
}

func (r *DockerRuntime) stopManagedMongo(ctx context.Context, id string) error {
	if _, err := r.privateRun(ctx, []string{"exec", id, "gosu", MongoUser, "mongod", "--dbpath", MongoDataDirRoot, "--shutdown"}, nil); err != nil {
		return err
	}
	_, err := r.privateRun(ctx, []string{"exec", id, "chmod", "-R", "a+rwX", MongoDataDirRoot}, nil)
	return err
}

func (r *DockerRuntime) waitForMongoCommandReady(ctx context.Context, id string) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		out, err := r.privateRun(ctx, []string{"exec", "-e", "HOME=/tmp/sqlrs", id, "gosu", MongoUser, "mongosh", "--quiet", "--eval", "db.adminCommand({ping:1}).ok", "mongodb://127.0.0.1:" + strconv.Itoa(MongoPort) + "/admin"}, nil)
		if err == nil && strings.TrimSpace(out) == "1" {
			return nil
		}
		if time.Now().After(deadline) {
			return ErrManagedRuntime
		}
		time.Sleep(200 * time.Millisecond)
	}
}
