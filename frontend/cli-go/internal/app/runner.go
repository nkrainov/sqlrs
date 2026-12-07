package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/sqlrs/cli/internal/cli"
	"github.com/sqlrs/cli/internal/client"
	"github.com/sqlrs/cli/internal/config"
)

// runner centralizes top-level CLI orchestration while keeping command-specific
// behavior in dedicated helpers, per docs/architecture/cli-maintainability-refactor.md.
type runner struct {
	deps runnerDeps
}

type runnerDeps struct {
	stdout io.Writer
	stderr io.Writer

	parseArgs                 func([]string) (cli.GlobalOptions, []cli.Command, error)
	getwd                     func() (string, error)
	resolveCommandContext     func(string, cli.GlobalOptions) (commandContext, error)
	resolveEffectiveAuthToken func(context.Context, commandContext) (commandContext, error)

	runInit            func(io.Writer, string, string, []string, bool) error
	runAuth            func(io.Writer, io.Writer, string, cli.GlobalOptions, []string) error
	runDiff            func(io.Writer, io.Writer, string, []string, string, bool) error
	runAlias           func(io.Writer, commandContext, []string) error
	runDiscover        func(io.Writer, io.Writer, commandContext, []string, string) error
	runLs              func(io.Writer, cli.LsOptions, []string, string) error
	runRm              func(io.Writer, cli.RmOptions, []string, string) error
	runPrepare         func(io.Writer, io.Writer, cli.PrepareOptions, config.LoadedConfig, string, string, []string) error
	prepareResult      func(stdoutAndErr, cli.PrepareOptions, config.LoadedConfig, string, string, []string) (client.PrepareJobResult, bool, error)
	runPrepareLB       func(io.Writer, io.Writer, cli.PrepareOptions, config.LoadedConfig, string, string, []string) error
	prepareResultLB    func(stdoutAndErr, cli.PrepareOptions, config.LoadedConfig, string, string, []string) (client.PrepareJobResult, bool, error)
	runPrepareMongo    func(io.Writer, io.Writer, cli.PrepareOptions, config.LoadedConfig, string, string, []string) error
	prepareResultMongo func(stdoutAndErr, cli.PrepareOptions, config.LoadedConfig, string, string, []string) (client.PrepareJobResult, bool, error)
	runPlan            func(io.Writer, io.Writer, cli.PrepareOptions, config.LoadedConfig, string, string, []string, string, string) error
	runCache           func(io.Writer, io.Writer, cli.PrepareOptions, config.LoadedConfig, string, string, []string, string) error
	runRun             func(io.Writer, io.Writer, cli.RunOptions, string, []string, string, string) error
	runStatus          func(io.Writer, cli.StatusOptions, string, string, []string) error
	runWatch           func(io.Writer, cli.PrepareOptions, []string) error
	runConfig          func(io.Writer, cli.ConfigOptions, []string, string) error
	runUser            func(io.Writer, commandContext, []string, string) error
	runOrg             func(io.Writer, commandContext, []string, string) error

	cleanupPreparedInstance func(context.Context, io.Writer, cli.RunOptions, string, bool)
}

func Run(args []string) error {
	return newDefaultRunner().run(args)
}

func newDefaultRunner() runner {
	return newRunner(runnerDeps{})
}

func newRunner(deps runnerDeps) runner {
	deps.withDefaults()
	return runner{deps: deps}
}

func (deps *runnerDeps) withDefaults() {
	if deps.stdout == nil {
		deps.stdout = os.Stdout
	}
	if deps.stderr == nil {
		deps.stderr = os.Stderr
	}
	if deps.parseArgs == nil {
		deps.parseArgs = cli.ParseArgs
	}
	if deps.getwd == nil {
		deps.getwd = os.Getwd
	}
	if deps.resolveCommandContext == nil {
		deps.resolveCommandContext = resolveCommandContext
	}
	if deps.resolveEffectiveAuthToken == nil {
		deps.resolveEffectiveAuthToken = resolveEffectiveAuthToken
	}
	if deps.runInit == nil {
		deps.runInit = runInit
	}
	if deps.runAuth == nil {
		deps.runAuth = runAuth
	}
	if deps.runDiff == nil {
		deps.runDiff = runDiff
	}
	if deps.runAlias == nil {
		deps.runAlias = runAliasCommand
	}
	if deps.runDiscover == nil {
		deps.runDiscover = runDiscover
	}
	if deps.runLs == nil {
		deps.runLs = runLs
	}
	if deps.runRm == nil {
		deps.runRm = runRm
	}
	if deps.runPrepare == nil {
		deps.runPrepare = runPrepare
	}
	if deps.prepareResult == nil {
		deps.prepareResult = prepareResult
	}
	if deps.runPrepareLB == nil {
		deps.runPrepareLB = runPrepareLiquibase
	}
	if deps.prepareResultLB == nil {
		deps.prepareResultLB = prepareResultLiquibase
	}
	if deps.runPrepareMongo == nil {
		deps.runPrepareMongo = runPrepareMongo
	}
	if deps.prepareResultMongo == nil {
		deps.prepareResultMongo = prepareResultMongo
	}
	if deps.runPlan == nil {
		deps.runPlan = runPlanKind
	}
	if deps.runCache == nil {
		deps.runCache = runCache
	}
	if deps.runRun == nil {
		deps.runRun = runRun
	}
	if deps.runStatus == nil {
		deps.runStatus = runStatus
	}
	if deps.runWatch == nil {
		deps.runWatch = runWatch
	}
	if deps.runConfig == nil {
		deps.runConfig = runConfig
	}
	if deps.runUser == nil {
		deps.runUser = runUser
	}
	if deps.runOrg == nil {
		deps.runOrg = runOrg
	}
	if deps.cleanupPreparedInstance == nil {
		deps.cleanupPreparedInstance = cleanupPreparedInstance
	}
}

func (r runner) run(args []string) error {
	opts, commands, err := r.deps.parseArgs(args)
	if err != nil {
		if errors.Is(err, cli.ErrHelp) {
			cli.PrintUsage(r.deps.stdout)
			return nil
		}
		cli.PrintUsage(r.deps.stderr)
		return err
	}

	cwd, err := r.deps.getwd()
	if err != nil {
		return err
	}

	if len(commands) == 0 {
		return fmt.Errorf("missing command")
	}
	if len(commands) > 1 && prepareStageUsesRef(commands[0]) {
		return fmt.Errorf("prepare --ref does not support composite run yet")
	}
	if len(commands) > 1 && prepareStageUsesProvenance(commands[0]) {
		return fmt.Errorf("provenance is not supported with composite prepare ... run")
	}
	if len(commands) > 1 {
		for _, cmd := range commands[1:] {
			if runStageUsesRef(cmd) {
				return fmt.Errorf("run --ref does not support composite prepare ... run yet")
			}
		}
	}

	if commands[0].Name == "init" {
		if len(commands) > 1 {
			return fmt.Errorf("init cannot be combined with other commands")
		}
		return r.deps.runInit(r.deps.stdout, cwd, opts.Workspace, commands[0].Args, opts.Verbose)
	}

	if commands[0].Name == "auth" {
		if len(commands) > 1 {
			return fmt.Errorf("auth cannot be combined with other commands")
		}
		return r.deps.runAuth(r.deps.stdout, r.deps.stderr, cwd, opts, commands[0].Args)
	}

	if commands[0].Name == "diff" {
		if len(commands) > 1 {
			return fmt.Errorf("diff cannot be combined with other commands")
		}
		return r.deps.runDiff(r.deps.stdout, r.deps.stderr, cwd, commands[0].Args, opts.Output, opts.Verbose)
	}

	cmdCtx, err := r.deps.resolveCommandContext(cwd, opts)
	if err != nil {
		return err
	}
	if commandsNeedEffectiveAuthToken(commands) {
		cmdCtx, err = r.deps.resolveEffectiveAuthToken(context.Background(), cmdCtx)
		if err != nil {
			return err
		}
	}

	var prepared *client.PrepareJobResult
	for _, cmd := range commands {
		switch cmd.Name {
		case "alias":
			if len(commands) > 1 {
				return fmt.Errorf("alias cannot be combined with other commands")
			}
			return r.deps.runAlias(r.deps.stdout, cmdCtx, cmd.Args)
		case "cache":
			if len(commands) > 1 {
				return fmt.Errorf("cache cannot be combined with other commands")
			}
			return r.deps.runCache(r.deps.stdout, r.deps.stderr, cmdCtx.prepareOptions(false), cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args, cmdCtx.output)
		case "discover":
			if len(commands) > 1 {
				return fmt.Errorf("discover cannot be combined with other commands")
			}
			return r.deps.runDiscover(r.deps.stdout, r.deps.stderr, cmdCtx, cmd.Args, cmdCtx.output)
		case "ls":
			if len(commands) > 1 {
				return fmt.Errorf("ls cannot be combined with other commands")
			}
			return r.deps.runLs(r.deps.stdout, cmdCtx.lsOptions(), cmd.Args, cmdCtx.output)
		case "rm":
			if len(commands) > 1 {
				return fmt.Errorf("rm cannot be combined with other commands")
			}
			return r.deps.runRm(r.deps.stdout, cmdCtx.rmOptions(), cmd.Args, cmdCtx.output)
		case "prepare:psql":
			prepareOpts := cmdCtx.prepareOptions(len(commands) > 1)
			if len(commands) == 1 {
				return r.deps.runPrepare(r.deps.stdout, r.deps.stderr, prepareOpts, cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args)
			}
			result, handled, err := r.deps.prepareResult(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args)
			if err != nil {
				return err
			}
			if handled {
				return nil
			}
			prepared = &result
		case "prepare:mongo":
			prepareOpts := cmdCtx.prepareOptions(len(commands) > 1)
			if len(commands) == 1 {
				return r.deps.runPrepareMongo(r.deps.stdout, r.deps.stderr, prepareOpts, cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args)
			}
			result, handled, err := r.deps.prepareResultMongo(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args)
			if err != nil {
				return err
			}
			if handled {
				return nil
			}
			prepared = &result
		case "prepare:lb":
			prepareOpts := cmdCtx.prepareOptions(len(commands) > 1)
			if len(commands) == 1 {
				return r.deps.runPrepareLB(r.deps.stdout, r.deps.stderr, prepareOpts, cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args)
			}
			result, handled, err := r.deps.prepareResultLB(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args)
			if err != nil {
				return err
			}
			if handled {
				return nil
			}
			prepared = &result
		case "plan:psql":
			if len(commands) > 1 {
				return fmt.Errorf("plan cannot be combined with other commands")
			}
			return r.deps.runPlan(r.deps.stdout, r.deps.stderr, cmdCtx.prepareOptions(false), cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args, cmdCtx.output, "psql")
		case "plan:mongo":
			if len(commands) > 1 {
				return fmt.Errorf("plan cannot be combined with other commands")
			}
			return r.deps.runPlan(r.deps.stdout, r.deps.stderr, cmdCtx.prepareOptions(false), cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args, cmdCtx.output, "mongo")
		case "plan:lb":
			if len(commands) > 1 {
				return fmt.Errorf("plan cannot be combined with other commands")
			}
			return r.deps.runPlan(r.deps.stdout, r.deps.stderr, cmdCtx.prepareOptions(false), cmdCtx.cfgResult, cmdCtx.workspaceRoot, cmdCtx.cwd, cmd.Args, cmdCtx.output, "lb")
		case "run:psql":
			runOpts := cmdCtx.runOptions()
			if prepared != nil {
				runOpts.InstanceRef = prepared.InstanceID
				defer r.deps.cleanupPreparedInstance(context.Background(), r.deps.stderr, runOpts, prepared.InstanceID, cmdCtx.verbose)
			}
			if err := r.deps.runRun(r.deps.stdout, r.deps.stderr, runOpts, "psql", cmd.Args, cmdCtx.workspaceRoot, cmdCtx.cwd); err != nil {
				return err
			}
		case "run:mongosh":
			runOpts := cmdCtx.runOptions()
			if prepared != nil {
				runOpts.InstanceRef = prepared.InstanceID
				defer r.deps.cleanupPreparedInstance(context.Background(), r.deps.stderr, runOpts, prepared.InstanceID, cmdCtx.verbose)
			}
			if err := r.deps.runRun(r.deps.stdout, r.deps.stderr, runOpts, "mongosh", cmd.Args, cmdCtx.workspaceRoot, cmdCtx.cwd); err != nil {
				return err
			}
		case "run:pgbench":
			runOpts := cmdCtx.runOptions()
			if prepared != nil {
				runOpts.InstanceRef = prepared.InstanceID
				defer r.deps.cleanupPreparedInstance(context.Background(), r.deps.stderr, runOpts, prepared.InstanceID, cmdCtx.verbose)
			}
			if err := r.deps.runRun(r.deps.stdout, r.deps.stderr, runOpts, "pgbench", cmd.Args, cmdCtx.workspaceRoot, cmdCtx.cwd); err != nil {
				return err
			}
		case "status":
			if len(commands) > 1 {
				return fmt.Errorf("status cannot be combined with other commands")
			}
			return r.deps.runStatus(r.deps.stdout, cmdCtx.statusOptions(), cmdCtx.workspaceRoot, cmdCtx.output, cmd.Args)
		case "watch":
			if len(commands) > 1 {
				return fmt.Errorf("watch cannot be combined with other commands")
			}
			return r.deps.runWatch(r.deps.stdout, cmdCtx.prepareOptions(false), cmd.Args)
		case "config":
			if len(commands) > 1 {
				return fmt.Errorf("config cannot be combined with other commands")
			}
			return r.deps.runConfig(r.deps.stdout, cmdCtx.configOptions(), cmd.Args, cmdCtx.output)
		case "user":
			if len(commands) > 1 {
				return fmt.Errorf("user cannot be combined with other commands")
			}
			return r.deps.runUser(r.deps.stdout, cmdCtx, cmd.Args, cmdCtx.output)
		case "org":
			if len(commands) > 1 {
				return fmt.Errorf("org cannot be combined with other commands")
			}
			return r.deps.runOrg(r.deps.stdout, cmdCtx, cmd.Args, cmdCtx.output)
		case "prepare":
			invocation, showHelp, err := parsePrepareAliasArgs(cmd.Args)
			if err != nil {
				return err
			}
			if showHelp {
				cli.PrintPrepareUsage(r.deps.stdout)
				return nil
			}
			alias, aliasPath, ref, err := resolvePrepareAliasWithOptionalRef(cmdCtx.workspaceRoot, cmdCtx.cwd, invocation.Ref, invocation.GitRef, invocation.RefMode, invocation.RefKeepWorktree)
			if err != nil {
				return err
			}
			alias.Args = rebasePrepareAliasArgs(alias.Kind, alias.Args, aliasPath)
			prepareOpts := cmdCtx.prepareOptions(len(commands) > 1)
			parsed := prepareArgs{
				Image:          alias.Image,
				PsqlArgs:       alias.Args,
				Watch:          invocation.Watch,
				WatchSpecified: invocation.WatchSpecified,
				ProvenancePath: invocation.ProvenancePath,
			}
			switch alias.Kind {
			case "psql":
				if len(commands) == 1 {
					result, handled, err := prepareResultStageRequest(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, stageRunRequest{
						mode:          stageModePrepare,
						class:         "alias",
						kind:          "psql",
						parsed:        parsed,
						workspaceRoot: cmdCtx.workspaceRoot,
						cwd:           cmdCtx.cwd,
						invocationCwd: cmdCtx.cwd,
						aliasPath:     aliasPath,
						ref:           ref,
					})
					if err != nil {
						return err
					}
					if handled {
						return nil
					}
					fmt.Fprintf(r.deps.stdout, "DSN=%s\n", result.DSN)
					return nil
				}
				result, handled, err := prepareResultStageRequest(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, stageRunRequest{
					mode:          stageModePrepare,
					class:         "alias",
					kind:          "psql",
					parsed:        parsed,
					workspaceRoot: cmdCtx.workspaceRoot,
					cwd:           cmdCtx.cwd,
					invocationCwd: cmdCtx.cwd,
					aliasPath:     aliasPath,
					ref:           ref,
				})
				if err != nil {
					return err
				}
				if handled {
					return nil
				}
				prepared = &result
			case "mongo":
				if len(commands) == 1 {
					result, handled, err := prepareResultStageRequest(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, stageRunRequest{
						mode:          stageModePrepare,
						class:         "alias",
						kind:          "mongo",
						parsed:        parsed,
						workspaceRoot: cmdCtx.workspaceRoot,
						cwd:           cmdCtx.cwd,
						invocationCwd: cmdCtx.cwd,
						aliasPath:     aliasPath,
						ref:           ref,
					})
					if err != nil {
						return err
					}
					if handled {
						return nil
					}
					fmt.Fprintf(r.deps.stdout, "DSN=%s\n", result.DSN)
					return nil
				}
				result, handled, err := prepareResultStageRequest(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, stageRunRequest{
					mode:          stageModePrepare,
					class:         "alias",
					kind:          "mongo",
					parsed:        parsed,
					workspaceRoot: cmdCtx.workspaceRoot,
					cwd:           cmdCtx.cwd,
					invocationCwd: cmdCtx.cwd,
					aliasPath:     aliasPath,
					ref:           ref,
				})
				if err != nil {
					return err
				}
				if handled {
					return nil
				}
				prepared = &result
			case "lb":
				if len(commands) == 1 {
					result, handled, err := prepareResultStageRequest(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, stageRunRequest{
						mode:                    stageModePrepare,
						class:                   "alias",
						kind:                    "lb",
						parsed:                  parsed,
						workspaceRoot:           cmdCtx.workspaceRoot,
						cwd:                     filepath.Dir(aliasPath),
						invocationCwd:           cmdCtx.cwd,
						aliasPath:               aliasPath,
						ref:                     ref,
						relativizeLiquibasePath: false,
					})
					if err != nil {
						return err
					}
					if handled {
						return nil
					}
					fmt.Fprintf(r.deps.stdout, "DSN=%s\n", result.DSN)
					return nil
				}
				result, handled, err := prepareResultStageRequest(stdoutAndErr{stdout: r.deps.stdout, stderr: r.deps.stderr}, prepareOpts, cmdCtx.cfgResult, stageRunRequest{
					mode:                    stageModePrepare,
					class:                   "alias",
					kind:                    "lb",
					parsed:                  parsed,
					workspaceRoot:           cmdCtx.workspaceRoot,
					cwd:                     filepath.Dir(aliasPath),
					invocationCwd:           cmdCtx.cwd,
					aliasPath:               aliasPath,
					ref:                     ref,
					relativizeLiquibasePath: false,
				})
				if err != nil {
					return err
				}
				if handled {
					return nil
				}
				prepared = &result
			default:
				return fmt.Errorf("unknown prepare alias kind: %s", alias.Kind)
			}
		case "plan":
			if len(commands) > 1 {
				return fmt.Errorf("plan cannot be combined with other commands")
			}
			invocation, showHelp, err := parsePlanAliasArgs(cmd.Args)
			if err != nil {
				return err
			}
			if showHelp {
				cli.PrintPlanUsage(r.deps.stdout)
				return nil
			}
			alias, aliasPath, ref, err := resolvePrepareAliasWithOptionalRef(cmdCtx.workspaceRoot, cmdCtx.cwd, invocation.Ref, invocation.GitRef, invocation.RefMode, invocation.RefKeepWorktree)
			if err != nil {
				return err
			}
			alias.Args = rebasePrepareAliasArgs(alias.Kind, alias.Args, aliasPath)
			return runPlanStageRequest(r.deps.stdout, r.deps.stderr, cmdCtx.prepareOptions(false), cmdCtx.cfgResult, stageRunRequest{
				mode:                    stageModePlan,
				class:                   "alias",
				kind:                    alias.Kind,
				parsed:                  prepareArgs{Image: alias.Image, PsqlArgs: alias.Args, ProvenancePath: invocation.ProvenancePath},
				workspaceRoot:           cmdCtx.workspaceRoot,
				cwd:                     filepath.Dir(aliasPath),
				invocationCwd:           cmdCtx.cwd,
				aliasPath:               aliasPath,
				ref:                     ref,
				output:                  cmdCtx.output,
				relativizeLiquibasePath: alias.Kind != "lb",
			})
		case "run":
			runOpts := cmdCtx.runOptions()
			if prepared != nil {
				runOpts.InstanceRef = prepared.InstanceID
				defer r.deps.cleanupPreparedInstance(context.Background(), r.deps.stderr, runOpts, prepared.InstanceID, cmdCtx.verbose)
			}
			invocation, showHelp, err := parseRunAliasArgs(cmd.Args, prepared == nil)
			if err != nil {
				return err
			}
			if showHelp {
				cli.PrintRunUsage(r.deps.stdout)
				return nil
			}
			alias, aliasPath, ref, err := resolveRunAliasWithOptionalRef(cmdCtx.workspaceRoot, cmdCtx.cwd, invocation.Ref, invocation.GitRef, invocation.RefMode, invocation.RefKeepWorktree)
			if err != nil {
				return err
			}
			alias.Args = rebaseRunAliasArgs(alias.Kind, alias.Args, aliasPath)
			if ref == nil {
				if err := r.deps.runRun(r.deps.stdout, r.deps.stderr, runOpts, alias.Kind, buildRunAliasCommandArgs(alias, invocation), cmdCtx.workspaceRoot, cmdCtx.cwd); err != nil {
					return err
				}
				continue
			}
			parsedRun, showHelp, err := parseRunArgs(buildRunAliasCommandArgs(alias, invocation))
			if err != nil {
				return finishPrepareCleanup(err, ref.Cleanup)
			}
			if showHelp {
				cli.PrintRunUsage(r.deps.stdout)
				return finishPrepareCleanup(nil, ref.Cleanup)
			}
			runAliasCWD := projectedRunInvocationCWD(cmdCtx.cwd, ref)
			if err := runRunParsed(r.deps.stdout, r.deps.stderr, runOpts, alias.Kind, parsedRun, cmdCtx.workspaceRoot, runAliasCWD, ref); err != nil {
				return err
			}
		default:
			if strings.HasPrefix(cmd.Name, "prepare:") {
				kind := strings.TrimSpace(strings.TrimPrefix(cmd.Name, "prepare:"))
				if kind == "" {
					return fmt.Errorf("missing prepare kind (consider prepare:psql)")
				}
				return fmt.Errorf("unknown prepare kind: %s", kind)
			}
			if strings.HasPrefix(cmd.Name, "plan:") {
				kind := strings.TrimSpace(strings.TrimPrefix(cmd.Name, "plan:"))
				if kind == "" {
					return fmt.Errorf("missing plan kind (consider plan:psql)")
				}
				return fmt.Errorf("unknown plan kind: %s", kind)
			}
			if strings.HasPrefix(cmd.Name, "run:") {
				kind := strings.TrimSpace(strings.TrimPrefix(cmd.Name, "run:"))
				if kind == "" {
					return fmt.Errorf("missing run kind (consider run:psql)")
				}
				return fmt.Errorf("unknown run kind: %s", kind)
			}
			return fmt.Errorf("unknown command: %s", cmd.Name)
		}
	}
	return nil
}

func commandsNeedEffectiveAuthToken(commands []cli.Command) bool {
	for _, cmd := range commands {
		name := strings.TrimSpace(cmd.Name)
		switch name {
		case "cache", "ls", "rm", "run", "run:psql", "run:pgbench", "run:mongosh", "status", "user", "org", "watch":
			return true
		case "plan", "plan:psql", "plan:lb", "plan:mongo", "prepare", "prepare:psql", "prepare:lb", "prepare:mongo":
			return true
		}
	}
	return false
}

func prepareStageUsesRef(cmd cli.Command) bool {
	if cmd.Name != "prepare" && !strings.HasPrefix(cmd.Name, "prepare:") {
		return false
	}
	for _, arg := range cmd.Args {
		if usesRefFlagToken(strings.TrimSpace(arg)) {
			return true
		}
	}
	return false
}

func runStageUsesRef(cmd cli.Command) bool {
	switch {
	case cmd.Name == "run":
		invocation, _, err := parseRunAliasArgs(cmd.Args, false)
		if err == nil {
			return strings.TrimSpace(invocation.GitRef) != ""
		}
		for _, arg := range cmd.Args {
			if usesRefFlagToken(strings.TrimSpace(arg)) {
				return true
			}
		}
		return false
	case strings.HasPrefix(cmd.Name, "run:"):
		parsed, _, err := parseRunArgs(cmd.Args)
		if err == nil {
			return strings.TrimSpace(parsed.Ref) != ""
		}
		for _, arg := range cmd.Args {
			if usesRefFlagToken(strings.TrimSpace(arg)) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func usesRefFlagToken(value string) bool {
	switch {
	case value == "--ref", value == "--ref-mode", value == "--ref-keep-worktree":
		return true
	case strings.HasPrefix(value, "--ref="), strings.HasPrefix(value, "--ref-mode="):
		return true
	default:
		return false
	}
}

func prepareStageUsesProvenance(cmd cli.Command) bool {
	if cmd.Name != "prepare" && !strings.HasPrefix(cmd.Name, "prepare:") {
		return false
	}
	for _, arg := range cmd.Args {
		if strings.TrimSpace(arg) == "--provenance-path" {
			return true
		}
	}
	return false
}
