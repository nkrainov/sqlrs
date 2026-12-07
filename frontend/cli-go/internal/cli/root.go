package cli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"
)

var ErrHelp = errors.New("help requested")

type GlobalOptions struct {
	Profile   string
	Endpoint  string
	Mode      string
	Workspace string
	Output    string
	Timeout   time.Duration
	Verbose   bool
}

type Command struct {
	Name string
	Args []string
}

func ParseArgs(args []string) (GlobalOptions, []Command, error) {
	var opts GlobalOptions
	if hint := UnicodeDashFlagMessage(args); hint != "" {
		return opts, nil, fmt.Errorf("invalid arguments: %s", hint)
	}

	fs := flag.NewFlagSet("sqlrs", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	profile := fs.String("profile", "", "config profile")
	endpoint := fs.String("endpoint", "", "override endpoint")
	mode := fs.String("mode", "", "override mode")
	workspace := fs.String("workspace", "", "workspace root")
	output := fs.String("output", "", "output format (human|json)")
	timeout := fs.String("timeout", "", "request timeout (e.g. 30s)")
	verbose := fs.Bool("verbose", false, "verbose logging")
	verboseShort := fs.Bool("v", false, "verbose logging")
	help := fs.Bool("help", false, "show help")
	helpShort := fs.Bool("h", false, "show help")

	if err := fs.Parse(args); err != nil {
		return opts, nil, err
	}

	if *help || *helpShort {
		return opts, nil, ErrHelp
	}

	remaining := fs.Args()
	if len(remaining) == 0 {
		return opts, nil, errors.New("missing command")
	}

	opts.Profile = *profile
	opts.Endpoint = *endpoint
	opts.Mode = *mode
	opts.Workspace = *workspace
	opts.Output = *output
	opts.Verbose = *verbose || *verboseShort

	if *timeout != "" {
		parsed, err := time.ParseDuration(*timeout)
		if err != nil {
			return opts, nil, fmt.Errorf("invalid timeout: %w", err)
		}
		opts.Timeout = parsed
	}

	commands, err := splitCommands(remaining)
	if err != nil {
		return opts, nil, err
	}
	return opts, commands, nil
}

func PrintUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  sqlrs [global flags] <command> [command flags]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Commands:")
	fmt.Fprintln(w, "  alias    Inspect or manage repo-tracked alias files")
	fmt.Fprintln(w, "  auth     Manage Google OIDC CLI sessions")
	fmt.Fprintln(w, "  cache    Inspect read-only cache decisions")
	fmt.Fprintln(w, "  discover  Advisory workspace analysis")
	fmt.Fprintln(w, "  init     Initialize a workspace")
	fmt.Fprintln(w, "  ls       List names, instances, or states")
	fmt.Fprintln(w, "  rm       Remove an instance or state")
	fmt.Fprintln(w, "  diff     Compare file sets between two paths (plan/prepare)")
	fmt.Fprintln(w, "  prepare  Prepare a database state from a repo alias")
	fmt.Fprintln(w, "  run      Run a repo alias against an instance")
	fmt.Fprintln(w, "  run:psql  Run a command against an instance (psql)")
	fmt.Fprintln(w, "  run:pgbench  Run a command against an instance (pgbench)")
	fmt.Fprintln(w, "  run:mongosh  Run a script against an instance (mongosh)")
	fmt.Fprintln(w, "  plan     Compute a prepare plan from a repo alias")
	fmt.Fprintln(w, "  plan:psql  Compute a prepare plan with psql")
	fmt.Fprintln(w, "  plan:lb    Compute a prepare plan with Liquibase")
	fmt.Fprintln(w, "  plan:mongo  Compute a prepare plan with mongosh")
	fmt.Fprintln(w, "  prepare:psql  Prepare a database state with psql")
	fmt.Fprintln(w, "  prepare:lb    Prepare a database state with Liquibase")
	fmt.Fprintln(w, "  prepare:mongo  Prepare a database state with mongosh")
	fmt.Fprintln(w, "  watch    Attach to a running prepare job")
	fmt.Fprintln(w, "  status   Check service health")
	fmt.Fprintln(w, "  config   Manage server config")
	fmt.Fprintln(w, "  user     Manage remote user profiles")
	fmt.Fprintln(w, "  org      Manage remote organizations")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Global flags:")
	fmt.Fprintln(w, "  --profile <name>        Config profile")
	fmt.Fprintln(w, "  --endpoint <url|auto>   Override endpoint")
	fmt.Fprintln(w, "  --mode <local|remote>   Override mode")
	fmt.Fprintln(w, "  --workspace <path>      Workspace root")
	fmt.Fprintln(w, "  --output <human|json>   Output format")
	fmt.Fprintln(w, "  --timeout <duration>   Request timeout (e.g. 30s)")
	fmt.Fprintln(w, "  -v, --verbose           Verbose logging")
}

func splitCommands(args []string) ([]Command, error) {
	if len(args) == 0 {
		return nil, errors.New("missing command")
	}
	if runIdx := compositePrepareRunIndex(args); runIdx > 0 {
		return []Command{
			{Name: args[0], Args: args[1:runIdx]},
			{Name: args[runIdx], Args: args[runIdx+1:]},
		}, nil
	}
	return []Command{{Name: args[0], Args: args[1:]}}, nil
}

func compositePrepareRunIndex(args []string) int {
	if !isCompositePrepareRun(args) {
		return -1
	}
	if args[0] == "prepare" {
		return findPrepareAliasRunIndex(args)
	}
	return findRunIndex(args)
}

func isCompositePrepareRun(args []string) bool {
	if len(args) < 2 {
		return false
	}
	switch {
	case args[0] == "prepare":
		return findPrepareAliasRunIndex(args) > 0
	case strings.HasPrefix(args[0], "prepare:"):
		return findRunIndex(args) > 0
	default:
		return false
	}
}

func findRunIndex(args []string) int {
	for i := 1; i < len(args); i++ {
		if !isRunCommandToken(args[i]) {
			continue
		}
		if isPrepareArgValue(args, i) {
			continue
		}
		if isCompositeRunBoundary(args, i) {
			return i
		}
	}
	return -1
}

func findPrepareAliasRunIndex(args []string) int {
	hasRef := false
	for i := 1; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--watch" || arg == "--no-watch" || arg == "--help" || arg == "-h":
			continue
		case arg == "--provenance-path" || arg == "--ref" || arg == "--ref-mode":
			if i+1 >= len(args) {
				return -1
			}
			i++
			continue
		case arg == "--ref-keep-worktree":
			continue
		case strings.HasPrefix(arg, "--ref=") || strings.HasPrefix(arg, "--ref-mode="):
			continue
		case arg == "--":
			return -1
		default:
			if strings.HasPrefix(arg, "-") {
				return -1
			}
			if !hasRef {
				hasRef = true
				continue
			}
			if isCompositeRunBoundary(args, i) {
				return i
			}
			return -1
		}
	}
	return -1
}

func isPrepareArgValue(args []string, idx int) bool {
	if idx <= 1 {
		return false
	}
	prev := args[idx-1]
	switch strings.TrimSpace(args[0]) {
	case "prepare:psql":
		return prev == "--provenance-path" ||
			prev == "--ref" ||
			prev == "--ref-mode" ||
			prev == "--image" ||
			prev == "-f" ||
			prev == "--file"
	case "prepare:mongo":
		return prev == "--provenance-path" ||
			prev == "--ref" ||
			prev == "--ref-mode" ||
			prev == "--image" ||
			prev == "-f" ||
			prev == "--file" ||
			prev == "--eval"
	case "prepare:lb":
		return prev == "--provenance-path" ||
			prev == "--ref" ||
			prev == "--ref-mode" ||
			prev == "--image" ||
			prev == "--changelog-file" ||
			prev == "--defaults-file" ||
			prev == "--searchPath" ||
			prev == "--search-path"
	default:
		return prev == "--provenance-path" ||
			prev == "--ref" ||
			prev == "--ref-mode" ||
			prev == "--image"
	}
}

func isCompositeRunBoundary(args []string, idx int) bool {
	if idx <= 0 || idx >= len(args) {
		return false
	}
	token := args[idx]
	if !isRunCommandToken(token) {
		return false
	}
	if strings.HasPrefix(token, "run:") {
		return strings.TrimSpace(strings.TrimPrefix(token, "run:")) != ""
	}
	return looksLikeRunAliasStage(args[idx+1:])
}

func isRunCommandToken(value string) bool {
	return value == "run" || strings.HasPrefix(value, "run:")
}

func looksLikeRunAliasStage(args []string) bool {
	if len(args) == 0 {
		return false
	}
	sawRunControl := false
	for i := 0; i < len(args); i++ {
		arg := strings.TrimSpace(args[i])
		switch {
		case arg == "" || arg == "--":
			return sawRunControl
		case arg == "--help" || arg == "-h":
			return true
		case arg == "--instance" || arg == "--ref" || arg == "--ref-mode":
			sawRunControl = true
			if i+1 >= len(args) {
				return true
			}
			i++
		case arg == "--ref-keep-worktree":
			sawRunControl = true
			continue
		case strings.HasPrefix(arg, "--instance="),
			strings.HasPrefix(arg, "--ref="),
			strings.HasPrefix(arg, "--ref-mode="):
			sawRunControl = true
			continue
		case strings.HasPrefix(arg, "-"):
			return sawRunControl
		default:
			return true
		}
	}
	return sawRunControl
}

func isCommandToken(value string) bool {
	switch value {
	case "alias", "auth", "cache", "discover", "init", "ls", "diff", "rm", "plan", "prepare", "run", "watch", "status", "config", "user", "org":
		return true
	}
	if strings.HasPrefix(value, "prepare:") {
		return true
	}
	if strings.HasPrefix(value, "plan:") {
		return true
	}
	if strings.HasPrefix(value, "run:") {
		return true
	}
	return false
}
