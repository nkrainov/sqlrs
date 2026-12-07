package prepare

import (
	"fmt"
	"path"
	"path/filepath"
	"strings"

	engineRuntime "github.com/sqlrs/engine-local/internal/runtime"
)

func buildMongoshExecArgs(args []string, mount *scriptMount) ([]string, string, error) {
	rewritten, workdir, err := rewriteMongoshFileArgs(args, mount)
	if err != nil {
		return nil, "", err
	}
	execArgs := []string{
		"mongosh",
		"--quiet",
		"mongodb://127.0.0.1:27017/sqlrs",
	}
	execArgs = append(execArgs, rewritten...)
	return execArgs, workdir, nil
}

func buildMongoshManagedExecArgs(args []string, mount *scriptMount) ([]string, string, error) {
	rewritten, workdir, err := rewriteMongoshFileArgs(args, mount)
	if err != nil {
		return nil, "", err
	}
	execArgs := engineRuntime.ManagedMongoArgs()
	execArgs = append(execArgs, rewritten...)
	return execArgs, workdir, nil
}

func rewriteMongoshFileArgs(args []string, mount *scriptMount) ([]string, string, error) {
	if mount == nil {
		return append([]string{}, args...), "", nil
	}
	rewritten := make([]string, 0, len(args))
	workdir := ""
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "-f" || arg == "--file":
			if i+1 >= len(args) {
				return nil, "", fmt.Errorf("missing value for file flag: %s", arg)
			}
			mapped, err := mapMongoshScriptArg(args[i+1], mount, &workdir)
			if err != nil {
				return nil, "", err
			}
			rewritten = append(rewritten, arg, mapped)
			i++
		case strings.HasPrefix(arg, "--file="):
			value := strings.TrimPrefix(arg, "--file=")
			mapped, err := mapMongoshScriptArg(value, mount, &workdir)
			if err != nil {
				return nil, "", err
			}
			rewritten = append(rewritten, "--file="+mapped)
		default:
			if !strings.HasPrefix(arg, "-") && filepath.IsAbs(arg) {
				mapped, err := mapMongoshScriptArg(arg, mount, &workdir)
				if err != nil {
					return nil, "", err
				}
				rewritten = append(rewritten, mapped)
				continue
			}
			rewritten = append(rewritten, arg)
		}
	}
	return rewritten, workdir, nil
}

func mapMongoshScriptArg(value string, mount *scriptMount, workdir *string) (string, error) {
	if value == "-" {
		return value, nil
	}
	mapped, err := mapScriptPath(value, mount)
	if err != nil {
		return "", err
	}
	if *workdir == "" && mapped != "-" {
		*workdir = path.Dir(mapped)
	}
	return mapped, nil
}
