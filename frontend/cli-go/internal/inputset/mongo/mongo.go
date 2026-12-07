package mongo

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/sqlrs/cli/internal/inputset"
)

func NormalizeArgs(args []string, resolver inputset.Resolver) ([]string, error) {
	normalized := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "-f" || arg == "--file":
			if i+1 >= len(args) {
				return nil, inputset.Errorf("missing_file_arg", "Missing value for %s", arg)
			}
			value, err := normalizeFileArg(args[i+1], resolver)
			if err != nil {
				return nil, err
			}
			normalized = append(normalized, arg, value)
			i++
		case strings.HasPrefix(arg, "--file="):
			value, err := normalizeFileArg(strings.TrimPrefix(arg, "--file="), resolver)
			if err != nil {
				return nil, err
			}
			normalized = append(normalized, "--file="+value)
		case arg == "-e" || arg == "--eval":
			normalized = append(normalized, arg)
			if i+1 >= len(args) {
				return nil, inputset.Errorf("missing_value", "Missing value for %s", arg)
			}
			normalized = append(normalized, args[i+1])
			i++
		default:
			if !strings.HasPrefix(arg, "-") && !isPositionalURI(arg) {
				value, err := normalizeFileArg(arg, resolver)
				if err != nil {
					return nil, err
				}
				normalized = append(normalized, value)
				continue
			}
			normalized = append(normalized, arg)
		}
	}
	return normalized, nil
}

func BuildRunSteps(args []string, resolver inputset.Resolver, fs inputset.FileSystem) ([]inputset.RunStep, error) {
	var shared []string
	var steps []inputset.RunStep

	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "-e" || arg == "--eval":
			if i+1 >= len(args) {
				return nil, inputset.Errorf("missing_value", "Missing value for %s", arg)
			}
			stepArgs := append([]string{}, shared...)
			stepArgs = append(stepArgs, "--eval", args[i+1])
			steps = append(steps, inputset.RunStep{Args: stepArgs})
			i++
		case strings.HasPrefix(arg, "--eval="):
			stepArgs := append([]string{}, shared...)
			stepArgs = append(stepArgs, "--eval="+strings.TrimPrefix(arg, "--eval="))
			steps = append(steps, inputset.RunStep{Args: stepArgs})
		case arg == "-f" || arg == "--file":
			if i+1 >= len(args) {
				return nil, inputset.Errorf("missing_file_arg", "Missing value for %s", arg)
			}
			step, err := buildFileStep(shared, args[i+1], resolver, fs)
			if err != nil {
				return nil, err
			}
			steps = append(steps, step)
			i++
		case strings.HasPrefix(arg, "--file="):
			step, err := buildFileStep(shared, strings.TrimPrefix(arg, "--file="), resolver, fs)
			if err != nil {
				return nil, err
			}
			steps = append(steps, step)
		default:
			if !strings.HasPrefix(arg, "-") && !isPositionalURI(arg) {
				step, err := buildFileStep(shared, arg, resolver, fs)
				if err != nil {
					return nil, err
				}
				steps = append(steps, step)
				continue
			}
			shared = append(shared, arg)
		}
	}

	if len(steps) == 0 {
		return []inputset.RunStep{{Args: shared}}, nil
	}
	return steps, nil
}

func ValidateArgs(args []string, resolver inputset.Resolver, fs inputset.FileSystem) []inputset.UserError {
	issues := make([]inputset.UserError, 0, 2)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		var value string
		switch {
		case arg == "-f" || arg == "--file":
			if i+1 >= len(args) {
				issues = append(issues, *inputset.Errorf("missing_file_arg", "missing value for %s", arg))
				continue
			}
			value = args[i+1]
			i++
		case strings.HasPrefix(arg, "--file="):
			value = strings.TrimPrefix(arg, "--file=")
		case arg == "-e" || arg == "--eval":
			if i+1 >= len(args) {
				issues = append(issues, *inputset.Errorf("missing_value", "missing value for %s", arg))
				continue
			}
			i++
			continue
		default:
			if strings.HasPrefix(arg, "-") || isPositionalURI(arg) {
				continue
			}
			value = arg
		}
		if issue, ok := validateLocalFileArg(value, resolver, fs); ok {
			issues = append(issues, issue)
		}
	}
	return issues
}

func Collect(args []string, resolver inputset.Resolver, fs inputset.FileSystem) (inputset.InputSet, error) {
	var paths []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		var value string
		switch {
		case arg == "-f" || arg == "--file":
			if i+1 >= len(args) {
				return inputset.InputSet{}, inputset.Errorf("missing_file_arg", "Missing value for %s", arg)
			}
			value = strings.TrimSpace(args[i+1])
			i++
		case strings.HasPrefix(arg, "--file="):
			value = strings.TrimSpace(strings.TrimPrefix(arg, "--file="))
		case arg == "-e" || arg == "--eval":
			if i+1 >= len(args) {
				return inputset.InputSet{}, inputset.Errorf("missing_value", "Missing value for %s", arg)
			}
			i++
			continue
		default:
			if strings.HasPrefix(arg, "-") || isPositionalURI(arg) {
				continue
			}
			value = strings.TrimSpace(arg)
		}
		if value == "" || value == "-" {
			continue
		}
		path, err := resolver.ResolvePath(value)
		if err != nil {
			return inputset.InputSet{}, err
		}
		paths = append(paths, path)
	}
	if len(paths) == 0 {
		return inputset.InputSet{}, fmt.Errorf("mongosh command has no script file (required for diff)")
	}

	entries := make([]inputset.InputEntry, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		if _, err := fs.Stat(path); err != nil {
			return inputset.InputSet{}, err
		}
		rel, _ := filepath.Rel(resolver.Root, path)
		rel = filepath.ToSlash(rel)
		var hash string
		if oid, ok := fs.(inputset.BlobOIDer); ok {
			h, err := oid.BlobOID(path)
			if err != nil {
				return inputset.InputSet{}, fmt.Errorf("hash %s: %w", path, err)
			}
			hash = h
		} else {
			content, err := fs.ReadFile(path)
			if err != nil {
				return inputset.InputSet{}, fmt.Errorf("read %s: %w", path, err)
			}
			hash = inputset.HashContent(content)
		}
		entries = append(entries, inputset.InputEntry{
			Path:    rel,
			AbsPath: path,
			Hash:    hash,
		})
	}
	return inputset.InputSet{Entries: entries}, nil
}

func buildFileStep(shared []string, value string, resolver inputset.Resolver, fs inputset.FileSystem) (inputset.RunStep, error) {
	if strings.TrimSpace(value) == "" {
		return inputset.RunStep{}, inputset.Errorf("missing_file_arg", "Missing value for --file")
	}
	path, err := resolver.ResolvePath(value)
	if err != nil {
		return inputset.RunStep{}, err
	}
	data, err := fs.ReadFile(path)
	if err != nil {
		return inputset.RunStep{}, err
	}
	stepArgs := append([]string{}, shared...)
	stepArgs = append(stepArgs, "--eval", string(data))
	return inputset.RunStep{Args: stepArgs}, nil
}

func normalizeFileArg(value string, resolver inputset.Resolver) (string, error) {
	if strings.TrimSpace(value) == "" {
		return "", inputset.Errorf("empty_path", "file path is empty")
	}
	if value == "-" {
		return value, nil
	}
	return resolver.ResolvePath(value)
}

func validateLocalFileArg(value string, resolver inputset.Resolver, fs inputset.FileSystem) (inputset.UserError, bool) {
	cleaned := strings.TrimSpace(value)
	switch cleaned {
	case "":
		return *inputset.Errorf("empty_path", "file path is empty"), true
	case "-":
		return inputset.UserError{}, false
	}
	resolved, err := resolver.ResolvePath(cleaned)
	if err != nil {
		if issue, ok := err.(*inputset.UserError); ok {
			return *issue, true
		}
		return inputset.UserError{Code: "invalid_path", Message: err.Error()}, true
	}
	info, err := fs.Stat(resolved)
	if err != nil {
		return *inputset.Errorf("missing_path", "referenced path not found: %s", cleaned), true
	}
	if info.IsDir() {
		return *inputset.Errorf("expected_file", "referenced path must be a file: %s", cleaned), true
	}
	return inputset.UserError{}, false
}

func isPositionalURI(value string) bool {
	return strings.Contains(value, "://")
}
