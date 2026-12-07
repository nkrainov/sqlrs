package prepare

import (
	"os"
	"path/filepath"
	"strings"
)

func prepareMongoArgs(args []string, stdin *string) (commandPrepared, error) {
	normalized := append([]string{}, args...)
	var inputs []commandInput
	var filePaths []string
	hasQuiet := false
	workDir := ""
	cwd, _ := os.Getwd()

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "" {
			continue
		}

		if arg == "--" {
			if i+1 < len(args) {
				return commandPrepared{}, ValidationError{Code: "invalid_argument", Message: "positional arguments are not allowed"}
			}
			continue
		}

		if isMongoshConnectionFlag(arg) {
			return commandPrepared{}, ValidationError{Code: "invalid_argument", Message: "connection flags are not allowed", Details: arg}
		}

		if arg == "--quiet" {
			hasQuiet = true
			continue
		}

		if handled, err := handleMongoshFileFlag(args, &i, &inputs, &filePaths, &workDir); err != nil {
			return commandPrepared{}, err
		} else if handled {
			continue
		}

		if handled, err := handleMongoshEvalFlag(args, &i, &inputs); err != nil {
			return commandPrepared{}, err
		} else if handled {
			continue
		}

		if strings.HasPrefix(arg, "-") {
			continue
		}

		if strings.Contains(arg, "://") {
			return commandPrepared{}, ValidationError{Code: "invalid_argument", Message: "connection strings are not allowed", Details: arg}
		}
		if err := addMongoshFileInput(arg, &inputs, &filePaths, &workDir); err != nil {
			return commandPrepared{}, err
		}
	}

	if stdin != nil {
		return commandPrepared{}, ValidationError{Code: "invalid_argument", Message: "stdin is not supported by prepare:mongo; pass script files or --eval instead"}
	}
	if workDir == "" && strings.TrimSpace(cwd) != "" {
		workDir = cwd
	}

	if !hasQuiet {
		normalized = append([]string{"--quiet"}, normalized...)
	}
	if len(inputs) == 0 {
		return commandPrepared{}, ValidationError{Code: "invalid_argument", Message: "mongosh script inputs are required"}
	}
	steps, err := buildMongoshSteps(normalized)
	if err != nil {
		return commandPrepared{}, err
	}

	return commandPrepared{
		normalizedArgs: normalized,
		argsNormalized: strings.Join(normalized, " "),
		inputs:         inputs,
		steps:          steps,
		filePaths:      filePaths,
		workDir:        workDir,
	}, nil
}

func isMongoshConnectionFlag(arg string) bool {
	switch arg {
	case "--host", "--port", "-u", "-p", "--username", "--password",
		"--authenticationDatabase", "--authenticationMechanism",
		"--connectionString", "--config":
		return true
	}
	for _, prefix := range []string{"--host=", "--port=", "--username=", "--password=", "--authenticationDatabase=", "--authenticationMechanism=", "--connectionString="} {
		if strings.HasPrefix(arg, prefix) {
			return true
		}
	}
	if strings.HasPrefix(arg, "-u") && len(arg) > 2 {
		return true
	}
	if strings.HasPrefix(arg, "-p") && len(arg) > 2 {
		return true
	}
	return false
}

func handleMongoshFileFlag(args []string, index *int, inputs *[]commandInput, filePaths *[]string, workDir *string) (bool, error) {
	arg := args[*index]
	switch {
	case arg == "-f" || arg == "--file":
		if *index+1 >= len(args) {
			return true, ValidationError{Code: "invalid_argument", Message: "missing value for file flag", Details: arg}
		}
		if err := addMongoshFileInput(args[*index+1], inputs, filePaths, workDir); err != nil {
			return true, err
		}
		*index++
		return true, nil
	case strings.HasPrefix(arg, "--file="):
		value := strings.TrimPrefix(arg, "--file=")
		if value == "" {
			return true, ValidationError{Code: "invalid_argument", Message: "missing value for file flag", Details: arg}
		}
		if err := addMongoshFileInput(value, inputs, filePaths, workDir); err != nil {
			return true, err
		}
		return true, nil
	default:
		return false, nil
	}
}

func handleMongoshEvalFlag(args []string, index *int, inputs *[]commandInput) (bool, error) {
	arg := args[*index]
	switch {
	case arg == "-e" || arg == "--eval":
		if *index+1 >= len(args) {
			return true, ValidationError{Code: "invalid_argument", Message: "missing value for eval flag", Details: arg}
		}
		*inputs = append(*inputs, commandInput{kind: "command", value: args[*index+1]})
		*index++
		return true, nil
	case strings.HasPrefix(arg, "--eval="):
		value := strings.TrimPrefix(arg, "--eval=")
		if value == "" {
			return true, ValidationError{Code: "invalid_argument", Message: "missing value for eval flag", Details: arg}
		}
		*inputs = append(*inputs, commandInput{kind: "command", value: value})
		return true, nil
	default:
		return false, nil
	}
}

func addMongoshFileInput(path string, inputs *[]commandInput, filePaths *[]string, workDir *string) error {
	if path == "-" {
		return ValidationError{Code: "invalid_argument", Message: "stdin is not supported by prepare:mongo; pass a script file instead", Details: path}
	}
	if path == "" {
		return ValidationError{Code: "invalid_argument", Message: "file path is empty"}
	}
	if !filepath.IsAbs(path) {
		return ValidationError{Code: "invalid_argument", Message: "file path must be absolute", Details: path}
	}
	if _, err := os.Stat(path); err != nil {
		return ValidationError{Code: "invalid_argument", Message: "cannot read file", Details: path}
	}
	*inputs = append(*inputs, commandInput{kind: "file", value: path})
	if filePaths != nil {
		*filePaths = append(*filePaths, path)
	}
	if workDir != nil && *workDir == "" {
		*workDir = filepath.Dir(path)
	}
	return nil
}

func buildMongoshSteps(args []string) ([]commandStep, error) {
	shared := make([]string, 0, len(args))
	steps := make([]commandStep, 0, len(args))

	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "-e" || arg == "--eval":
			if i+1 >= len(args) {
				return nil, ValidationError{Code: "invalid_argument", Message: "missing value for eval flag"}
			}
			cmd := args[i+1]
			steps = append(steps, commandStep{
				args:   append(append([]string{}, shared...), "--eval", cmd),
				inputs: []commandInput{{kind: "command", value: cmd}},
			})
			i++
		case strings.HasPrefix(arg, "--eval="):
			cmd := strings.TrimPrefix(arg, "--eval=")
			steps = append(steps, commandStep{
				args:   append(append([]string{}, shared...), "--eval="+cmd),
				inputs: []commandInput{{kind: "command", value: cmd}},
			})
		case arg == "-f" || arg == "--file":
			if i+1 >= len(args) {
				return nil, ValidationError{Code: "invalid_argument", Message: "missing value for file flag"}
			}
			if strings.TrimSpace(args[i+1]) == "-" {
				return nil, ValidationError{Code: "invalid_argument", Message: "stdin is not supported by prepare:mongo; pass a script file instead"}
			}
			step, err := buildMongoshFileStep(shared, "--file", args[i+1])
			if err != nil {
				return nil, err
			}
			steps = append(steps, step)
			i++
		case strings.HasPrefix(arg, "--file="):
			value := strings.TrimPrefix(arg, "--file=")
			if value == "" {
				return nil, ValidationError{Code: "invalid_argument", Message: "missing value for file flag"}
			}
			step, err := buildMongoshFileStep(shared, "--file=", value)
			if err != nil {
				return nil, err
			}
			steps = append(steps, step)
		case strings.HasPrefix(arg, "-"):
			shared = append(shared, arg)
		default:
			step, err := buildMongoshFileStep(shared, "", arg)
			if err != nil {
				return nil, err
			}
			steps = append(steps, step)
		}
	}

	if len(steps) == 0 {
		return []commandStep{{args: append([]string{}, shared...)}}, nil
	}
	return steps, nil
}

func buildMongoshFileStep(shared []string, form string, value string) (commandStep, error) {
	if strings.TrimSpace(value) == "" {
		return commandStep{}, ValidationError{Code: "invalid_argument", Message: "file path is empty"}
	}
	args := append([]string{}, shared...)
	switch form {
	case "--file":
		args = append(args, "--file", value)
	case "--file=":
		args = append(args, "--file="+value)
	default:
		args = append(args, value)
	}
	return commandStep{
		args:   args,
		inputs: []commandInput{{kind: "file", value: value}},
	}, nil
}
