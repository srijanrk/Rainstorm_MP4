package main

import (
	"fmt"
	"mp4/internal/pb"
	"strconv"
	"strings"
)

func parseJobConfig(args []string) (*pb.JobConfig, error) {
	// Reconstruct the command line to use shlex for proper parsing
	// This is a bit of a hack because we receive already split args from os.Args,
	// but os.Args splitting doesn't respect quotes in the way we want if they were preserved 
	// (actually, shell passes them split, but maybe we want to support a string input or handle it better).
	// WAIT: os.Args is already split by the shell. 
	// If the user runs: rainstorm submit 1 3 grep "foo bar" ...
	// os.Args will be ["rainstorm", "submit", "1", "3", "grep", "foo bar", ...]
	// The quotes are consumed by the shell.
	// shlex.Split is useful if we were reading the command line from a string (e.g. from a file or REPL).
	// The plan says:
	// "Use shlex.Split() to properly handle shell arguments: args, err := shlex.Split(commandLine)"
	// But where do we get 'commandLine'?
	// misuse of the plan?
	// If the user invokes the binary from bash, bash ALREADY splits arguments.
	// "Current parser fails when executable arguments contain double quotes (e.g., grep "pattern")"
	// If I run `rainstorm submit ... grep "pattern"`, Go receives `grep` and `pattern`.
	// If I run `rainstorm submit ... grep "pattern with spaces"`, Go receives `grep` and `pattern with spaces` as one arg.
	// So os.Args is ALREADY correctness parsed by the shell relative to quotes.
	
	// The problem the plan mentions: "Current parser fails when executable arguments contain double quotes"
	// Maybe they mean passing quotes *inside* the argument?
	// e.g. `grep --pattern="value"`
	
	// Issue #2: "flawed executable detection".
	// The main issue in the current code (main.go) is that it tries to *group* arguments into stages using heuristics.
	// It iterates through args and tries to guess which one is the next executable.
	
	// The plan suggests re-parsing. But re-parsing os.Args joined by space is dangerous because we lose the original shell splitting (spaces in args vs spaces between args).
	// If we accept `os.Args`, we should trust it for splitting.
	// UNLESS the user is passing the entire command as one string? No, standard CLI usage.
	
	// Check the plan again.
	// "Use shlex.Split(commandLine)"
	// Maybe the intention is to support a mode where we pass the config as a single string?
	// Or maybe the author of the plan misunderstood how os.Args works, OR they want to support preserving quotes?
	// If I receive `grep` `pattern="foo bar"`, `os.Args` has `pattern=foo bar` (quotes removed by shell).
	// If I want to preserve quotes, I can't recover them from os.Args easily.
	
	// HOWEVER, the logic for *grouping* args is flawed in `main.go`.
	// `parseOperators` function in the plan takes `args []string`.
	// It iterates and looks for executables or `--`.
	
	// So I will use the `args` passed to the function (which come from os.Args) directly.
	// I will NOT use `shlex.Split` on `strings.Join(args, " ")` because that introduces bugs (splitting args that contained spaces).
	// Wait, the plan explicitly says:
	// "Use shlex.Split() to properly handle shell arguments"
	// And shows `args, err := shlex.Split(commandLine)`.
	
	// If I strictly follow the plan, I might break things if I don't have the raw command line.
	// But `handleJobSubmission` receives `args []string`.
	// I will treat the input `args` as the list of tokens.
	
	// If the user meant that we process the arguments using the logic:
	// "Properly handles: grep "pattern with spaces" --flag='value with spaces'"
	// If the shell handles this, we get ["grep", "pattern with spaces", "--flag=value with spaces"].
	// The previous code had trouble identifying where one stage ends and the next begins.
	
	// The new logic uses `isDefiniteExecutablePath` and `--` delimiter.
	// This grouping logic is the key value. `shlex` might be irrelevant if we are already given split args, 
	// UNLESS the plan implies we should quote the args again? No that's silly.
	
	// I will assume `args` passed to `parseJobConfig` are already split (from os.Args).
	// I will skip `shlex.Split` if I don't have a raw string.
	// BUT, if I look at `main.go`, `handleJobSubmission` calls `parseJobConfig` (not yet, but will).
	
	// Let's implement `parseJobConfig` taking `[]string`.
	
	// Validate minimum arguments
	// 2 stages + 1 op + 7 fixed = 10 minimum
	if len(args) < 10 {
		return nil, fmt.Errorf("insufficient arguments: expected at least 10, got %d", len(args))
	}

	// Parse fixed trailing arguments (last 7)
	endIndex := len(args) - 7
	hydfsSource := args[endIndex]
	hydfsDest := args[endIndex+1]
	exactlyOnce, err := strconv.ParseBool(args[endIndex+2])
	if err != nil {
		return nil, fmt.Errorf("invalid exactly_once flag: %v", err)
	}
	autoscaleEnabled, err := strconv.ParseBool(args[endIndex+3])
	if err != nil {
		return nil, fmt.Errorf("invalid autoscale_enabled flag: %v", err)
	}
	inputRate, err := strconv.Atoi(args[endIndex+4])
	if err != nil {
		return nil, fmt.Errorf("invalid input_rate: %v", err)
	}
	lowWatermark, err := strconv.Atoi(args[endIndex+5])
	if err != nil {
		return nil, fmt.Errorf("invalid low_watermark: %v", err)
	}
	highWatermark, err := strconv.Atoi(args[endIndex+6])
	if err != nil {
		return nil, fmt.Errorf("invalid high_watermark: %v", err)
	}

	// Parse fixed leading arguments (first 2)
	numStages, err := strconv.Atoi(args[0])
	if err != nil {
		return nil, fmt.Errorf("invalid num_stages: %v", err)
	}
	tasksPerStage, err := strconv.Atoi(args[1])
	if err != nil {
		return nil, fmt.Errorf("invalid tasks_per_stage: %v", err)
	}

	// Parse operators (everything in between)
	opArgs := args[2:endIndex]
	opConfigs, err := parseOperators(opArgs, numStages)
	if err != nil {
		return nil, err
	}
	
	// Validate we found the correct number of stages
	if len(opConfigs) != numStages {
		return nil, fmt.Errorf("expected %d stages, found %d. Use '--' to separate stages if detection is ambiguous", numStages, len(opConfigs))
	}

	return &pb.JobConfig{
		NumStages:        int32(numStages),
		TasksPerStage:    int32(tasksPerStage),
		OpConfigs:        opConfigs,
		HydfsSource:      hydfsSource,
		HydfsDest:        hydfsDest,
		ExactlyOnce:      exactlyOnce,
		AutoscaleEnabled: autoscaleEnabled,
		InputRate:        int32(inputRate),
		LowWatermark:     int32(lowWatermark),
		HighWatermark:    int32(highWatermark),
	}, nil
}

func parseOperators(args []string, numStages int) ([]*pb.OpConfig, error) {
	opConfigs := make([]*pb.OpConfig, 0)
	currentOp := &pb.OpConfig{}

	for _, arg := range args {
		if arg == "--" {
			// Explicit delimiter found
			if currentOp.ExePath != "" {
				opConfigs = append(opConfigs, currentOp)
			}
			currentOp = &pb.OpConfig{}
		} else if isDefiniteExecutablePath(arg) && currentOp.ExePath == "" {
			// This is clearly an executable and we don't have one yet
			currentOp.ExePath = arg
		} else {
			// This is an argument to the current executable
			if currentOp.ExePath == "" {
				// No executable yet, assume this is it (fallback for simple cases)
				currentOp.ExePath = arg
			} else {
				currentOp.ExeArgs = append(currentOp.ExeArgs, arg)
			}
		}
	}

	// Add the last operator
	if currentOp.ExePath != "" {
		opConfigs = append(opConfigs, currentOp)
	}

	return opConfigs, nil
}

func isDefiniteExecutablePath(path string) bool {
	// Must start with path indicators
	if !strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "./") && !strings.HasPrefix(path, "../") {
		return false
	}

	// Must not contain spaces (simple check, though valid paths *can* have spaces, 
	// typically in this CLI we avoid them for executables or expect them to be quoted strings which shell handles 
	// but here we are checking the token itself)
	// If the shell preserved the space (e.g. passed "foo bar" as one arg), it might be a valid path with space.
	// But the heuristics in the plan says:
	// "Must not contain spaces (shlex already handled quotes)"
	// If `shlex` handled quotes, "foo bar" is one token.
	// If we see a space inside the token, it means the token *is* "foo bar".
	// The helper says `strings.Contains(path, " ")` -> return false. 
	// This implies we don't support executables with spaces in their names unless they are explicitly handled?
	// Or maybe it's to avoid confusing it with a sentence?
	// I'll stick to the plan.
	if strings.Contains(path, " ") {
		return false
	}

	// Exclude obvious data files
	dataExtensions := []string{".txt", ".csv", ".log", ".json", ".xml", ".data"}
	for _, ext := range dataExtensions {
		if strings.HasSuffix(path, ext) {
			return false
		}
	}

	// Exclude flag-style arguments (start with --)
	if strings.HasPrefix(path, "--") {
		return false
	}

	return true
}
