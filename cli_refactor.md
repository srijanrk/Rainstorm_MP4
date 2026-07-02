# RainStorm CLI Refactor Implementation Plan

## Overview
This document outlines the implementation plan for refactoring the RainStorm CLI to fix command parsing bugs and properly handle quoted arguments, spaces, and complex shell commands.

## Current Problems

### 1. **Double Quote Handling Issues**
- Current parser fails when executable arguments contain double quotes (e.g., `grep "pattern"`)
- Arguments with spaces are not properly handled
- Complex shell commands break the parsing logic

### 2. **Flawed Executable Detection**
- Heuristic logic for detecting executables is unreliable
- Cannot distinguish between executable paths and data file paths
- Fails with arguments containing equals signs or special characters

### 3. **Shell Argument Parsing Not Used**
- Doesn't use Go's `shlex` package for proper shell-style argument parsing
- Manual parsing leads to edge cases and bugs

## Solution Architecture

### Two-Phase Parsing Approach

#### Phase 1: Shell Argument Parsing
Use `shlex.Split()` to properly handle shell arguments:
```go
import "golang.org/x/sys/execabs"

// Properly handles: grep "pattern with spaces" --flag='value with spaces'
args, err := shlex.Split(commandLine)
```

#### Phase 2: Semantic Parsing with Fixed Structure Detection
Leverage the fixed structure of the RainStorm CLI spec:
- **Fixed trailing arguments (last 7)**: `<hydfs_src_directory> <hydfs_dest_filename> <exactly_once> <autoscale_enabled> <INPUT_RATE> <LW> <HW>`
- **Fixed leading arguments (first 2)**: `<Nstages> <Ntasks_per_stage>`
- **Middle section**: Operator configuration

## Implementation Steps

### Step 1: Add Shell Parsing Dependency
- Add `golang.org/x/sys/execabs` package for proper shell argument parsing
- This handles quoted strings, escaped characters, and complex shell syntax

### Step 2: Implement Core Parsing Functions

#### 2.1 Main Parsing Function
```go
func parseJobConfig(args []string) (*pb.JobConfig, error) {
    // Validate minimum arguments
    if len(args) < 9 { // 2 stages + 1 op + 5 fixed + 1 data = 9 minimum
        return nil, fmt.Errorf("insufficient arguments")
    }
    
    // Parse fixed trailing arguments (last 7)
    endIndex := len(args) - 7
    hydfsSource := args[endIndex]
    hydfsDest := args[endIndex+1]
    exactlyOnce, _ := strconv.ParseBool(args[endIndex+2])
    autoscaleEnabled, _ := strconv.ParseBool(args[endIndex+3])
    inputRate, _ := strconv.Atoi(args[endIndex+4])
    lowWatermark, _ := strconv.Atoi(args[endIndex+5])
    highWatermark, _ := strconv.Atoi(args[endIndex+6])
    
    // Parse fixed leading arguments (first 2)
    numStages, _ := strconv.Atoi(args[0])
    tasksPerStage, _ := strconv.Atoi(args[1])
    
    // Parse operators (everything in between)
    opArgs := args[2:endIndex]
    opConfigs, err := parseOperators(opArgs, numStages)
    if err != nil {
        return nil, err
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
```

#### 2.2 Enhanced Operator Parsing
```go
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
```

#### 2.3 Executable Path Detection
```go
func isDefiniteExecutablePath(path string) bool {
    // Must start with path indicators
    if !strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "./") && !strings.HasPrefix(path, "../") {
        return false
    }
    
    // Must not contain spaces (shlex already handled quotes)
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
```

### Step 3: Update Main CLI Function
- Replace the current hacky parsing logic in `handleJobSubmission()`
- Integrate the new parsing functions
- Maintain backward compatibility for simple cases

### Step 4: Create Comprehensive Test Suite

#### Test Cases to Implement

##### Test Case 1: Identity (No Arguments)
```bash
Input: rainstorm 1 3 identity input output true false 100 80 120
Expected: OpConfigs = [{ExePath: "identity", ExeArgs: []}]
```

##### Test Case 2: Pattern Filter (Multiple Arguments)
```bash
Input: rainstorm 1 3 pattern_filter --pattern="error" --case_sensitive=true input output true false 100 80 120
Expected: OpConfigs = [{ExePath: "pattern_filter", ExeArgs: ["--pattern=error", "--case_sensitive=true"]}]
```

##### Test Case 3: Field Extractor (Complex Arguments)
```bash
Input: rainstorm 1 3 field_extractor --fields=3 --delimiter="|" input output true false 100 80 120
Expected: OpConfigs = [{ExePath: "field_extractor", ExeArgs: ["--fields=3", "--delimiter=|"]}]
```

##### Test Case 4: Multi-Stage with Delimiters
```bash
Input: rainstorm 2 3 pattern_filter --pattern="error" --case_sensitive=false -- field_extractor --fields=2 input output true false 100 80 120
Expected: OpConfigs = [
    {ExePath: "pattern_filter", ExeArgs: ["--pattern=error", "--case_sensitive=false"]},
    {ExePath: "field_extractor", ExeArgs: ["--fields=2"]}
]
```

##### Test Case 5: Complex Quoted Arguments
```bash
Input: rainstorm 1 3 pattern_filter --pattern="log_level=ERROR" --case_sensitive=false input output true false 100 80 120
Expected: OpConfigs = [{ExePath: "pattern_filter", ExeArgs: ["--pattern=log_level=ERROR", "--case_sensitive=false"]}]
```

##### Test Case 6: Word Count + Count by Column
```bash
Input: rainstorm 2 3 word_count -- count_by_column --column=0 --delimiter="," input output true false 100 80 120
Expected: OpConfigs = [
    {ExePath: "word_count", ExeArgs: []},
    {ExePath: "count_by_column", ExeArgs: ["--column=0", "--delimiter=,"]}
]
```

##### Test Case 7: Your Original Grep Example
```bash
Input: rainstorm 1 3 grep --pattern="error message" input output true false 100 80 120
Expected: OpConfigs = [{ExePath: "grep", ExeArgs: ["--pattern=error message"]}]
```

### Step 5: Update Documentation and Help
- Update CLI help text with new examples
- Document the `--` delimiter syntax
- Add examples for complex quoted arguments
- Maintain backward compatibility notes

## Benefits of This Approach

### 1. **Robust**
- Handles all shell quoting scenarios correctly
- Works with spaces, special characters, and complex commands
- No more parsing failures with quoted arguments

### 2. **Flexible**
- Works with or without explicit delimiters (`--`)
- Supports operators with 0, 1, or many arguments
- Handles both simple and complex use cases

### 3. **Backward Compatible**
- Existing simple commands continue to work
- No breaking changes for current users
- Gradual adoption of new features

### 4. **User-Friendly**
- Clear visual separation with `--` when needed
- Intuitive flag-style argument handling
- Better error messages for invalid commands

### 5. **Maintainable**
- Clean, well-structured parsing logic
- Comprehensive test coverage
- Easy to extend for future operators

## Implementation Timeline

### Phase 1: Core Parsing Logic (2-3 days)
- [ ] Implement shell parsing dependency
- [ ] Create core parsing functions
- [ ] Implement executable detection logic

### Phase 2: Integration and Testing (2-3 days)
- [ ] Update main CLI function
- [ ] Create comprehensive test suite
- [ ] Test against all real operator examples

### Phase 3: Documentation and Polish (1-2 days)
- [ ] Update CLI help and documentation
- [ ] Add usage examples
- [ ] Final testing and bug fixes

## Success Criteria

- [ ] All test cases pass
- [ ] Handles complex quoted arguments correctly
- [ ] Maintains backward compatibility
- [ ] Supports all existing operators
- [ ] Provides clear error messages
- [ ] Documentation is updated and accurate

## Risk Mitigation

### Risk: Breaking existing commands
**Mitigation**: Comprehensive backward compatibility testing with all existing operator combinations

### Risk: Complex argument parsing edge cases
**Mitigation**: Extensive test suite covering edge cases and real-world usage patterns

### Risk: Performance impact
**Mitigation**: Shell parsing is lightweight and only happens at job submission time

This implementation plan provides a robust, maintainable solution to the CLI parsing issues while ensuring backward compatibility and supporting all current and future operator needs.
