# Implementation Plan: Simplify INFO-level Logs in TaskProcessor

## Overview
Simplify and standardize INFO-level logging across all TaskProcessor components (SourceTask and Executor) to provide consistent, actionable logging with exactly two log points per tuple: when received and when processed/output.

## Types
No new types are needed. The existing logging infrastructure using zap.Logger will be enhanced with consistent formatting.

## Files

### New Files to be Created
- None

### Existing Files to be Modified

#### 1. internal/common/collectors/task_processor.go
**Purpose**: Central routing and tuple processing logic
**Changes**:
- Update `sendToTarget()` method to use simplified INFO format for processed tuples
- Update `handleFinalStageOutput()` method for final stage tasks
- Change ACK-related logs from INFO to DEBUG level
- Remove console output via `fmt.Print` and replace with structured logging

#### 2. internal/common/sources/source_task.go
**Purpose**: Source task tuple reception and initial processing
**Changes**:
- Update `readingLoop()` method to use simplified INFO format for received tuples
- Change ACK-related logs from INFO to DEBUG level

#### 3. internal/worker/executor.go
**Purpose**: Executor tuple processing and output handling
**Changes**:
- Update `flushOutput()` method to use simplified INFO format for processed tuples
- Update `ProcessTuple()` method to use simplified INFO format for received tuples
- Change ACK-related logs from INFO to DEBUG level
- Remove console output via `fmt.Print` and replace with structured logging

#### 4. internal/common/logging/logger.go
**Purpose**: Logging infrastructure (minor enhancement)
**Changes**:
- No changes needed - existing infrastructure supports the new format

## Functions

### New Functions
- None

### Modified Functions

#### TaskProcessor.sendToTarget()
**File**: internal/common/collectors/task_processor.go
**Current**: Uses `fmt.Sprintf` for prefix, inconsistent formatting
**New**: Use simplified INFO format with `[taskID]` prefix, include destination_task_id

#### TaskProcessor.handleFinalStageOutput()
**File**: internal/common/collectors/task_processor.go
**Current**: Uses `fmt.Print` for console output, separate file output
**New**: Use structured logging for both console and file output with simplified format

#### SourceTask.readingLoop()
**File**: internal/common/sources/source_task.go
**Current**: Uses `fmt.Sprintf` for prefix
**New**: Use simplified INFO format with `[taskID]` prefix

#### Executor.flushOutput()
**File**: internal/worker/executor.go
**Current**: Uses `fmt.Sprintf` with `[taskID]` prefix
**New**: Use simplified INFO format with `[taskID]` prefix (consistent with others)

#### Executor.ProcessTuple()
**File**: internal/worker/executor.go
**Current**: Uses `fmt.Sprintf` for prefix
**New**: Use simplified INFO format with `[taskID]` prefix

## Classes
No new classes needed. Existing TaskProcessor, SourceTask, and Executor classes will be enhanced with improved logging.

## Dependencies
- No new dependencies required
- Existing dependencies: go.uber.org/zap, mp4/internal/common/logging, mp4/internal/common/types

## Testing
- Verify log format consistency across all components
- Test tuple lifecycle logging (received → processed)
- Validate destination_task_id inclusion for routed tuples
- Ensure ACK logs are at DEBUG level
- Test final stage task logging (file output)

## Implementation Order
1. Update TaskProcessor.sendToTarget() method
2. Update TaskProcessor.handleFinalStageOutput() method  
3. Update SourceTask.readingLoop() method
4. Update Executor.flushOutput() method
5. Update Executor.ProcessTuple() method
6. Test and validate all logging changes
