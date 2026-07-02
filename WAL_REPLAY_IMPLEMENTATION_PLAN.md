# Implementation Plan: WAL Replay-from-Log Functionality

## Overview
Implement WAL replay capability for intermediate and sink tasks. When a task is rescheduled via `StartTask()` RPC with a logfile parameter, it replays the log at startup (blocking) to reconstruct state, rebuild pending operations, and re-transmit outputs before returning from `StartTask()`.

## Types
One new type to support WAL replay: WALRecoveryState for tracking replay progress.

**New Types:**
```go
// WALRecoveryState tracks the state of WAL replay operations
type WALRecoveryState struct {
    ProcessedSet map[int64]bool        // tupleID -> was processed
    PendingAcks  map[int64]*pb.Tuple   // outputID -> tuple to resend
    IncompleteInputs map[int64]bool   // inputID -> needs reprocessing
    ReplayedOutputs []int64           // outputs that were re-transmitted
}
```

Existing types enhanced:
- `TaskConfig`: Add logfile field
- `LocalTaskJournal`: Add ParseJournal method
- `TaskProcessor`: Add replay methods
- `Executor`: Add ReplayFromWAL method

## Files

### New Files to be Created
- None

### Existing Files to be Modified

#### 1. api/rainstorm.proto
**Purpose**: Add logfile field to TaskConfig message
**Changes**:
- Add `string logfile = 9;` to TaskConfig message

#### 2. internal/common/logging/journal.go
**Purpose**: Add WAL parsing and recovery helper methods
**Changes**:
- Add `ParseJournal(filePath string) ([]WALEntry, error)` method
- Add `GetJournalPath(logfileName string) string` method
- Add `GetIncompleteInputs(entries []WALEntry) []int64` method
- Add `GetPendingOutputs(entries []WALEntry) []int64` method
- Add `ReconstructProcessedSet(entries []WALEntry) map[int64]bool` method

#### 3. internal/common/collectors/task_processor.go
**Purpose**: Add replay methods for pending outputs and ACK restoration
**Changes**:
- Add `ReplayPendingOutputs(entries []WALEntry) error` method
- Add `RestorePendingAcksFromWAL(entries []WALEntry) error` method

#### 4. internal/worker/executor.go
**Purpose**: Add WAL replay orchestration and integration
**Changes**:
- Add `ReplayFromWAL(logfileName string) error` method
- Add `ReplayIncompleteInputs(entries []WALEntry) error` method
- Modify `NewExecutorWithOperatorPath()` to accept optional logfile parameter
- Modify `Start()` to call ReplayFromWAL before subprocess initialization
- Add logfile field to Executor struct

#### 5. internal/worker/worker.go
**Purpose**: Pass logfile parameter from TaskConfig to executor
**Changes**:
- Modify `StartTask()` to pass `config.Logfile` to executor constructor

## Functions

### New Functions

#### internal/common/logging/journal.go
```go
func (j *LocalTaskJournal) ParseJournal(filePath string) ([]WALEntry, error)
  // Parse WAL entries from journal file

func (j *LocalTaskJournal) GetJournalPath(logfileName string) string
  // Convert logfile name to full path

func GetIncompleteInputs(entries []WALEntry) []int64
  // Return input IDs with START but no END

func GetPendingOutputs(entries []WALEntry) []int64
  // Return output IDs with EMIT but no ACK_RCVD

func ReconstructProcessedSet(entries []WALEntry) map[int64]bool
  // Build ProcessedSet from END entries
```

#### internal/common/collectors/task_processor.go
```go
func (tp *TaskProcessor) ReplayPendingOutputs(entries []WALEntry) error
  // Re-send outputs that were never ACKed

func (tp *TaskProcessor) RestorePendingAcksFromWAL(entries []WALEntry) error
  // Rebuild PendingAcks map from EMIT entries
```

#### internal/worker/executor.go
```go
func (e *Executor) ReplayFromWAL(logfileName string) error
  // Main orchestration for WAL replay

func (e *Executor) ReplayIncompleteInputs(entries []WALEntry) error
  // Handle inputs that need reprocessing
```

### Modified Functions

#### internal/worker/executor.go
```go
func NewExecutorWithOperatorPath(taskID string, exe string, args []string, operatorPath string, logfileName string) (*Executor, error)
  // ADD: logfileName parameter

func (e *Executor) Start() error
  // ADD: Call ReplayFromWAL before subprocess start if logfile provided
```

#### internal/worker/worker.go
```go
func (w *WorkerNode) StartTask(ctx context.Context, config *pb.TaskConfig) (*pb.StartTaskResponse, error)
  // ADD: Pass config.Logfile to executor constructor
```

## Classes
No new classes. Existing classes enhanced with replay capabilities.

**Enhanced Classes:**

1. **LocalTaskJournal**
   - Add WAL parsing and recovery helper methods

2. **TaskProcessor**
   - Add replay methods for pending outputs and ACK restoration

3. **Executor**
   - Add WAL replay orchestration
   - Add logfile field
   - Integrate replay into startup sequence

4. **WorkerNode**
   - Pass logfile parameter from TaskConfig to executor

## Dependencies
No new external dependencies. Uses existing packages:
- `encoding/json` - WAL entry parsing
- `os` - File operations
- `path/filepath` - Path manipulation
- Existing internal packages (logging, collectors, types, pb)

## Testing
Comprehensive testing for WAL replay functionality.

### Unit Tests

1. **journal_recovery_test.go** (NEW - 150 lines)
   - ParseJournal() with various entry patterns
   - GetIncompleteInputs() returns correct entries
   - GetPendingOutputs() finds unacknowledged tuples
   - ReconstructProcessedSet() builds correct state
   - Recovery from various WAL states:
     - Only START (re-process)
     - START + EMIT (re-send)
     - START + EMIT + ACK_RCVD (mark END)
     - START + END (idempotent)

2. **task_processor_replay_test.go** (NEW - 100 lines)
   - ReplayPendingOutputs() re-sends unACKed tuples
   - RestorePendingAcksFromWAL() rebuilds map correctly
   - Verify RouteAndSend called for pending outputs

3. **executor_replay_test.go** (NEW - 150 lines)
   - ReplayFromWAL() restores state correctly
   - Blocking behavior during replay
   - Integration with subprocess startup
   - Error handling for missing/corrupted journals

### Integration Tests

1. **Crash recovery scenario**
   - Start task, process tuple, crash at various points
   - Restart with logfile, verify recovery
   - Test points:
     - Crash after START written
     - Crash after EMIT written
     - Crash after ACK_RCVD written
     - Crash after END written

2. **Multi-stage pipeline recovery**
   - Start 3-stage pipeline
   - Crash intermediate task
   - Verify replay doesn't lose data
   - Verify outputs re-transmitted

3. **Blocking startup verification**
   - StartTask() doesn't return until replay completes
   - Subprocess not started until replay finishes
   - Task ready for data only after replay

### Test Coverage Goals
- WAL parsing: 95%+ coverage
- Replay logic: 100% coverage
- Error handling: 100% coverage
- Integration scenarios: 100% coverage

## Implementation Order
Sequential implementation to maintain working system at each step.

1. **Phase 1: Proto Changes** (10 min)
   - Add logfile field to TaskConfig
   - Regenerate protobuf files

2. **Phase 2: Journal Parsing Infrastructure** (30 min)
   - Add ParseJournal() and helper methods to journal.go
   - Add journal_recovery_test.go with comprehensive tests
   - Result: Can parse WAL and reconstruct state

3. **Phase 3: TaskProcessor Replay Methods** (20 min)
   - Add ReplayPendingOutputs() and RestorePendingAcksFromWAL()
   - Add task_processor_replay_test.go
   - Result: TaskProcessor can replay pending operations

4. **Phase 4: Executor Replay Integration** (40 min)
   - Add ReplayFromWAL() and ReplayIncompleteInputs()
   - Modify constructor and Start() method
   - Add executor_replay_test.go
   - Result: Executors can replay from WAL on startup

5. **Phase 5: Worker Integration** (10 min)
   - Pass logfile from TaskConfig to executor
   - Result: StartTask() with logfile triggers replay

6. **Phase 6: Integration Testing** (30 min)
   - Test full crash recovery scenarios
   - Verify blocking behavior
   - Test error conditions

## Success Criteria

### Functional Requirements
- ✅ logfile field in TaskConfig proto
- ✅ ParseJournal() correctly reads and reconstructs state
- ✅ ReplayFromWAL() called before subprocess in Start()
- ✅ StartTask() blocks until replay completes
- ✅ Pending outputs re-transmitted to downstream
- ✅ ProcessedSet prevents duplicate processing
- ✅ No data loss in recovery scenarios
- ✅ Source tasks skip replay (only intermediate/sink)

### Non-Functional Requirements
- Replay time < 2 seconds for typical workloads
- No measurable performance degradation from replay
- Memory usage scales with WAL size
- Error handling for corrupted/missing journals

### Testing Requirements
- 95%+ code coverage for replay logic
- 100% coverage for error handling
- All recovery scenarios tested
- Integration tests pass with crash recovery
- Zero data loss in recovery tests

## Risk Mitigation

### Risk 1: WAL File Corruption
**Mitigation**: Add checksum validation when parsing, graceful degradation on parse errors

### Risk 2: Replay Performance
**Mitigation**: Implement streaming parsing for large WAL files, add progress logging

### Risk 3: State Inconsistency
**Mitigation**: Comprehensive test suite validates all recovery scenarios before deployment

### Risk 4: Blocking Startup
**Mitigation**: Add timeout mechanism, log replay progress for monitoring

## Conclusion

This plan provides a complete path to WAL replay functionality with minimal risk. The implementation is additive, maintains existing behavior, and provides strong recovery guarantees. Success requires disciplined adherence to the implementation order and thorough testing at each phase.
