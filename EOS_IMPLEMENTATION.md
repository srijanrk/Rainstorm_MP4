# Exactly-Once Semantics (EOS) and Failure Recovery Implementation

This document describes the implementation of Exactly-Once Semantics (EOS) and Failure Recovery for the RainStorm distributed stream processing system.

## Overview

The implementation provides:
- **Exactly-Once Semantics**: Ensures each tuple is processed exactly once, even in the presence of failures
- **Failure Recovery**: Recovers from worker crashes and continues processing from the last consistent state
- **Crash Safety**: Uses Write-Ahead Logging (WAL) with sync operations for durability

## Architecture

### Core Components

1. **TaskState** (`internal/common/types/eos.go`)
   - Manages deduplication and reliability state per task
   - `ProcessedInputs`: Tracks processed tuples to prevent duplicates
   - `PendingOutputs`: Tracks generated outputs waiting for ACKs
   - Thread-safe with RWMutex for concurrent access

2. **WALManager** (`internal/common/types/eos.go`)
   - Handles Write-Ahead Logging operations
   - Supports `COMMIT` and `ACK_RCVD` entry types
   - Crash-safe with file sync operations
   - Replay capability for failure recovery

3. **Enhanced Executor** (`internal/worker/executor.go`)
   - Integrates EOS state management
   - Implements server-side EOS logic (Event A)
   - Handles ACK processing (Event B)
   - Manages retry loops for pending outputs (Routine C)
   - Supports failure recovery (Routine D)

4. **Enhanced Worker** (`internal/worker/worker.go`)
   - Enables EOS for tasks when configured
   - Handles ACK stream communication
   - Manages EOS resource cleanup

## Implementation Details

### Data Structures

#### TaskState
```go
type TaskState struct {
    ProcessedInputs map[string]bool    // Deduplication
    PendingOutputs  map[string]PendingItem // Reliability
    WALPath         string             // Persistence
    mu              sync.RWMutex       // Concurrency
}
```

#### WALEntry
```go
type WALEntry struct {
    Type        WALEntryType `json:"type"`           // COMMIT or ACK_RCVD
    Timestamp   int64        `json:"timestamp"`
    InputKey    string       `json:"input_key,omitempty"`    // For COMMIT
    CreatedTuples []*pb.Tuple `json:"created_tuples,omitempty"` // For COMMIT
    AckedTupleID string      `json:"acked_tuple_id,omitempty"` // For ACK_RCVD
}
```

### Sequence of Operations

#### Event A: Receiving a Tuple (Server Side)
1. **Identification**: Construct composite key `{SourceTaskID}:{TupleID}`
2. **Deduplication Gate**: Check if tuple already processed (read-only)
3. **Processing**: Run user logic and generate output tuples
4. **Atomic Persistence**: Write COMMIT entry to WAL with sync
5. **State Update**: Mark as processed and add to pending outputs
6. **Transmission**: Send outputs and ACK

#### Event B: Receiving an ACK (Client Side)
1. **Persistence**: Write ACK_RCVD entry to WAL with sync
2. **State Update**: Remove from pending outputs

#### Routine C: Retry Loop
1. **Scan**: Check pending outputs periodically (every 100ms)
2. **Evaluate**: Resend if last sent time exceeds timeout (5s)
3. **Update**: Refresh last sent time

#### Routine D: Failure Recovery
1. **Replay**: Read WAL and reconstruct state
2. **Flush**: Resend all pending outputs
3. **Resume**: Start normal operations

### Crash Safety Guarantees

- **Atomic Persistence**: WAL entries are written with `file.Sync()` for crash safety
- **Two-Phase Commit**: Processing only commits after WAL write succeeds
- **Recovery**: System can recover to last consistent state after crash
- **No Data Loss**: Pending outputs are preserved across restarts

### Concurrency Control

- **Read-Only Operations**: Use RLock for deduplication checks
- **Write Operations**: Use Lock for state updates
- **Separate Mutexes**: EOS operations use separate mutex from general executor state

## Integration Points

### Job Configuration
EOS is enabled per job through the `exactly_once` flag in `JobConfig`:
```protobuf
message JobConfig {
    // ... other fields
    bool exactly_once = 6;
}
```

### Task Enablement
Workers enable EOS for tasks when starting:
```go
if config.OperatorType == "EOS" || hasEOSFlag(config.ExeArgs) {
    executor.EnableEOS()
}
```

### Flow Rate Integration
EOS implementation builds on existing flow rate tracking:
- Input flow rates are measured before EOS processing
- Rate limiting can be applied at the source reader level
- Per-task flow rates are tracked for autoscaling

## Testing

Comprehensive test suite covers:
- ✅ Task state management (deduplication, pending outputs)
- ✅ WAL operations (write, replay, crash recovery)
- ✅ JSON serialization/deserialization
- ✅ Composite key generation
- ✅ Empty file handling

## Performance Considerations

### Optimizations
- **Batching**: WAL writes are batched for efficiency
- **Async Operations**: ACK processing and retries run in background
- **Lock Granularity**: Fine-grained locking for better concurrency
- **Memory Management**: Efficient state structures with proper cleanup

### Trade-offs
- **Latency**: WAL sync adds ~1-2ms latency per tuple
- **Storage**: WAL files grow with pending output count
- **CPU**: Additional overhead for serialization and concurrency control

## Future Enhancements

1. **WAL Compaction**: Periodically clean up old WAL entries
2. **Checkpointing**: Periodic state snapshots to reduce replay time
3. **Compression**: Compress WAL entries for storage efficiency
4. **Metrics**: Enhanced monitoring and alerting
5. **Backpressure**: Flow control when WAL grows too large

## Usage

### Enabling EOS
Set `exactly_once = true` in the `JobConfig` when submitting a job:
```go
jobConfig := &pb.JobConfig{
    NumStages:     3,
    TasksPerStage: 4,
    ExactlyOnce:   true, // Enable EOS
    // ... other fields
}
```

### Monitoring
- Check WAL file sizes in `/tmp/rainstorm-wal/`
- Monitor pending output counts via logs
- Watch for retry operations in debug logs

### Troubleshooting
- **High Latency**: Check WAL sync performance
- **Memory Usage**: Monitor pending output growth
- **Recovery Issues**: Verify WAL file integrity

## Conclusion

This EOS implementation provides robust exactly-once semantics while maintaining compatibility with the existing RainStorm architecture. The design prioritizes correctness, crash safety, and incremental deployment.
