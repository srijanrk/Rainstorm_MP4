# Tuple Flow Fix Summary

## Issue Identified

The `PushTupleWithParent` method in `internal/common/collectors/task_processor.go` violated the **Sender Rule** from the Bucket Brigade fault-tolerance protocol.

### The Problem

**Original (WRONG) Order:**
```go
// 1. Persist to WAL (EMIT entry with parent)
payload, _ := json.Marshal(tuple)
if err := tp.WriteEmit(parentID, tuple.TupleId, string(payload)); err != nil {
    // ...
}

// 2. Add to pending ACKs for retry logic
tp.AddPendingAck(tuple)

// 3. Route and send downstream
tp.RouteAndSend(tuple)
```

This violated the **Sender Rule** which requires:
**Map Update → WAL Write → Network Send**

### The Failure Scenario

If the process crashed between `WriteEmit()` and `AddPendingAck()`, the tuple would be:
1. ✅ Logged to WAL (durable storage)
2. ❌ **NOT in the pending ACK map** (so it won't be retried)
3. ❌ **NOT sent to downstream** (because crash occurred before network send)

This breaks the "never drop a tuple" guarantee because the tuple is lost - it's in the WAL but won't be retransmitted on recovery.

## The Fix

**Corrected (RIGHT) Order:**
```go
// 1. Assign unique tuple ID if not provided
if tuple.TupleId == 0 {
    tuple.TupleId = types.GenerateTupleID()
}

// 2. Set source task ID if not provided
if tuple.SourceTaskId == "" {
    tuple.SourceTaskId = tp.TaskID
}

// 3. Register in PendingAcks FIRST (before any I/O operations)
// This ensures the tuple is tracked before we attempt to send it
if tp.HasDownstreamWorkers() {
    tp.AddPendingAck(tuple)
}

// 4. Persist to WAL with blocking flush
// This ensures the tuple is durably stored before sending on the network
payload, _ := json.Marshal(tuple)
if err := tp.WriteEmitWithFlush(parentID, tuple.TupleId, string(payload)); err != nil {
    // If WAL write fails, remove from pending ACKs and return error
    if tp.HasDownstreamWorkers() {
        tp.RemovePendingAck(tuple.TupleId)
    }
    logging.GetLogger().With(zap.String("component", "task")).Error("Failed to persist EMIT entry with flush",
        zap.String("task_id", tp.TaskID),
        zap.Int64("tuple_id", tuple.TupleId),
        zap.Error(err))
    return 0, err
}

// 5. ONLY THEN send on network
// At this point, the tuple is durably stored and tracked for retry
tp.RouteAndSend(tuple)
```

### Key Improvements

1. **Correct Ordering**: Now follows **Map Update → WAL Write → Network Send**
2. **Blocking Flush**: Uses `WriteEmitWithFlush()` instead of `WriteEmit()` for durability
3. **Proper Error Handling**: If WAL write fails, tuple is removed from pending ACKs
4. **Conditional Pending ACKs**: Only adds to pending ACKs if there are downstream workers

## Verification

### Tests Added

Created comprehensive protocol compliance tests in `internal/common/collectors/protocol_compliance_test.go`:

1. **`TestPushTupleWithParent_Ordering`**: Verifies correct ordering of operations
2. **`TestPushTupleWithParent_WALFailureHandling`**: Verifies proper cleanup on WAL write failure
3. **`TestAtomicSend_Ordering`**: Verifies AtomicSend also follows correct ordering
4. **`TestPushTupleWithParent_FinalStage_NoPendingAck`**: Verifies final stage tasks don't add to pending ACKs

### Test Results

All tests pass successfully:
```
=== RUN   TestPushTupleWithParent_Ordering
--- PASS: TestPushTupleWithParent_Ordering (16.51s)
=== RUN   TestPushTupleWithParent_WALFailureHandling
--- PASS: TestPushTupleWithParent_WALFailureHandling (0.00s)
=== RUN   TestAtomicSend_Ordering
--- PASS: TestAtomicSend_Ordering (16.51s)
=== RUN   TestPushTupleWithParent_FinalStage_NoPendingAck
--- PASS: TestPushTupleWithParent_FinalStage_NoPendingAck (0.00s)
PASS
```

## Impact

### Before Fix
- **Tuple Loss Risk**: Tuples could be lost if process crashed between WAL write and pending ACK registration
- **Protocol Violation**: Violated the Sender Rule from Bucket Brigade architecture
- **Inconsistent Behavior**: Different ordering than `AtomicSend()` method

### After Fix
- **Tuple Safety**: Guarantees no tuple loss under failure scenarios
- **Protocol Compliance**: Follows the Sender Rule correctly
- **Consistent Behavior**: Same ordering as `AtomicSend()` method
- **Proper Error Handling**: Clean failure handling with rollback

## Files Modified

1. **`internal/common/collectors/task_processor.go`**: Fixed `PushTupleWithParent` method ordering
2. **`internal/common/collectors/protocol_compliance_test.go`**: Added comprehensive tests (new file)

## Conclusion

The fix ensures that the RainStorm Bucket Brigade fault-tolerance protocol is correctly implemented, preventing tuple loss under failure scenarios and maintaining the "never drop a tuple" guarantee that is critical for distributed stream processing systems.
