# RainStorm Bucket Brigade Implementation Evaluation

This document evaluates your `worker.go`, `executor.go`, `task_processor.go`, and `source_task.go` implementation against the RainStorm Bucket Brigade fault-tolerance architecture specification.

## Critical Finding

> **IMPORTANT**: Your implementation largely follows the Bucket Brigade protocol, but there are **ordering concerns** in the `PushTupleWithParent` method that could lead to tuple loss under specific failure scenarios.

---

## Tuple Flow Trace: From PushData() to Downstream Emission

### Phase 1: Source Task (Stage 0) ✅ ALIGNED

| RainStorm Spec | Your Implementation | Status |
|----------------|---------------------|--------|
| **Generate**: Read line from file/socket | `readingLoop()` calls `st.reader.ReadNext()` → reads tuples | ✅ |
| **Construct Tuple**: Create with unique ID | Creates `pb.Tuple{}` then calls `PushTuple()` which assigns ID via `types.GenerateTupleID()` | ✅ |
| **Register**: Add to PendingAckMap | `AtomicSend()` → `AddPendingAck(tuple)` FIRST | ✅ |
| **Persist**: Write EMIT to WAL | `AtomicSend()` → `WriteEmitWithFlush()` with blocking flush | ✅ |
| **Send**: Transmit via gRPC | `AtomicSend()` → `RouteAndSend()` → `sendToTarget()` | ✅ |
| **Wait**: Keep in memory until ACK | `StartRetryGoroutine()` periodically re-sends pending tuples | ✅ |
| **Completion**: On ACK, delete from memory | `StartAckHandler()` → `removePendingAck()` | ✅ |

**Source Task Code Flow**:
```
SourceTask.readingLoop
    ↓ ReadNext
Create pb.Tuple
    ↓
TaskProcessor.PushTuple
    ↓
AtomicSend
    ↓
1. AddPendingAck (Register)
    ↓
2. WriteEmitWithFlush (Persist)
    ↓
3. RouteAndSend (Send)
    ↓
ACK received via AckChan
    ↓
RemovePendingAck
```

**The Sender Rule Compliance**: ✅ `AtomicSend()` correctly implements **Map Update → WAL Write → Network Send**.

---

### Phase 2: Intermediate Task (Stage 1 to N-1) ⚠️ MOSTLY ALIGNED

#### Step A: Reception & Handoff ✅ ALIGNED

| RainStorm Spec | Your Implementation | Files | Status |
|----------------|---------------------|-------|--------|
| **Receive**: Get Tuple | `worker.PushTuple()` receives via gRPC stream | worker.go:790-867 | ✅ |
| **Deduplicate**: Check ProcessedSet | `executor.ProcessTuple()` → `isDuplicate()` | executor.go:779-788 | ✅ |
| **Persist Input**: Write START to WAL | `writeStartEntryWithFlush()` with blocking flush | executor.go:790-797 | ✅ |
| **FLUSH (Blocking)** | `AppendWALWithBlockingFlush()` calls `file.Sync()` | journal.go:154-201 | ✅ |
| **ACK UPSTREAM** | `sendUpstreamAck()` via gRPC stream | executor.go:803-805 | ✅ |
| **Mark Processed** | `markProcessed()` BEFORE ACKing | executor.go:800-801 | ✅ |

**The Receiver Rule Compliance**: ✅ `ProcessTuple()` correctly implements **WAL Write (START) → Blocking Flush → Send Ack**.

```go
// executor.go:790-805 - ProcessTuple() Reception & Handoff
// 1. Deduplicate
if e.isDuplicate(tuple.SourceTaskId, tuple.TupleId) {
    e.sendUpstreamAck(tuple.TupleId)  // ACK immediately for duplicates
    return
}

// 2. Persist with blocking flush
e.writeStartEntryWithFlush(tuple.TupleId, string(payload))

// 3. Mark processed BEFORE ACKing (prevents re-processing on retransmit)
e.markProcessed(tuple.SourceTaskId, tuple.TupleId)

// 4. ACK Upstream - handoff complete
e.sendUpstreamAck(tuple.TupleId)
```

#### Step B: Processing ✅ ALIGNED

| RainStorm Spec | Your Implementation | Status |
|----------------|---------------------|--------|
| **Execute**: Run user code | Tuple sent to subprocess via `Input` channel → `writeInput()` writes to stdin | ✅ |
| **Result**: Produce output tuple(s) | `flushOutput()` decodes gob tuples from subprocess stdout | ✅ |

#### Step C: Transmission ⚠️ ORDERING CONCERN

| RainStorm Spec | Your Implementation | Issue |
|----------------|---------------------|-------|
| **Register**: Add to PendingAckMap FIRST | `PushTupleWithParent()` → `AddPendingAck()` happens AFTER `WriteEmit()` | ⚠️ Wrong Order |
| **Persist Output**: Write EMIT to WAL | `WriteEmit()` (non-blocking flush) | ⚠️ Non-blocking |
| **Send**: Transmit to next stage | `RouteAndSend()` | ✅ |

**Issue Found** in task_processor.go:767-782:

```go
// PushTupleWithParent - WRONG ORDER!
// 3. Persist to WAL (EMIT entry with parent) - This is FIRST
payload, _ := json.Marshal(tuple)
if err := tp.WriteEmit(parentID, tuple.TupleId, string(payload))  // ← WAL FIRST

// 4. Add to pending ACKs for retry logic - This is SECOND
tp.AddPendingAck(tuple)  // ← Pending ACK SECOND

// 5. Route and send downstream
tp.RouteAndSend(tuple)   // ← Network THIRD
```

**Compare to `AtomicSend()` which has correct ordering**:
```go
// AtomicSend - CORRECT ORDER per Sender Rule
// 1. Register in PendingAcks FIRST
tp.AddPendingAck(tuple)       // ← Pending ACK FIRST

// 2. Persist to WAL with blocking flush
tp.WriteEmitWithFlush(...)    // ← WAL SECOND

// 3. ONLY THEN send on network
tp.RouteAndSend(tuple)        // ← Network THIRD
```

> **WARNING**: If the process crashes between `WriteEmit()` and `AddPendingAck()` in `PushTupleWithParent()`, the tuple is logged but won't be retried since it's not in the pending map. This breaks the "never drop a tuple" guarantee.

#### Step D: Finalization ✅ ALIGNED

| RainStorm Spec | Your Implementation | Status |
|----------------|---------------------|--------|
| **Receive Ack** | `StartAckHandler()` receives via `AckChan` | ✅ |
| **Log Confirmation**: Write ACK_RCVD | `WriteAckRcvd()` | ✅ |
| **Remove from Pending** | `removePendingAck()` | ✅ |
| **Close Transaction**: Check children, write END | `onOutputAcked()` → `markInputCompleted()` → `WriteEnd()` | ✅ |

**The Output Rule Compliance**: ✅ via `onOutputAcked()` tracking system:

```go
// executor.go:743-768 - onOutputAcked()
// Check if all outputs for this input are now ACKed
if tracking.AckedCount >= tracking.OutputCount && tracking.OutputCount > 0 {
    // Mark input as completed - writes END to WAL
    e.markInputCompleted(inputID)
    
    // Send final ACK upstream for this input
    go e.sendUpstreamAck(inputID)
    
    // Clean up tracking
    delete(e.inputTracking, inputID)
}
```

---

### Phase 3: Final Task (Sink) ✅ ALIGNED

| RainStorm Spec | Your Implementation | Status |
|----------------|---------------------|--------|
| **Receive** | Same as intermediate | ✅ |
| **Deduplicate** | Same as intermediate | ✅ |
| **Persist Input**: Write START | `handleFinalStageOutput()` → `writeStartEntry()` | ✅ |
| **ACK UPSTREAM** | Via `ProcessTuple()` path | ✅ |
| **Write**: External write | `writeOutputLine()` → writes to file/console | ✅ |
| **Verify**: Check I/O errors | Error returned from `writeOutputLine()` | ✅ |
| **Log**: Write END | `handleFinalStageOutput()` → `writeEndEntry()` | ✅ |

**Final Stage Code Flow** in task_processor.go:592-611:
```go
func (tp *TaskProcessor) handleFinalStageOutput(tuple *pb.Tuple) error {
    // 1. Write START entry to journal
    tp.writeStartEntry(tuple.TupleId, string(payload))

    // 2. Write output to file/console synchronously
    tp.writeOutputLine(tuple)

    // 3. Write END entry (completes transaction)
    tp.writeEndEntry(tuple.TupleId)
    return nil
}
```

---

### Phase 4: Failure & Recovery ✅ ALIGNED

Your `ReplayLog()` implementation in executor.go:837-910 handles all 4 scenarios:

| Scenario | Log State | Your Action | Status |
|----------|-----------|-------------|--------|
| 1 | START A only | `GetIncompleteInputs()` → `reprocessInput()` | ✅ |
| 2 | START A, EMIT B | `GetPendingOutputs()` → `retransmitOutput()` | ✅ |
| 3 | START A, EMIT B, ACK_RCVD B | `completeTransactions()` → `WriteEnd()` | ✅ |
| 4 | START A ... END A | `ReconstructProcessedSet()` → `markProcessed()` | ✅ |

**Recovery helper functions** in journal.go:283-342:
- `GetIncompleteInputs()` - Finds START without END
- `GetPendingOutputs()` - Finds EMIT without ACK_RCVD
- `ReconstructProcessedSet()` - Builds dedup set from END entries

---

## Summary of Alignment

| Rule | Status | Details |
|------|--------|---------|
| **Sender Rule** (AtomicSend) | ✅ | `AtomicSend()` correctly orders Map → WAL → Network |
| **Sender Rule** (PushTupleWithParent) | ⚠️ | Orders WAL → Map → Network (wrong) |
| **Receiver Rule** | ✅ | `ProcessTuple()` correctly orders WAL → Flush → ACK |
| **Output Rule** | ✅ | `onOutputAcked()` waits for all children before END |
| **Deduplication** | ✅ | `ProcessedSet` per source task with in-memory index |
| **Blocking Flush** | ✅ | `AppendWALWithBlockingFlush()` calls `file.Sync()` |
| **Recovery** | ✅ | All 4 scenarios handled in `ReplayLog()` |

---

## Proposed Fix for `PushTupleWithParent`

Change `PushTupleWithParent()` to follow the Sender Rule ordering:

```diff
 func (tp *TaskProcessor) PushTupleWithParent(tuple *pb.Tuple, parentID int64) (int64, error) {
     // Apply rate limiting if enabled
     if tp.rateLimiter != nil {
         tp.rateLimiter.Wait()
     }

     // 1. Assign unique tuple ID if not provided
     if tuple.TupleId == 0 {
         tuple.TupleId = types.GenerateTupleID()
     }

     // 2. Set source task ID if not provided
     if tuple.SourceTaskId == "" {
         tuple.SourceTaskId = tp.TaskID
     }

-    // 3. Persist to WAL (EMIT entry with parent)
+    // 3. Register in PendingAcks FIRST (before any I/O operations)
+    if tp.HasDownstreamWorkers() {
+        tp.AddPendingAck(tuple)
+    }
+
+    // 4. Persist to WAL with blocking flush
     payload, _ := json.Marshal(tuple)
-    if err := tp.WriteEmit(parentID, tuple.TupleId, string(payload)); err != nil {
+    if err := tp.WriteEmitWithFlush(parentID, tuple.TupleId, string(payload)); err != nil {
+        // If WAL write fails, remove from pending ACKs
+        if tp.HasDownstreamWorkers() {
+            tp.RemovePendingAck(tuple.TupleId)
+        }
         logging.GetLogger().With(zap.String("component", "task")).Error("Failed to persist EMIT entry",
             zap.String("task_id", tp.TaskID),
             zap.Int64("tuple_id", tuple.TupleId),
             zap.Error(err))
         return 0, err
     }

-    // 4. Add to pending ACKs for retry logic
-    tp.AddPendingAck(tuple)
-
     // 5. Route and send downstream (supports hot-swappable routes)
     tp.RouteAndSend(tuple)

     return tuple.TupleId, nil
 }
```

---

## Verification Plan

### Automated Tests
1. Run existing unit tests: `go test ./internal/...`
2. Run journal recovery tests: `go test ./internal/common/logging/...`

### Manual Verification
1. Inject crash between WAL write and network send
2. Verify tuple is retried from pending map on recovery
3. Test deduplication with duplicate tuple IDs
