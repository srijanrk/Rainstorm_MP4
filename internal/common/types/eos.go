package types

import (
	"fmt"
	"sync"
	"time"

	"mp4/internal/pb"
)

// CompositeKey creates a unique key for deduplication
func CompositeKey(sourceTaskID string, tupleID int64) string {
	return sourceTaskID + ":" + fmt.Sprintf("%d", tupleID)
}

// PendingItem represents an output tuple waiting for ACK
type PendingItem struct {
	TupleData    *pb.Tuple
	LastSentTime time.Time
}

// WALEntryType represents the type of WAL entry
type WALEntryType int

const (
	WALEntryCommit WALEntryType = iota
	WALEntryAckRcvd
)

// WALEntry represents a single entry in the Write-Ahead Log
type WALEntry struct {
	Type          WALEntryType `json:"type"`
	Timestamp     int64        `json:"timestamp"`
	InputKey      string       `json:"input_key,omitempty"`
	CreatedTuples []*pb.Tuple  `json:"created_tuples,omitempty"`
	AckedTupleID  string       `json:"acked_tuple_id,omitempty"`
}

// TaskState holds the state for exactly-once semantics
type TaskState struct {
	ProcessedInputs map[string]bool        `json:"processed_inputs"`
	PendingOutputs  map[string]PendingItem `json:"pending_outputs"`
	WALPath         string                 `json:"wal_path"`
	mu              sync.RWMutex
}

// NewTaskState creates a new task state
func NewTaskState(walPath string) *TaskState {
	return &TaskState{
		ProcessedInputs: make(map[string]bool),
		PendingOutputs:  make(map[string]PendingItem),
		WALPath:         walPath,
	}
}

// IsDuplicate checks if a tuple has been processed before (read-only)
func (ts *TaskState) IsDuplicate(key string) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	_, exists := ts.ProcessedInputs[key]
	return exists
}

// MarkProcessed atomically marks a tuple as processed and adds outputs
func (ts *TaskState) MarkProcessed(inputKey string, outputTuples []*pb.Tuple) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	// Mark input as processed
	ts.ProcessedInputs[inputKey] = true

	// Add outputs to pending
	for _, tuple := range outputTuples {
		ts.PendingOutputs[tuple.Key] = PendingItem{
			TupleData:    tuple,
			LastSentTime: time.Now(),
		}
	}
}

// RemovePending removes a pending output (when ACK received)
func (ts *TaskState) RemovePending(key string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	delete(ts.PendingOutputs, key)
}

// GetPendingOutputs returns a copy of pending outputs
func (ts *TaskState) GetPendingOutputs() map[string]PendingItem {
	ts.mu.RLock()
	defer ts.mu.RUnlock()

	result := make(map[string]PendingItem)
	for k, v := range ts.PendingOutputs {
		result[k] = v
	}
	return result
}

// GetPendingCount returns the number of pending outputs
func (ts *TaskState) GetPendingCount() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return len(ts.PendingOutputs)
}
