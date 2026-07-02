package types

import (
	"encoding/json"
	"testing"

	"mp4/internal/pb"
)

func TestTaskState_IsDuplicate(t *testing.T) {
	walPath := "/tmp/test_wal_1"
	state := NewTaskState(walPath)

	key := "task1:123"

	// Initially not a duplicate
	if state.IsDuplicate(key) {
		t.Errorf("Expected key %s to not be duplicate initially", key)
	}

	// Mark as processed
	outputTuples := []*pb.Tuple{
		{Key: "output1", Value: "value1", SourceTaskId: "task1", TupleId: 1},
	}
	state.MarkProcessed(key, outputTuples)

	// Now it's a duplicate
	if !state.IsDuplicate(key) {
		t.Errorf("Expected key %s to be duplicate after marking as processed", key)
	}
}

func TestTaskState_MarkProcessed(t *testing.T) {
	walPath := "/tmp/test_wal_2"
	state := NewTaskState(walPath)

	inputKey := "task1:123"
	outputTuples := []*pb.Tuple{
		{Key: "output1", Value: "value1", SourceTaskId: "task1", TupleId: 1},
		{Key: "output2", Value: "value2", SourceTaskId: "task1", TupleId: 2},
	}

	// Mark as processed
	state.MarkProcessed(inputKey, outputTuples)

	// Check processed inputs
	if !state.IsDuplicate(inputKey) {
		t.Errorf("Expected input key %s to be marked as processed", inputKey)
	}

	// Check pending outputs
	pending := state.GetPendingOutputs()
	if len(pending) != 2 {
		t.Errorf("Expected 2 pending outputs, got %d", len(pending))
	}
	if _, exists := pending["output1"]; !exists {
		t.Errorf("Expected output1 to be in pending outputs")
	}
	if _, exists := pending["output2"]; !exists {
		t.Errorf("Expected output2 to be in pending outputs")
	}
}

func TestTaskState_RemovePending(t *testing.T) {
	walPath := "/tmp/test_wal_3"
	state := NewTaskState(walPath)

	key := "task1:123"
	outputTuple := &pb.Tuple{Key: "output1", Value: "value1", SourceTaskId: "task1", TupleId: 1}

	// Add to pending
	state.MarkProcessed(key, []*pb.Tuple{outputTuple})

	// Remove from pending
	state.RemovePending("output1")

	// Check that it's removed
	pending := state.GetPendingOutputs()
	if _, exists := pending["output1"]; exists {
		t.Errorf("Expected output1 to be removed from pending outputs")
	}
}

func TestCompositeKey(t *testing.T) {
	key := CompositeKey("task1", 123)
	expected := "task1:123"
	if key != expected {
		t.Errorf("Expected composite key %s, got %s", expected, key)
	}
}

func TestWALEntry_JSON(t *testing.T) {
	entry := WALEntry{
		Type:      WALEntryCommit,
		Timestamp: 1234567890,
		InputKey:  "task1:123",
		CreatedTuples: []*pb.Tuple{
			{Key: "output1", Value: "value1", SourceTaskId: "task1", TupleId: 1},
		},
	}

	// Marshal to JSON
	data, err := json.Marshal(entry)
	if err != nil {
		t.Errorf("JSON marshal failed: %v", err)
	}

	// Unmarshal from JSON
	var unmarshaled WALEntry
	err = json.Unmarshal(data, &unmarshaled)
	if err != nil {
		t.Errorf("JSON unmarshal failed: %v", err)
	}

	// Check values
	if entry.Type != unmarshaled.Type {
		t.Errorf("Expected type %d, got %d", entry.Type, unmarshaled.Type)
	}
	if entry.Timestamp != unmarshaled.Timestamp {
		t.Errorf("Expected timestamp %d, got %d", entry.Timestamp, unmarshaled.Timestamp)
	}
	if entry.InputKey != unmarshaled.InputKey {
		t.Errorf("Expected input key %s, got %s", entry.InputKey, unmarshaled.InputKey)
	}
	if len(entry.CreatedTuples) != len(unmarshaled.CreatedTuples) {
		t.Errorf("Expected %d created tuples, got %d", len(entry.CreatedTuples), len(unmarshaled.CreatedTuples))
	}
	if entry.CreatedTuples[0].Key != unmarshaled.CreatedTuples[0].Key {
		t.Errorf("Expected created tuple key %s, got %s", entry.CreatedTuples[0].Key, unmarshaled.CreatedTuples[0].Key)
	}
}
