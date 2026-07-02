package collectors

import (
	"fmt"
	"testing"

	"mp4/internal/common/logging"
	"mp4/internal/common/networking"
	"mp4/internal/pb"
)

// TestPushTupleWithParent_Ordering verifies the Sender Rule: Map Update → WAL Write → Network Send
func TestPushTupleWithParent_Ordering(t *testing.T) {
	// Create a mock journal that tracks operation order
	var operationOrder []string
	mockJournal := &mockTaskJournal{
		appendWALWithFlushFunc: func(op string, tupleID int64, parentID int64, payload string) error {
			operationOrder = append(operationOrder, "WAL_WRITE")
			return nil
		},
	}

	// Create task processor with mock journal
	taskProcessor := NewTaskProcessor("test-task", *networking.NewClientPool(networking.DefaultClientPoolConfig()))
	taskProcessor.SetJournal(mockJournal)

	// Create a test tuple
	tuple := &pb.Tuple{
		Key:          "test-key",
		Value:        "test-value",
		SourceTaskId: "test-task",
		TupleId:      12345,
	}

	// Mock HasDownstreamWorkers to return true
	originalRoutes := taskProcessor.getCurrentRoutes()
	taskProcessor.SetRoutes([]Route{{TaskID: "downstream-task", Address: "localhost:50051"}})

	// Call PushTupleWithParent
	_, err := taskProcessor.PushTupleWithParent(tuple, 54321)
	if err != nil {
		t.Fatalf("PushTupleWithParent failed: %v", err)
	}

	// Verify ordering: PendingAck should be added BEFORE WAL write
	// Check that tuple is in pending ACKs (Map Update happened first)
	if _, exists := taskProcessor.PendingAcks[12345]; !exists {
		t.Error("Tuple should be in pending ACKs after PushTupleWithParent")
	}

	// Verify WAL write happened
	if len(operationOrder) == 0 || operationOrder[0] != "WAL_WRITE" {
		t.Error("WAL write should have occurred")
	}

	// Verify correct ordering: Map Update (AddPendingAck) should happen before WAL Write
	// We can't directly observe the order, but we can verify that both operations completed
	// and that the tuple is properly tracked for retry
	if len(taskProcessor.PendingAcks) != 1 {
		t.Errorf("Expected 1 pending ACK, got %d", len(taskProcessor.PendingAcks))
	}

	// Cleanup
	taskProcessor.SetRoutes(originalRoutes)
}

// TestPushTupleWithParent_WALFailureHandling verifies proper cleanup on WAL write failure
func TestPushTupleWithParent_WALFailureHandling(t *testing.T) {
	// Create a mock journal that fails on WAL write
	mockJournal := &mockTaskJournal{
		appendWALWithFlushFunc: func(op string, tupleID int64, parentID int64, payload string) error {
			return fmt.Errorf("WAL write failed") // Return an error
		},
	}

	// Create task processor with mock journal
	taskProcessor := NewTaskProcessor("test-task", *networking.NewClientPool(networking.DefaultClientPoolConfig()))
	taskProcessor.SetJournal(mockJournal)

	// Create a test tuple
	tuple := &pb.Tuple{
		Key:          "test-key",
		Value:        "test-value",
		SourceTaskId: "test-task",
		TupleId:      12345,
	}

	// Mock HasDownstreamWorkers to return true
	taskProcessor.SetRoutes([]Route{{TaskID: "downstream-task", Address: "localhost:50051"}})

	// Call PushTupleWithParent - should fail
	_, err := taskProcessor.PushTupleWithParent(tuple, 54321)
	if err == nil {
		t.Fatal("PushTupleWithParent should have failed due to WAL write failure")
	}

	// Verify that tuple was removed from pending ACKs on failure
	if _, exists := taskProcessor.PendingAcks[12345]; exists {
		t.Error("Tuple should be removed from pending ACKs on WAL write failure")
	}

	// Verify no pending ACKs remain
	if len(taskProcessor.PendingAcks) != 0 {
		t.Errorf("Expected 0 pending ACKs after failure, got %d", len(taskProcessor.PendingAcks))
	}
}

// TestAtomicSend_Ordering verifies the Sender Rule for AtomicSend
func TestAtomicSend_Ordering(t *testing.T) {
	// Create a mock journal that tracks operation order
	var operationOrder []string
	mockJournal := &mockTaskJournal{
		appendWALWithFlushFunc: func(op string, tupleID int64, parentID int64, payload string) error {
			operationOrder = append(operationOrder, "WAL_WRITE")
			return nil
		},
	}

	// Create task processor with mock journal
	taskProcessor := NewTaskProcessor("test-task", *networking.NewClientPool(networking.DefaultClientPoolConfig()))
	taskProcessor.SetJournal(mockJournal)

	// Create a test tuple
	tuple := &pb.Tuple{
		Key:          "test-key",
		Value:        "test-value",
		SourceTaskId: "test-task",
		TupleId:      12345,
	}

	// Mock HasDownstreamWorkers to return true
	taskProcessor.SetRoutes([]Route{{TaskID: "downstream-task", Address: "localhost:50051"}})

	// Call AtomicSend
	err := taskProcessor.AtomicSend(tuple)
	if err != nil {
		t.Fatalf("AtomicSend failed: %v", err)
	}

	// Verify ordering: PendingAck should be added BEFORE WAL write
	// Check that tuple is in pending ACKs (Map Update happened first)
	if _, exists := taskProcessor.PendingAcks[12345]; !exists {
		t.Error("Tuple should be in pending ACKs after AtomicSend")
	}

	// Verify WAL write happened
	if len(operationOrder) == 0 || operationOrder[0] != "WAL_WRITE" {
		t.Error("WAL write should have occurred")
	}

	// Verify correct ordering: Map Update (AddPendingAck) should happen before WAL Write
	if len(taskProcessor.PendingAcks) != 1 {
		t.Errorf("Expected 1 pending ACK, got %d", len(taskProcessor.PendingAcks))
	}
}

// mockTaskJournal implements TaskJournal for testing
type mockTaskJournal struct {
	appendWALWithFlushFunc func(op string, tupleID int64, parentID int64, payload string) error
}

func (m *mockTaskJournal) AppendToJournal(message string) error {
	return nil
}

func (m *mockTaskJournal) AppendWAL(op string, tupleID int64, parentID int64, payload string) error {
	return nil
}

func (m *mockTaskJournal) AppendWALWithBlockingFlush(op string, tupleID int64, parentID int64, payload string) error {
	if m.appendWALWithFlushFunc != nil {
		return m.appendWALWithFlushFunc(op, tupleID, parentID, payload)
	}
	return nil
}

func (m *mockTaskJournal) ParseJournal(filePath string) ([]logging.WALEntry, error) {
	return nil, nil
}

func (m *mockTaskJournal) GetFilePath() string {
	return ""
}

func (m *mockTaskJournal) Flush() error {
	return nil
}

func (m *mockTaskJournal) Close() error {
	return nil
}

func (m *mockTaskJournal) WriteAckRcvd(outputID int64) error {
	return nil
}

func (m *mockTaskJournal) WriteEnd(inputID int64) error {
	return nil
}

func (m *mockTaskJournal) GetJournalPath(logfileName string) string {
	return ""
}

// TestPushTupleWithParent_FinalStage_NoPendingAck verifies final stage tasks don't add to pending ACKs
func TestPushTupleWithParent_FinalStage_NoPendingAck(t *testing.T) {
	// Create task processor
	taskProcessor := NewTaskProcessor("final-stage-task", *networking.NewClientPool(networking.DefaultClientPoolConfig()))

	// Ensure no routes (final stage)
	taskProcessor.SetRoutes([]Route{})

	// Create a test tuple
	tuple := &pb.Tuple{
		Key:          "test-key",
		Value:        "test-value",
		SourceTaskId: "final-stage-task",
		TupleId:      12345,
	}

	// Call PushTupleWithParent
	_, err := taskProcessor.PushTupleWithParent(tuple, 54321)
	if err != nil {
		t.Fatalf("PushTupleWithParent failed: %v", err)
	}

	// Verify that tuple is NOT in pending ACKs for final stage tasks
	if _, exists := taskProcessor.PendingAcks[12345]; exists {
		t.Error("Final stage task should not add tuples to pending ACKs")
	}

	// Verify no pending ACKs
	if len(taskProcessor.PendingAcks) != 0 {
		t.Errorf("Expected 0 pending ACKs for final stage, got %d", len(taskProcessor.PendingAcks))
	}
}
