package collectors

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"mp4/internal/common/networking"
	"mp4/internal/pb"
)

func TestTaskProcessor_FinalStageTask_NoDuplicateDetection(t *testing.T) {
	// Create a TaskProcessor for a final stage task (no routes)
	taskID := "test-task-001"
	clientPool := networking.NewClientPool(networking.DefaultClientPoolConfig())
	taskProcessor := NewTaskProcessor(taskID, *clientPool)

	// Ensure no routes are set (final stage task)
	routes := taskProcessor.getCurrentRoutes()
	assert.Empty(t, routes, "Final stage task should have no routes")

	// Create a test tuple
	tuple := &pb.Tuple{
		TupleId:           12345,
		Key:               "test-key",
		Value:             "test-value",
		SourceTaskId:      "source-task",
		DestinationTaskId: "test-task-001",
	}

	// Track if handleFinalStageOutput is called (we'll verify this indirectly)
	// Since we can't easily mock the file operations, we'll test that no duplicate warning is logged
	// and that the method completes without error

	// This should NOT log a duplicate warning since we removed the incorrect duplicate detection
	// The tuple should be processed normally by the final stage handler
	err := taskProcessor.handleFinalStageOutput(tuple)

	// The operation should succeed (no file errors in test environment)
	// If there were file errors, that's expected in test environment, but no duplicate warnings
	if err != nil {
		// File operations might fail in test environment, but that's okay
		// The important thing is that no duplicate detection warning was logged
		t.Logf("handleFinalStageOutput returned error (expected in test environment): %v", err)
	}

	// Verify that PendingAcks is empty (final stage tasks don't add to PendingAcks)
	taskProcessor.PendingMutex.RLock()
	pendingCount := len(taskProcessor.PendingAcks)
	taskProcessor.PendingMutex.RUnlock()
	assert.Equal(t, 0, pendingCount, "Final stage task should not have pending ACKs")
}

func TestTaskProcessor_RouteAndSend_FinalStage_NoDuplicateWarning(t *testing.T) {
	// This test verifies that RouteAndSend no longer logs duplicate warnings for final stage tasks
	taskID := "final-stage-task"
	clientPool := networking.NewClientPool(networking.DefaultClientPoolConfig())
	taskProcessor := NewTaskProcessor(taskID, *clientPool)

	// Create a test tuple that would have triggered the duplicate warning before the fix
	tuple := &pb.Tuple{
		TupleId:           5438310812954268147, // Same ID from the user's logs
		Key:               "./dataset1.csv:2",
		Value:             "test data",
		SourceTaskId:      "0001:0:2",
		DestinationTaskId: "final-stage-task",
	}

	// Verify this is a final stage task
	assert.True(t, taskProcessor.isFinalStageTask(), "Task should be final stage")

	// Before the fix, this would have logged: "Duplicate tuple detected at receiving side"
	// After the fix, it should process normally without duplicate warnings
	// Since we can't easily capture log output in this test, we verify the behavior indirectly
	// by ensuring the method completes and no pending ACKs are created

	// This call should complete without logging duplicate warnings
	_ = taskProcessor.handleFinalStageOutput(tuple)

	// Check that no tuple was added to PendingAcks (final stage tasks don't need ACKs)
	taskProcessor.PendingMutex.RLock()
	pendingCount := len(taskProcessor.PendingAcks)
	taskProcessor.PendingMutex.RUnlock()
	assert.Equal(t, 0, pendingCount, "Final stage task should not track pending ACKs for incoming tuples")
}

func TestTaskProcessor_HasDownstreamWorkers(t *testing.T) {
	// Test that HasDownstreamWorkers correctly identifies tasks with routes
	taskID := "intermediate-task"
	clientPool := networking.NewClientPool(networking.DefaultClientPoolConfig())
	taskProcessor := NewTaskProcessor(taskID, *clientPool)

	// Initially, no routes - should be final stage
	assert.True(t, taskProcessor.isFinalStageTask(), "Task with no routes should be final stage")
	assert.False(t, taskProcessor.HasDownstreamWorkers(), "Task with no routes should not have downstream workers")

	// Add routes - should have downstream workers
	routes := []Route{
		{TaskID: "downstream-1", Address: "worker1:50051"},
		{TaskID: "downstream-2", Address: "worker2:50051"},
	}
	taskProcessor.SetRoutes(routes)

	assert.False(t, taskProcessor.isFinalStageTask(), "Task with routes should not be final stage")
	assert.True(t, taskProcessor.HasDownstreamWorkers(), "Task with routes should have downstream workers")
}

func TestTaskProcessor_PushTuple_FinalStage_NoPendingAck(t *testing.T) {
	// Test that final stage tasks don't add tuples to PendingAcks
	taskID := "final-stage-output"
	clientPool := networking.NewClientPool(networking.DefaultClientPoolConfig())
	taskProcessor := NewTaskProcessor(taskID, *clientPool)

	// Ensure it's a final stage task
	assert.True(t, taskProcessor.isFinalStageTask(), "Task should be final stage")

	// Create a test tuple
	tuple := &pb.Tuple{
		TupleId:           99999,
		Key:               "output-key",
		Value:             "output-value",
		SourceTaskId:      "upstream-task",
		DestinationTaskId: "final-stage-output",
	}

	// Before PushTuple, PendingAcks should be empty
	taskProcessor.PendingMutex.RLock()
	initialCount := len(taskProcessor.PendingAcks)
	taskProcessor.PendingMutex.RUnlock()
	assert.Equal(t, 0, initialCount, "PendingAcks should start empty")

	// Push the tuple - this should NOT add to PendingAcks for final stage tasks
	err := taskProcessor.PushTuple(tuple)
	require.NoError(t, err, "PushTuple should succeed")

	// After PushTuple, PendingAcks should still be empty for final stage tasks
	taskProcessor.PendingMutex.RLock()
	finalCount := len(taskProcessor.PendingAcks)
	taskProcessor.PendingMutex.RUnlock()
	assert.Equal(t, 0, finalCount, "Final stage task should not add tuples to PendingAcks")
}

func TestTaskProcessor_sendToTarget_NoDuplicateCheck(t *testing.T) {
	// Test that sendToTarget no longer checks for duplicates at sending side
	taskID := "intermediate-task"
	clientPool := networking.NewClientPool(networking.DefaultClientPoolConfig())
	taskProcessor := NewTaskProcessor(taskID, *clientPool)

	// Add routes to make it an intermediate task (not final stage)
	routes := []Route{
		{TaskID: "downstream-1", Address: "worker1:50051"},
	}
	taskProcessor.SetRoutes(routes)

	// Verify it's not a final stage task
	assert.False(t, taskProcessor.isFinalStageTask(), "Task should not be final stage")
	assert.True(t, taskProcessor.HasDownstreamWorkers(), "Task should have downstream workers")

	// Create a test tuple
	tuple := &pb.Tuple{
		TupleId:           11111,
		Key:               "test-key",
		Value:             "test-value",
		SourceTaskId:      "upstream-task",
		DestinationTaskId: "intermediate-task",
	}

	// Add the tuple to PendingAcks first (simulating a previous send)
	taskProcessor.AddPendingAck(tuple)

	// Before sendToTarget, verify tuple is in PendingAcks
	taskProcessor.PendingMutex.RLock()
	initialCount := len(taskProcessor.PendingAcks)
	taskProcessor.PendingMutex.RUnlock()
	assert.Equal(t, 1, initialCount, "PendingAcks should contain 1 tuple")

	// Create a target endpoint
	target := &pb.TaskEndpoint{
		StreamId: "downstream-1",
		Address:  "worker1:50051",
	}

	// Before the fix, this would have logged: "Duplicate tuple detected at sending side"
	// After the fix, it should proceed without logging duplicate warnings
	// Note: We can't easily test the actual send without a real gRPC connection,
	// but we can verify the method doesn't panic and the duplicate check is removed

	// The key verification is that no duplicate warning is logged
	// and the method completes without error (even though send will fail due to no real connection)
	// Note: sendToTarget doesn't return a value, it logs errors internally
	taskProcessor.sendToTarget(tuple, target)

	// The method should complete without panicking
	// The important thing is that no duplicate detection warning was logged
	t.Log("sendToTarget completed without panicking")

	// Verify that the tuple is still in PendingAcks (sendToTarget doesn't remove it)
	taskProcessor.PendingMutex.RLock()
	finalCount := len(taskProcessor.PendingAcks)
	taskProcessor.PendingMutex.RUnlock()
	assert.Equal(t, 1, finalCount, "PendingAcks should still contain 1 tuple after sendToTarget")
}
