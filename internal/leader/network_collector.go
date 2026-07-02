package leader

import (
	"context"
	"log"
	"strings"
	"sync"
	"time"

	"mp4/internal/common/types"
	"mp4/internal/pb"
)

// LeaderNetworkEmitter implements the Emitter interface for the leader
// It bridges between source reader and worker DataPlane clients
type LeaderNetworkEmitter struct {
	leader *LeaderNode
	routes map[string][]*pb.TaskEndpoint
	mu     sync.RWMutex
}

// NewLeaderNetworkEmitter creates a new leader network emitter
func NewLeaderNetworkEmitter(leader *LeaderNode) *LeaderNetworkEmitter {
	return &LeaderNetworkEmitter{
		leader: leader,
		routes: make(map[string][]*pb.TaskEndpoint),
	}
}

// Emit sends a tuple to the appropriate downstream target based on partitioning
func (lne *LeaderNetworkEmitter) Emit(taskID string, tuple string) {
	lne.mu.RLock()
	targets, ok := lne.routes[taskID]
	lne.mu.RUnlock()

	// No downstream consumers for this task
	if !ok || len(targets) == 0 {
		log.Printf("[LeaderNetworkEmitter] No downstream targets for task %s, dropping tuple: %s", taskID, tuple)
		return
	}

	// Extract key for partitioning (format: "key\tvalue")
	parts := strings.SplitN(tuple, "\t", 2)
	if len(parts) == 0 {
		log.Printf("[LeaderNetworkEmitter] Invalid tuple format, dropping: %s", tuple)
		return
	}
	key := parts[0]

	// Hash-based partitioning: send to specific task based on key hash
	targetIndex := lne.hashKeyToTaskIndex(key, len(targets))
	target := targets[targetIndex]

	log.Printf("[LeaderNetworkEmitter] Partitioning tuple for task %s: key='%s' -> target %s (%d/%d)",
		taskID, key, target.StreamId, targetIndex+1, len(targets))

	// Create a tuple object with proper metadata
	tupleObj := &pb.Tuple{
		Key:          key,
		Value:        strings.Join(parts[1:], "\t"), // Handle cases where value contains tabs
		SourceTaskId: taskID,
		TupleId:      types.GenerateTupleID(), // Unique tuple ID
	}

	// Send to the selected target
	lne.sendTupleToTarget(tupleObj, target)
}

// EmitTuple sends a structured tuple to the appropriate downstream target
func (lne *LeaderNetworkEmitter) EmitTuple(taskID string, tuple *pb.Tuple) {
	lne.mu.RLock()
	targets, ok := lne.routes[taskID]
	lne.mu.RUnlock()

	// No downstream consumers for this task
	if !ok || len(targets) == 0 {
		log.Printf("[LeaderNetworkEmitter] No downstream targets for task %s, dropping tuple", taskID)
		return
	}

	// Use the tuple's key for partitioning
	key := tuple.Key

	// Hash-based partitioning: send to specific task based on key hash
	targetIndex := lne.hashKeyToTaskIndex(key, len(targets))
	target := targets[targetIndex]

	log.Printf("[LeaderNetworkEmitter] Partitioning tuple for task %s: key='%s' -> target %s (%d/%d)",
		taskID, key, target.StreamId, targetIndex+1, len(targets))

	// Send the tuple directly (it already has proper metadata)
	lne.sendTupleToTarget(tuple, target)
}

// sendTupleToTarget sends a tuple to a specific target endpoint
func (lne *LeaderNetworkEmitter) sendTupleToTarget(tuple *pb.Tuple, target *pb.TaskEndpoint) {
	log.Printf("[LeaderNetworkEmitter] Sending tuple to target %s at %s", target.StreamId, target.Address)

	// For worker endpoints, use the leader's existing DataPlane client
	if worker := lne.findWorkerByAddress(target.Address); worker != nil {
		lne.sendToWorker(worker, tuple)
	} else {
		log.Printf("[LeaderNetworkEmitter] No worker found for address %s", target.Address)
	}
}

// findWorkerByAddress finds a worker by its address
func (lne *LeaderNetworkEmitter) findWorkerByAddress(address string) *WorkerInfo {
	lne.leader.mutex.RLock()
	defer lne.leader.mutex.RUnlock()

	for _, worker := range lne.leader.Workers {
		if worker.address == address {
			return worker
		}
	}
	return nil
}

// sendToWorker sends a tuple to a specific worker
func (lne *LeaderNetworkEmitter) sendToWorker(worker *WorkerInfo, tuple *pb.Tuple) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	log.Printf("[LeaderNetworkEmitter] LEADER: About to send tuple to worker %s", worker.id)

	// Create a stream to send the tuple
	stream, err := worker.dataClient.PushTuple(ctx)
	if err != nil {
		log.Printf("[LeaderNetworkEmitter] LEADER: Failed to create stream to worker %s - gRPC CONNECTION ERROR: %v", worker.id, err)
		return
	}

	log.Printf("[LeaderNetworkEmitter] LEADER: Created stream to worker %s, sending tuple", worker.id)

	// Send the tuple with timeout to prevent hanging
	sendDone := make(chan error, 1)
	go func() {
		sendDone <- stream.Send(tuple)
	}()

	select {
	case err := <-sendDone:
		if err != nil {
			log.Printf("[LeaderNetworkEmitter] LEADER: Failed to send tuple to worker %s - STREAM SEND ERROR: %v", worker.id, err)
			return
		}
	case <-ctx.Done():
		log.Printf("[LeaderNetworkEmitter] LEADER: Send operation timed out to worker %s - gRPC HANG DETECTED: %v", worker.id, ctx.Err())
		return
	}

	log.Printf("[LeaderNetworkEmitter] LEADER: Successfully sent tuple to worker %s", worker.id)

	// Start background goroutine to receive ACK
	go func() {
		defer stream.CloseSend() // Close the send side when done

		for {
			// Receive ACK or control message from worker
			controlMsg, err := stream.Recv()
			if err != nil {
				// Stream closed or error - this is normal when worker closes stream
				log.Printf("[LeaderNetworkEmitter] LEADER: ACK stream closed for worker %s: %v", worker.id, err)
				return
			}

			// Check if this is an ACK message
			if ack := controlMsg.GetAck(); ack != nil {
				log.Printf("[LeaderNetworkEmitter] LEADER: Received ACK from worker %s for tuple %d", worker.id, ack.TupleId)
			} else {
				log.Printf("[LeaderNetworkEmitter] LEADER: Received unknown control message from worker %s: %T", worker.id, controlMsg.MessageType)
			}
		}
	}()
}

// hashKeyToTaskIndex computes a hash of the key and maps it to a task index
func (lne *LeaderNetworkEmitter) hashKeyToTaskIndex(key string, numTasks int) int {
	if numTasks <= 0 {
		return 0
	}

	// Simple hash function: sum of ASCII values
	hash := 0
	for _, char := range key {
		hash += int(char)
	}

	// Modulo to get task index
	return hash % numTasks
}

// RegisterRoutes registers output routes for a task
func (lne *LeaderNetworkEmitter) RegisterRoutes(taskID string, endpoints []*pb.TaskEndpoint) {
	lne.mu.Lock()
	defer lne.mu.Unlock()

	lne.routes[taskID] = endpoints
	log.Printf("[LeaderNetworkEmitter] Registered %d routes for task %s", len(endpoints), taskID)
}
