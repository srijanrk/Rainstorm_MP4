package collectors

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"
	"mp4/internal/common/logging"
	"mp4/internal/common/networking"
	"mp4/internal/common/types"
	"mp4/internal/pb"
)

// TaskProcessor provides common functionality for both source tasks and executors
// It encapsulates shared logic for routing, ACK management, retry logic, rate limiting, and output handling
type TaskProcessor struct {
	// Shared state
	TaskID     string
	Router     Router
	ClientPool networking.ClientPool

	// Journal for WAL entries
	journal logging.TaskJournal

	// ACK callback for notifying executor of ACKs
	ackCallback func(outputID int64)

	// ACK management (shared)
	PendingAcks   map[int64]*pb.Tuple
	ProcessedAcks map[int64]bool // Track already-processed ACKs to prevent duplicates
	PendingMutex  sync.RWMutex
	AckChan       chan *pb.AckMessage

	// Retry tracking - prevent duplicate sends within retry interval
	LastSendTime map[int64]time.Time // Track when each tuple was last sent

	// Backpressure - limit pending tuples to prevent unbounded memory growth
	maxPendingAcks int

	// Route management (hot-swappable)
	Routes   []Route
	RoutesMu sync.RWMutex

	// Retry logic (shared)
	RetryInterval time.Duration
	RetryStop     chan struct{}

	// Rate limiting
	rateLimiter *RateLimiter

	// Output handling for final stage tasks
	OutputFile *os.File

	// Statistics
	stats struct {
		emitted uint64
		errors  uint64
	}

	// Lifecycle
	Ctx        context.Context
	CancelFunc context.CancelFunc
	Mu         sync.RWMutex
	isRunning  bool
}

// NewTaskProcessor creates a new TaskProcessor with the given configuration
func NewTaskProcessor(taskID string, clientPool networking.ClientPool) *TaskProcessor {
	ctx, cancel := context.WithCancel(context.Background())

	return &TaskProcessor{
		TaskID:         taskID,
		Router:         DefaultRouter(),
		ClientPool:     clientPool,
		PendingAcks:    make(map[int64]*pb.Tuple),
		ProcessedAcks:  make(map[int64]bool),
		AckChan:        make(chan *pb.AckMessage, 10000),
		LastSendTime:   make(map[int64]time.Time),
		maxPendingAcks: 10000, // Limit pending to 10K tuples for backpressure
		RetryInterval:  3000 * time.Millisecond,
		RetryStop:      make(chan struct{}),
		Ctx:            ctx,
		CancelFunc:     cancel,
	}
}

// GetTaskID returns the task ID
func (tp *TaskProcessor) GetTaskID() string {
	return tp.TaskID
}

// IsRunning returns whether the task is currently running
func (tp *TaskProcessor) IsRunning() bool {
	tp.Mu.RLock()
	defer tp.Mu.RUnlock()
	return tp.isRunning
}

// SetRunning sets the running state
func (tp *TaskProcessor) SetRunning(running bool) {
	tp.Mu.Lock()
	defer tp.Mu.Unlock()
	tp.isRunning = running
}

// GetContext returns the task context
func (tp *TaskProcessor) GetContext() context.Context {
	return tp.Ctx
}

// Cancel cancels the task context
func (tp *TaskProcessor) Cancel() {
	tp.CancelFunc()
}

// SetRateLimit enables rate limiting for this task processor
// rate: tokens per second (average rate)
// burst: burst capacity (not used in this simple implementation)
func (tp *TaskProcessor) SetRateLimit(rate float64, burst float64) {
	if rate > 0 {
		tp.rateLimiter = NewRateLimiter(rate, burst)
		logging.GetLogger().With(zap.String("component", "task")).Info("Rate limiting enabled",
			zap.String("task_id", tp.TaskID),
			zap.Float64("rate", rate),
			zap.Float64("burst", burst))
	} else {
		tp.rateLimiter = nil
		logging.GetLogger().With(zap.String("component", "task")).Info("Rate limiting disabled",
			zap.String("task_id", tp.TaskID))
	}
}

// SetRoutes updates the routes for this task with hot-swapping capability
// Routes take effect immediately for the next tuple
func (tp *TaskProcessor) SetRoutes(routes []Route) {
	tp.RoutesMu.Lock()
	defer tp.RoutesMu.Unlock()

	// Sort routes by TaskID to ensure deterministic partitioning
	sortedRoutes := make([]Route, len(routes))
	copy(sortedRoutes, routes)
	sort.Slice(sortedRoutes, func(i, j int) bool {
		return sortedRoutes[i].TaskID < sortedRoutes[j].TaskID
	})

	tp.Routes = sortedRoutes

	logging.GetLogger().With(zap.String("component", "task")).Info("Routes updated for task",
		zap.String("task_id", tp.TaskID),
		zap.Int("route_count", len(sortedRoutes)))
}

// getCurrentRoutes safely gets the current routes
func (tp *TaskProcessor) getCurrentRoutes() []Route {
	tp.RoutesMu.RLock()
	defer tp.RoutesMu.RUnlock()

	routes := make([]Route, len(tp.Routes))
	copy(routes, tp.Routes)
	return routes
}

// RouteAndSend routes a tuple to the appropriate downstream target and sends it
func (tp *TaskProcessor) RouteAndSend(tuple *pb.Tuple) {
	// Check if this is a final stage task (no routes)
	if tp.isFinalStageTask() {
		// Handle final stage output with simplified ACK (START → END)
		if err := tp.handleFinalStageOutput(tuple); err != nil {
			logging.GetLogger().With(zap.String("component", "task")).Error("Failed to handle final stage output",
				zap.String("task_id", tp.TaskID),
				zap.Error(err))
			tp.incrementErrors()
			return
		}
		tp.incrementEmitted()

		// Log successful production
		logging.GetLogger().Info(fmt.Sprintf("[%s] Successfully produced tuple", tp.TaskID),
			zap.String("task_id", tp.TaskID),
			zap.Int64("tuple_id", tuple.TupleId),
			zap.String("key", tuple.Key))
		return
	}

	// Regular routing logic for non-final stage tasks
	routes := tp.getCurrentRoutes()

	// Check for valid routes (routes with non-empty addresses)
	validRoutes := make([]Route, 0, len(routes))
	for _, route := range routes {
		if route.Address != "" {
			validRoutes = append(validRoutes, route)
		}
	}

	// Extract task IDs for routing (already sorted)
	taskIDs := make([]string, len(validRoutes))
	for i, route := range validRoutes {
		taskIDs[i] = route.TaskID
	}

	// Route using HashRouter (will use sorted taskIDs for deterministic partitioning)
	selectedTaskID := tp.Router.Route(tp.TaskID, tuple.Key, taskIDs)[0]

	// Find the route with matching TaskID
	var selectedRoute Route
	for _, route := range validRoutes {
		if route.TaskID == selectedTaskID {
			selectedRoute = route
			break
		}
	}

	// Create endpoint for sending
	endpoint := &pb.TaskEndpoint{
		StreamId: selectedRoute.TaskID,
		Address:  selectedRoute.Address,
	}

	// Send the tuple
	tp.sendToTarget(tuple, endpoint)

	// Log successful production
	logging.GetLogger().Info(fmt.Sprintf("[%s] Successfully produced tuple", tp.TaskID),
		zap.String("task_id", tp.TaskID),
		zap.Int64("tuple_id", tuple.TupleId),
		zap.String("key", tuple.Key))
}

// sendToTarget sends a tuple to a specific target endpoint using bidirectional streaming
func (tp *TaskProcessor) sendToTarget(tuple *pb.Tuple, target *pb.TaskEndpoint) {
	// Set the destination task ID from the stream ID
	tuple.DestinationTaskId = target.StreamId

	// Get bidirectional stream with ACK handler
	stream, err := tp.ClientPool.GetBidirectionalStream(tp.TaskID, target.Address,
		func(ack *pb.AckMessage) {
			logging.GetLogger().Debug("Task processor received ACK",
				zap.String("task_id", tp.TaskID),
				zap.Int64("tuple_id", ack.TupleId))

			// Send ACK to channel for processing by ACK handler
			// CRITICAL: Use blocking send with context check - never drop ACKs!
			// Dropping ACKs causes PendingAcks to grow unbounded and system deadlock
			select {
			case tp.AckChan <- ack:
				logging.GetLogger().With(zap.String("component", "task")).Debug("ACK successfully sent to channel",
					zap.String("task_id", tp.TaskID),
					zap.Int64("tuple_id", ack.TupleId))
			case <-tp.Ctx.Done():
				// Only skip ACK if task is shutting down
				logging.GetLogger().With(zap.String("component", "task")).Debug("Skipping ACK due to context cancellation",
					zap.String("task_id", tp.TaskID),
					zap.Int64("tuple_id", ack.TupleId))
			}
		})

	if err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to get bidirectional stream",
			zap.String("task_id", tp.TaskID),
			zap.String("target_address", target.Address),
			zap.Error(err))
		tp.incrementErrors()
		return
	}

	// Send the tuple - let gRPC's natural flow control handle backpressure
	// gRPC will block when the receiver's buffers are full, providing per-stream backpressure
	// Use a goroutine with context cancellation to allow shutdown during blocking
	sendDone := make(chan error, 1)
	go func() {
		sendDone <- stream.Send(tuple)
	}()

	select {
	case err := <-sendDone:
		if err != nil {
			logging.GetLogger().With(zap.String("component", "task")).Error("Failed to send tuple via bidirectional stream",
				zap.String("task_id", tp.TaskID),
				zap.String("target_address", target.Address),
				zap.String("stream_id", target.StreamId),
				zap.String("tuple_key", tuple.Key),
				zap.String("source_task_id", tuple.SourceTaskId),
				zap.Int64("tuple_id", tuple.TupleId),
				zap.Error(err))
			// Invalidate the stale stream so next retry creates a fresh one
			tp.ClientPool.InvalidateBidirectionalStream(tp.TaskID, target.Address)
			tp.incrementErrors()
			return
		}
	case <-tp.Ctx.Done():
		// Task is shutting down - don't wait for send to complete
		logging.GetLogger().With(zap.String("component", "task")).Info("Send cancelled due to task shutdown",
			zap.String("task_id", tp.TaskID),
			zap.String("target_address", target.Address),
			zap.Int64("tuple_id", tuple.TupleId))
		return
	}

	// Track the send time to prevent duplicate retries
	tp.PendingMutex.Lock()
	tp.LastSendTime[tuple.TupleId] = time.Now()
	tp.PendingMutex.Unlock()

	tp.incrementEmitted()
}

// AddPendingAck adds a tuple to the pending ACK map
// BACKPRESSURE: If pending tuples exceed maxPendingAcks, this blocks until space is available
func (tp *TaskProcessor) AddPendingAck(tuple *pb.Tuple) {
	// Backpressure: wait if we have too many pending tuples
	for {
		tp.PendingMutex.RLock()
		pendingCount := len(tp.PendingAcks)
		tp.PendingMutex.RUnlock()

		if pendingCount < tp.maxPendingAcks {
			break
		}

		// Too many pending - wait for ACKs to clear
		logging.GetLogger().With(zap.String("component", "task")).Warn("Backpressure: waiting for pending ACKs to clear",
			zap.String("task_id", tp.TaskID),
			zap.Int("pending_count", pendingCount),
			zap.Int("max_pending", tp.maxPendingAcks))

		// Check if we should exit
		select {
		case <-tp.Ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
			// Continue checking
		}
	}

	tp.PendingMutex.Lock()
	defer tp.PendingMutex.Unlock()

	if tp.PendingAcks == nil {
		tp.PendingAcks = make(map[int64]*pb.Tuple)
	}

	tp.PendingAcks[tuple.TupleId] = tuple
}

// RemovePendingAck removes a tuple from the pending ACK map and returns the tuple
func (tp *TaskProcessor) RemovePendingAck(tupleID int64) (*pb.Tuple, bool) {
	tp.PendingMutex.Lock()
	defer tp.PendingMutex.Unlock()

	tuple, exists := tp.PendingAcks[tupleID]
	if exists {
		delete(tp.PendingAcks, tupleID)
		delete(tp.LastSendTime, tupleID)
	}

	return tuple, exists
}

// addPendingAck is a private helper method for internal use
func (tp *TaskProcessor) addPendingAck(tuple *pb.Tuple) {
	tp.AddPendingAck(tuple)
}

// removePendingAck is a private helper method for internal use
func (tp *TaskProcessor) removePendingAck(tupleID int64) (*pb.Tuple, bool) {
	return tp.RemovePendingAck(tupleID)
}

// StartRetryGoroutine starts a background goroutine that periodically re-emits
// all tuples in the pendingAcks map every retryInterval milliseconds
// This method can be called from both SourceTask and Executor
func (tp *TaskProcessor) StartRetryGoroutine() {
	tp.startRetryGoroutineWithWG(nil)
}

// startRetryGoroutineWithWG starts a retry goroutine with optional WaitGroup management
func (tp *TaskProcessor) startRetryGoroutineWithWG(wg *sync.WaitGroup) {
	if wg != nil {
		wg.Add(1)
		defer wg.Done()
	}

	logging.GetLogger().With(zap.String("component", "task")).Info("Task processor starting retry goroutine",
		zap.String("task_id", tp.TaskID),
		zap.Duration("retry_interval", tp.RetryInterval))

	ticker := time.NewTicker(tp.RetryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			now := time.Now()

			// Lock pendingAcks map and collect all pending tuples that haven't been sent recently
			tp.PendingMutex.RLock()
			pendingTuples := make([]*pb.Tuple, 0, len(tp.PendingAcks))
			for tupleID, tuple := range tp.PendingAcks {
				// Only retry tuples that haven't been sent in the last retry interval
				// This prevents duplicate sends within a single retry cycle
				lastSend := tp.LastSendTime[tupleID]
				if now.Sub(lastSend) >= tp.RetryInterval {
					pendingTuples = append(pendingTuples, tuple)
				}
			}
			tp.PendingMutex.RUnlock()

			// Re-emit pending tuples that are eligible for retry
			if len(pendingTuples) > 0 {
				var tupleIDs []int64
				for _, tuple := range pendingTuples {
					tp.RouteAndSend(tuple)
					tupleIDs = append(tupleIDs, tuple.TupleId)
					logging.GetLogger().Debug("Task processor retrying tuple",
						zap.String("task_id", tp.TaskID),
						zap.Int64("tuple_id", tuple.TupleId),
						zap.String("key", tuple.Key))
				}

				logging.GetLogger().With(zap.String("component", "task")).Info("Task processor retrying pending tuples",
					zap.String("task_id", tp.TaskID),
					zap.Int("retry_count", len(pendingTuples)),
					zap.Int64s("tuple_ids", tupleIDs))
			}

		case <-tp.RetryStop:
			logging.GetLogger().With(zap.String("component", "task")).Info("Task processor stopping retry goroutine",
				zap.String("task_id", tp.TaskID))
			return
		}
	}
}

// GetAckChan returns the ACK channel for receiving ACKs
func (tp *TaskProcessor) GetAckChan() chan<- *pb.AckMessage {
	return tp.AckChan
}

// StartAckHandler starts the ACK handler goroutine for processing incoming ACKs
// This method can be called from both SourceTask and Executor
func (tp *TaskProcessor) StartAckHandler() {
	defer func() {
		logging.GetLogger().With(zap.String("component", "task")).Info("Task processor ACK handler stopped",
			zap.String("task_id", tp.TaskID))
	}()

	logging.GetLogger().With(zap.String("component", "task")).Info("Task processor ACK handler started",
		zap.String("task_id", tp.TaskID))

	for {
		select {
		case ack, ok := <-tp.AckChan:
			if !ok {
				// ACK channel closed - stop handling ACKs
				logging.GetLogger().With(zap.String("component", "task")).Info("Task processor ACK channel closed",
					zap.String("task_id", tp.TaskID))
				return
			}

			if ack == nil {
				continue
			}

			// Check for duplicate ACK using ProcessedAcks map
			tp.PendingMutex.Lock()
			if _, alreadyProcessed := tp.ProcessedAcks[ack.TupleId]; alreadyProcessed {
				tp.PendingMutex.Unlock()
				logging.GetLogger().With(zap.String("component", "task")).Debug("Duplicate ACK received, ignoring",
					zap.String("task_id", tp.TaskID),
					zap.Int64("tuple_id", ack.TupleId))
				continue
			}
			tp.ProcessedAcks[ack.TupleId] = true
			tp.PendingMutex.Unlock()

			// Write ACK_RCVD to journal
			if err := tp.WriteAckRcvd(ack.TupleId); err != nil {
				logging.GetLogger().With(zap.String("component", "task")).Error("Failed to write ACK_RCVD",
					zap.String("task_id", tp.TaskID),
					zap.Int64("tuple_id", ack.TupleId),
					zap.Error(err))
			}

			// Process the ACK and remove from pending map
			_, exists := tp.removePendingAck(ack.TupleId)

			// Log successful ACK processing
			if exists {
				logging.GetLogger().Debug("Successfully processed ACK",
					zap.String("task_id", tp.TaskID),
					zap.Int64("tuple_id", ack.TupleId))

				// Notify executor of ACK for completion tracking
				if tp.ackCallback != nil {
					tp.ackCallback(ack.TupleId)
				}
			} else {
				logging.GetLogger().Debug("Received ACK for tuple not in pending map (may have been processed already)",
					zap.String("task_id", tp.TaskID),
					zap.Int64("tuple_id", ack.TupleId))
			}

		case <-tp.Ctx.Done():
			logging.GetLogger().With(zap.String("component", "task")).Info("Task processor ACK handler stopping due to context cancellation",
				zap.String("task_id", tp.TaskID))
			return
		}
	}
}

// Stop gracefully stops the task processor
func (tp *TaskProcessor) Stop() {
	tp.SetRunning(false)

	// Close output file if open
	if err := tp.closeOutputFile(); err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to close output file during stop",
			zap.String("task_id", tp.TaskID),
			zap.Error(err))
	}

	// Close ACK channel to stop ACK handler
	// Use a safe close pattern to avoid panic if channel is already closed
	defer func() {
		if r := recover(); r != nil {
			logging.GetLogger().With(zap.String("component", "task")).Warn("Recovered from panic while closing ACK channel",
				zap.String("task_id", tp.TaskID),
				zap.Any("panic", r))
		}
	}()
	close(tp.AckChan)

	// Stop retry goroutine
	if tp.RetryStop != nil {
		close(tp.RetryStop)
	}

	// Cancel context
	tp.Cancel()
}

// HasDownstreamWorkers checks if this task has downstream workers to send tuples to
// Returns true if this task sends to downstream workers, false if it's a final stage task
func (tp *TaskProcessor) HasDownstreamWorkers() bool {
	return len(tp.getCurrentRoutes()) > 0
}

// isFinalStageTask detects if this is a final stage task by checking if there are no routes
// A final stage task has len(routes) == 0, meaning it writes output directly instead of sending to downstream workers
func (tp *TaskProcessor) isFinalStageTask() bool {
	routes := tp.getCurrentRoutes()
	return len(routes) == 0
}

// OpenOutputFile opens the output file for writing
// If filePath is empty, no file is opened (console-only output)
func (tp *TaskProcessor) OpenOutputFile(filePath string) error {
	if filePath == "" {
		return nil // Console-only output
	}

	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to open output file %s: %v", filePath, err)
	}

	tp.OutputFile = file
	logging.GetLogger().With(zap.String("component", "task")).Info("Opened output file",
		zap.String("task_id", tp.TaskID),
		zap.String("file_path", filePath))
	return nil
}

// closeOutputFile closes the output file if it's open
func (tp *TaskProcessor) closeOutputFile() error {
	if tp.OutputFile != nil {
		err := tp.OutputFile.Close()
		if err != nil {
			logging.GetLogger().With(zap.String("component", "task")).Error("Failed to close output file",
				zap.String("task_id", tp.TaskID),
				zap.Error(err))
			return err
		}
		tp.OutputFile = nil
		logging.GetLogger().With(zap.String("component", "task")).Info("Closed output file",
			zap.String("task_id", tp.TaskID))
	}
	return nil
}

// writeOutputLine writes a single line to the output file or console synchronously
func (tp *TaskProcessor) writeOutputLine(tuple *pb.Tuple) error {
	// Format line with taskID prefix for file output
	fileLine := fmt.Sprintf("[%s] %s\t%s\n", tp.TaskID, tuple.Key, tuple.Value)

	// Write to console using structured logging
	logging.GetLogger().Info(fmt.Sprintf("[%s] Final stage output", tp.TaskID),
		zap.String("task_id", tp.TaskID),
		zap.String("key", tuple.Key),
		zap.String("value", tuple.Value))

	// Write to file if open (with taskID prefix)
	if tp.OutputFile != nil {
		if _, err := tp.OutputFile.WriteString(fileLine); err != nil {
			return fmt.Errorf("failed to write to output file: %v", err)
		}
	}

	return nil
}

// handleFinalStageOutput handles output for final stage tasks with simplified ACK (START → END)
func (tp *TaskProcessor) handleFinalStageOutput(tuple *pb.Tuple) error {
	// 1. Write START entry to journal
	payload, _ := json.Marshal(tuple)
	if err := tp.writeStartEntry(tuple.TupleId, string(payload)); err != nil {
		return fmt.Errorf("failed to write START entry: %v", err)
	}

	// 2. Write output to file/console synchronously
	if err := tp.writeOutputLine(tuple); err != nil {
		return fmt.Errorf("failed to write output: %v", err)
	}

	// 3. Write END entry to journal (completes the transaction)
	if err := tp.writeEndEntry(tuple.TupleId); err != nil {
		return fmt.Errorf("failed to write END entry: %v", err)
	}

	return nil
}

// writeStartEntry writes a START entry to the journal for final stage tasks
func (tp *TaskProcessor) writeStartEntry(inputID int64, payload string) error {
	if tp.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return tp.journal.AppendWAL("START", inputID, 0, payload)
}

// writeEndEntry writes an END entry to the journal for final stage tasks
func (tp *TaskProcessor) writeEndEntry(inputID int64) error {
	if tp.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return tp.journal.AppendWAL("END", inputID, 0, "")
}

// incrementEmitted increments the emitted count
func (tp *TaskProcessor) incrementEmitted() {
	tp.stats.emitted++
}

// incrementErrors increments the error count
func (tp *TaskProcessor) incrementErrors() {
	tp.stats.errors++
}

// WriteStart writes a START entry to the journal
func (tp *TaskProcessor) WriteStart(inputID int64, payload string) error {
	if tp.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return tp.journal.AppendWAL("START", inputID, 0, payload)
}

// WriteEnd writes an END entry to the journal
func (tp *TaskProcessor) WriteEnd(inputID int64) error {
	if tp.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return tp.journal.AppendWAL("END", inputID, 0, "")
}

// WriteEmit writes an EMIT entry to the journal
func (tp *TaskProcessor) WriteEmit(parentID, outputID int64, payload string) error {
	if tp.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return tp.journal.AppendWAL("EMIT", outputID, parentID, payload)
}

// WriteAckRcvd writes an ACK_RCVD entry to the journal
func (tp *TaskProcessor) WriteAckRcvd(outputID int64) error {
	if tp.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return tp.journal.AppendWAL("ACK_RCVD", outputID, 0, "")
}

// WriteEmitWithFlush writes an EMIT entry to the journal with blocking flush
// This ensures the tuple is durably stored before sending on the network
func (tp *TaskProcessor) WriteEmitWithFlush(parentID, outputID int64, payload string) error {
	if tp.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return tp.journal.AppendWALWithBlockingFlush("EMIT", outputID, parentID, payload)
}

// SetJournal sets the journal for this task processor
func (tp *TaskProcessor) SetJournal(journal logging.TaskJournal) {
	tp.journal = journal
}

// SetAckCallback sets the callback function for ACK notifications
func (tp *TaskProcessor) SetAckCallback(callback func(outputID int64)) {
	tp.ackCallback = callback
}

// PushTuple is the main entry point for produced tuples
// It handles the complete tuple lifecycle: ID assignment, persistence, ACK tracking, and routing
func (tp *TaskProcessor) PushTuple(tuple *pb.Tuple) error {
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

	// 3. Use atomic send protocol to ensure proper ordering:
	// Map Update → WAL Write → Network Send
	return tp.AtomicSend(tuple)
}

// AtomicSend implements the atomic send protocol to prevent tuple dropping
// Ensures: PendingAck Registration → WAL Write with Flush → Network Send
func (tp *TaskProcessor) AtomicSend(tuple *pb.Tuple) error {
	// 1. Register in PendingAcks FIRST (before any I/O operations)
	// This ensures the tuple is tracked before we attempt to send it
	if tp.HasDownstreamWorkers() {
		tp.AddPendingAck(tuple)
	}

	// 2. Persist to WAL with blocking flush
	// This ensures the tuple is durably stored before sending on the network
	payload, _ := json.Marshal(tuple)
	if err := tp.WriteEmitWithFlush(0, tuple.TupleId, string(payload)); err != nil {
		// If WAL write fails, remove from pending ACKs and return error
		if tp.HasDownstreamWorkers() {
			tp.RemovePendingAck(tuple.TupleId)
		}
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to persist EMIT entry with flush",
			zap.String("task_id", tp.TaskID),
			zap.Int64("tuple_id", tuple.TupleId),
			zap.Error(err))
		return err
	}

	// 3. ONLY THEN send on network
	// At this point, the tuple is durably stored and tracked for retry
	tp.RouteAndSend(tuple)
	return nil
}

// PushTupleWithParent pushes a tuple with a parent relationship for journaling
// Implements the Sender Rule: Map Update → WAL Write → Network Send
// For final stage tasks, this delegates to RouteAndSend which uses handleFinalStageOutput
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

	// 3. Check if this is a final stage task (no downstream workers)
	// Final stage tasks don't need EMIT entries or pending ACKs
	// They use START → write output → END instead
	if tp.isFinalStageTask() {
		// Delegate to RouteAndSend which will call handleFinalStageOutput
		tp.RouteAndSend(tuple)
		return tuple.TupleId, nil
	}

	// 4. Register in PendingAcks FIRST (before any I/O operations)
	// This ensures the tuple is tracked before we attempt to send it
	tp.AddPendingAck(tuple)

	// 5. Persist to WAL with blocking flush (EMIT entry)
	// This ensures the tuple is durably stored before sending on the network
	payload, _ := json.Marshal(tuple)
	if err := tp.WriteEmitWithFlush(parentID, tuple.TupleId, string(payload)); err != nil {
		// If WAL write fails, remove from pending ACKs and return error
		tp.RemovePendingAck(tuple.TupleId)
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to persist EMIT entry with flush",
			zap.String("task_id", tp.TaskID),
			zap.Int64("tuple_id", tuple.TupleId),
			zap.Error(err))
		return 0, err
	}

	// 6. ONLY THEN send on network
	// At this point, the tuple is durably stored and tracked for retry
	tp.RouteAndSend(tuple)

	return tuple.TupleId, nil
}

// sortRoutes sorts routes by TaskID for deterministic partitioning
func sortRoutes(routes []Route) []Route {
	sortedRoutes := make([]Route, len(routes))
	copy(sortedRoutes, routes)
	sort.Slice(sortedRoutes, func(i, j int) bool {
		return sortedRoutes[i].TaskID < sortedRoutes[j].TaskID
	})
	return sortedRoutes
}

// RegisterRoutes registers output routes for this task
func (tp *TaskProcessor) RegisterRoutes(routes []Route) {
	tp.SetRoutes(routes)
}

// GetRoutes returns a copy of the current routes for this task
func (tp *TaskProcessor) GetRoutes() []Route {
	return tp.getCurrentRoutes()
}

// ForwardAck forwards ACKs to upstream tasks
func (tp *TaskProcessor) ForwardAck(taskID string, ack *pb.AckMessage) {
	// For now, just log the ACK forwarding
	// In a distributed system, this would send the ACK back to the upstream task
	logging.GetLogger().Debug("Forwarding ACK upstream",
		zap.String("task_id", tp.TaskID),
		zap.String("upstream_task_id", taskID),
		zap.Int64("tuple_id", ack.TupleId))
}

// GetStats returns statistics for this task
func (tp *TaskProcessor) GetStats() *TaskStats {
	return &TaskStats{
		emitted: tp.stats.emitted,
		errors:  tp.stats.errors,
	}
}

// TaskStats represents statistics for a task
type TaskStats struct {
	emitted uint64
	errors  uint64
}

// IncrementEmitted increments the emitted count
func (ts *TaskStats) IncrementEmitted() {
	ts.emitted++
}

// IncrementErrors increments the error count
func (ts *TaskStats) IncrementErrors() {
	ts.errors++
}

// GetEmitted returns the emitted count
func (ts *TaskStats) GetEmitted() uint64 {
	return ts.emitted
}

// GetErrors returns the error count
func (ts *TaskStats) GetErrors() uint64 {
	return ts.errors
}
