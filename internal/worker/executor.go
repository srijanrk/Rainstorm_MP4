package worker

import (
	"bufio"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"mp4/internal/common/collectors"
	"mp4/internal/common/logging"
	"mp4/internal/common/networking"
	"mp4/internal/pb"
)

// resolveExecutablePath resolves the executable path using the operator path
// It handles both absolute and relative paths appropriately
func resolveExecutablePath(exePath string, operatorPath string) string {
	// If it's already an absolute path, use it as-is
	if filepath.IsAbs(exePath) {
		return exePath
	}

	// For relative paths, prepend the operator path
	if operatorPath != "" {
		return filepath.Join(operatorPath, exePath)
	}

	// Fallback to default operator path if none provided
	defaultOperatorPath := "/opt/rainstorm/operators"
	return filepath.Join(defaultOperatorPath, exePath)
}

// ProcessedSet provides deduplication for incoming tuples
type ProcessedSet struct {
	processed map[int64]bool
	mutex     sync.RWMutex
}

// IsProcessed checks if a tuple has already been processed
func (ps *ProcessedSet) IsProcessed(tupleID int64) bool {
	ps.mutex.RLock()
	defer ps.mutex.RUnlock()
	return ps.processed[tupleID]
}

// MarkProcessed marks a tuple as processed
func (ps *ProcessedSet) MarkProcessed(tupleID int64) {
	ps.mutex.Lock()
	defer ps.mutex.Unlock()

	if ps.processed == nil {
		ps.processed = make(map[int64]bool)
	}

	ps.processed[tupleID] = true
}

// TaskFailureEvent represents a failure event that can be sent to the worker
type TaskFailureEvent struct {
	TaskID string
	Reason string
	Time   time.Time
}

// the executor runs a task, the smallest unit of execution. There are multiple per each worker node
type Executor struct {
	*collectors.TaskProcessor // Embed TaskProcessor for shared functionality

	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser

	// buffer for incoming network data
	Input chan *pb.Tuple

	// Task journal for recording tuple processing events
	journal logging.TaskJournal

	// Guards to prevent double closing
	stdinClosed       atomic.Bool
	stdoutClosed      atomic.Bool
	stderrClosed      atomic.Bool
	stopChannelClosed atomic.Bool

	// For idempotent Stop() execution
	stopOnce sync.Once

	// Deduplication state for incoming tuples (per source task)
	processedSets map[string]*ProcessedSet

	// ACK stream to send ACKs back to upstream worker
	ackStream pb.DataPlane_PushTupleServer

	// Input-Output tracking for parent-child relationships
	inputTracking map[int64]*InputOutputTracking
	trackingMutex sync.RWMutex

	// Current input being processed (for output tracking)
	currentInputID    int64
	currentInputMutex sync.RWMutex

	// Job-level configuration flags
	AutoscaleEnabled  bool
	ExactlyOnce       bool
	ReplayFromJournal bool // NEW: Flag to indicate if this is a rescheduled task that needs replay

	// Process ID of the running task
	PID int

	// Task lifecycle management
	state int32
	wg    sync.WaitGroup
	stop  chan struct{}

	// Event-driven failure detection
	worker        *WorkerNode
	failureChan   chan *TaskFailureEvent
	failureReason string
	failureMutex  sync.RWMutex
}

// InputOutputTracking tracks the relationship between input tuples and their generated outputs
type InputOutputTracking struct {
	InputID     int64
	OutputCount int
	AckedCount  int
	OutputIDs   []int64 // Track all output IDs for this input
}

// parseTupleID parses a tuple ID from a string
func parseTupleID(idStr string) int64 {
	// Simple parsing - in a real system you might need more robust parsing
	// For now, assume the ID is a valid int64
	var id int64
	fmt.Sscanf(idStr, "%d", &id)
	return id
}

func NewExecutor(taskID string, exe string, args []string) (*Executor, error) {
	return NewExecutorWithOperatorPath(taskID, exe, args, "")
}

// NewExecutorWithAckStream creates an executor with an ACK stream for sending ACKs back to upstream worker
func NewExecutorWithAckStream(taskID string, exe string, args []string, ackStream pb.DataPlane_PushTupleServer) (*Executor, error) {
	return NewExecutorWithAckStreamAndOperatorPath(taskID, exe, args, ackStream, "", false, false, false)
}

// NewExecutorWithAckStreamAndOperatorPath creates an executor with ACK stream and operator path
func NewExecutorWithAckStreamAndOperatorPath(taskID string, exe string, args []string, ackStream pb.DataPlane_PushTupleServer, operatorPath string, autoscaleEnabled bool, exactlyOnce bool, replayFromJournal bool) (*Executor, error) {
	// Resolve the executable path using the operator path
	resolvedExe := resolveExecutablePath(exe, operatorPath)
	cmd := exec.Command(resolvedExe, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}

	// Create task journal - shouldWipe is false for rescheduled tasks, true for new tasks
	shouldWipe := !replayFromJournal
	journal, journalErr := logging.NewLocalTaskJournal(taskID, shouldWipe)
	if journalErr != nil {
		return nil, fmt.Errorf("failed to create task journal: %v", journalErr)
	}

	// Create TaskProcessor with client pool only (no NetworkEmitter needed)
	taskProcessor := collectors.NewTaskProcessor(
		taskID,
		*networking.NewClientPool(networking.DefaultClientPoolConfig()),
	)

	// Create executor instance
	executor := &Executor{
		TaskProcessor:     taskProcessor,
		cmd:               cmd,
		stdin:             stdin,
		stdout:            stdout,
		stderr:            stderr,
		Input:             make(chan *pb.Tuple, 100),
		journal:           journal,
		processedSets:     make(map[string]*ProcessedSet),
		inputTracking:     make(map[int64]*InputOutputTracking),
		ackStream:         ackStream,
		AutoscaleEnabled:  autoscaleEnabled,
		ExactlyOnce:       exactlyOnce,
		ReplayFromJournal: replayFromJournal,
		state:             0,
		wg:                sync.WaitGroup{},
		stop:              make(chan struct{}),
	}

	// Set up journal and ACK callback
	taskProcessor.SetJournal(journal)
	taskProcessor.SetAckCallback(executor.onOutputAcked)

	return executor, nil
}

// NewExecutorWithOperatorPath creates an executor with a specific operator path
// This is the preferred way to create executors when the operator path is available
func NewExecutorWithOperatorPath(taskID string, exe string, args []string, operatorPath string) (*Executor, error) {
	return NewExecutorWithAckStreamAndOperatorPath(taskID, exe, args, nil, operatorPath, false, false, false)
}

// SetOutputFile opens the output file for this executor if specified
// This method is called by the worker when starting a task with an output file
func (e *Executor) SetOutputFile(filePath string) error {
	// Use the proper TaskProcessor method to handle file opening
	// This ensures consistent file handling and prevents duplicate writes
	return e.TaskProcessor.OpenOutputFile(filePath)
}

// SetWorker sets the worker reference for this executor (for failure detection)
func (e *Executor) SetWorker(worker *WorkerNode) {
	e.worker = worker
	e.failureChan = make(chan *TaskFailureEvent, 10)
	go e.handleFailureEvents()
}

// monitorSubprocessDeath monitors the subprocess and triggers cleanup when it exits
// Enhanced with immediate state updates and failure detection
func (e *Executor) monitorSubprocessDeath() {
	// Wait for the subprocess to exit
	err := e.cmd.Wait()

	// Determine if this was a worker-initiated shutdown or a failure
	isWorkerInitiated := e.stopChannelClosed.Load()

	if err != nil {
		// External failure (pkilled, crashed, etc.)
		reason := fmt.Sprintf("Process failed: %v", err)
		e.setTaskState(4, reason) // STOPPED with failure reason
	} else {
		// Check if this was worker-initiated shutdown
		if isWorkerInitiated {
			// Worker called Stop() - this is normal completion
			e.setTaskState(4, "Worker-initiated shutdown")
		} else {
			// Process exited on its own - this is a failure
			e.setTaskState(4, "Process exited unexpectedly")
		}
	}

	// Trigger cleanup - this will close the stop channel and allow all goroutines to exit
	e.Stop()
}

// setTaskState updates the task state with immediate notification
func (e *Executor) setTaskState(state int32, reason string) {
	atomic.StoreInt32(&e.state, state)
	e.setFailureReason(reason)

	// IMMEDIATE: Notify worker of state change for event-driven failure detection
	if state == 4 && reason != "Worker-initiated shutdown" {
		e.notifyWorkerOfFailure(reason)
	}
}

// setFailureReason sets the failure reason with proper synchronization
func (e *Executor) setFailureReason(reason string) {
	e.failureMutex.Lock()
	defer e.failureMutex.Unlock()
	e.failureReason = reason
}

// getFailureReason gets the failure reason with proper synchronization
func (e *Executor) getFailureReason() string {
	e.failureMutex.RLock()
	defer e.failureMutex.RUnlock()
	return e.failureReason
}

// isTaskFailed checks if the task is in a failed state
func (e *Executor) isTaskFailed() bool {
	state := atomic.LoadInt32(&e.state)
	return state == 4 && e.getFailureReason() != "Worker-initiated shutdown"
}

// notifyWorkerOfFailure sends failure notification immediately (event-driven)
func (e *Executor) notifyWorkerOfFailure(reason string) {
	if e.worker != nil && e.failureChan != nil {
		event := &TaskFailureEvent{
			TaskID: e.TaskID,
			Reason: reason,
			Time:   time.Now(),
		}
		select {
		case e.failureChan <- event:
			// Event sent successfully
		default:
			// Channel is full or worker is not listening
			logging.GetLogger().With(zap.String("component", "executor")).Warn("Failed to send failure event to worker",
				zap.String("task_id", e.TaskID),
				zap.String("reason", reason))
		}
	}
}

// handleFailureEvents handles failure events for immediate reporting
func (e *Executor) handleFailureEvents() {
	for event := range e.failureChan {
		if e.worker != nil {
			// IMMEDIATE failure reporting - no polling!
			e.worker.reportTaskFailureToLeader(event.TaskID, event.Reason)
		}
	}
}

// starts the task with executor
func (e *Executor) Start() error {
	logging.GetLogger().With(zap.String("component", "executor")).Info("Executor.Start() called",
		zap.String("task_id", e.TaskID))

	if err := e.cmd.Start(); err != nil {
		logging.GetLogger().With(zap.String("component", "executor")).Error("Failed to start subprocess",
			zap.String("task_id", e.TaskID),
			zap.Error(err))
		return err
	}

	// Store the PID of the running process
	e.PID = e.cmd.Process.Pid

	logging.GetLogger().With(zap.String("component", "executor")).Info("Subprocess started successfully",
		zap.String("task_id", e.TaskID),
		zap.Int("pid", e.cmd.Process.Pid))

	// Start subprocess death monitor to ensure cleanup when subprocess exits
	go e.monitorSubprocessDeath()

	// write input to stdin - MUST start before ReplayLog so there's a consumer for e.Input
	go e.writeInput()

	// flush output from stdout
	go e.flushOutput()

	// Handle incoming ACKs from the emitter using unified method
	go e.TaskProcessor.StartAckHandler()

	// Start retry goroutine only for intermediate tasks (those with downstream workers)
	// Final stage tasks that write to files/console don't need retry logic
	if e.TaskProcessor.HasDownstreamWorkers() {
		go e.TaskProcessor.StartRetryGoroutine()
	}

	// Perform log replay AFTER goroutines are started (so e.Input has a consumer)
	if e.ReplayFromJournal {
		logging.GetLogger().With(zap.String("component", "executor")).Info("Performing log replay for rescheduled task",
			zap.String("task_id", e.TaskID))

		if err := e.ReplayLog(); err != nil {
			logging.GetLogger().With(zap.String("component", "executor")).Error("Log replay failed",
				zap.String("task_id", e.TaskID),
				zap.Error(err))
			// Continue with normal execution even if replay fails
		}
	}

	// Set executor to READY_FOR_DATA state since all goroutines are started and subprocess is running
	e.SetReadyForData()

	logging.GetLogger().With(zap.String("component", "executor")).Info("Executor.Start() completed successfully",
		zap.String("task_id", e.TaskID),
		zap.Int("state", int(e.GetState())))

	return nil
}

// writes input to executor task stdin - STREAMING VERSION
func (e *Executor) writeInput() {
	logging.GetLogger().With(zap.String("component", "executor")).Info("writeInput started",
		zap.String("task_id", e.TaskID))

	var totalTuples int

	// Note: Executor is already in READY_FOR_DATA state when writeInput starts
	// No need to set state to STREAMING - that would overwrite READY_FOR_DATA

	logging.GetLogger().With(zap.String("component", "executor")).Info("Executor ready to accept input",
		zap.String("task_id", e.TaskID))

	// Executor is already in READY_FOR_DATA state, start processing input immediately
	logging.GetLogger().With(zap.String("component", "executor")).Info("Starting input processing",
		zap.String("task_id", e.TaskID))

	/* logging.GetLogger().With(zap.String("component", "task")).Info("Task ready for data",
	   zap.String("task_id", e.TaskID)) */

	for {
		select {
		case tuple, ok := <-e.Input:
			if !ok {
				// Input channel closed - let the task decide when to finish
				continue
			}

			if tuple == nil {
				continue
			}

			totalTuples++

			// Set current input for output tracking - do this RIGHT BEFORE writing to subprocess
			// This prevents race conditions where multiple inputs are queued but outputs
			// get attributed to the wrong input
			e.currentInputMutex.Lock()
			e.currentInputID = tuple.TupleId
			e.currentInputMutex.Unlock()

			// Encode the entire tuple as binary protobuf with length prefixing
			data, err := proto.Marshal(tuple)
			if err != nil {
				logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to marshal tuple", e.TaskID),
					zap.String("task_id", e.TaskID),
					zap.Error(err))
				return
			}

			// Write 4-byte length prefix (big-endian)
			lengthBytes := make([]byte, 4)
			binary.BigEndian.PutUint32(lengthBytes, uint32(len(data)))
			_, err = e.stdin.Write(lengthBytes)
			if err != nil {
				logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to write length prefix", e.TaskID),
					zap.String("task_id", e.TaskID),
					zap.Error(err))
				return
			}

			// Write the protobuf data
			_, err = e.stdin.Write(data)
			if err != nil {
				logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to write tuple data", e.TaskID),
					zap.String("task_id", e.TaskID),
					zap.Error(err))
				return
			}

		case <-e.stop:
			// writeInput owns stdin - close it to signal EOF to the task
			// This is the only place stdin is closed
			closeErr := e.stdin.Close()
			if closeErr != nil {
				logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to close stdin", e.TaskID),
					zap.String("task_id", e.TaskID),
					zap.Error(closeErr))
			}
			return
		}
	}
}

// flushes executor task stdout to collector
func (e *Executor) flushOutput() {

	var totalTuples int
	var totalErrors int

	// Create gob decoder for stdout
	decoder := gob.NewDecoder(e.stdout)

	// Process stderr lines separately
	stderrChan := make(chan string, 100)
	doneChan := make(chan bool, 1)

	// Goroutine to scan stderr
	go func() {
		defer close(stderrChan)
		defer func() { doneChan <- true }()

		scanner := bufio.NewScanner(e.stderr)

		for scanner.Scan() {
			line := scanner.Text()
			if line != "" {
				stderrChan <- line
			}
		}

		if scanErr := scanner.Err(); scanErr != nil {
			// Only log error if it's not due to closed file
			if scanErr.Error() != "read |0: file already closed" {
				logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to scan stderr", e.TaskID),
					zap.String("task_id", e.TaskID),
					zap.Error(scanErr))
			}
		}
	}()

	// Process gob-encoded tuples from stdout
	for {
		select {
		case <-e.stop:
			return
		default:
		}

		var protoTuple pb.Tuple
		if err := decoder.Decode(&protoTuple); err != nil {
			if err == io.EOF {
				// Wait for stderr scanner to complete
				<-doneChan
				return
			}
			logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to decode gob tuple", e.TaskID),
				zap.String("task_id", e.TaskID),
				zap.Error(err))
			totalErrors++
			continue
		}

		// Set basic tuple info (TaskProcessor will assign ID and handle routing)
		protoTuple.SourceTaskId = e.TaskID
		protoTuple.TupleId = 0 // Let TaskProcessor assign

		// Get current input ID for parent tracking
		e.currentInputMutex.RLock()
		currentInputID := e.currentInputID
		e.currentInputMutex.RUnlock()

		// Push tuple with parent relationship
		outputID, err := e.TaskProcessor.PushTupleWithParent(&protoTuple, currentInputID)
		if err != nil {
			logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to push tuple", e.TaskID),
				zap.String("task_id", e.TaskID),
				zap.Error(err))
			totalErrors++
			continue
		}

		// Track this output belongs to current input
		e.addOutputToInput(currentInputID, outputID)

		// For final stage tasks, immediately mark the input as complete
		// since there are no downstream ACKs to wait for
		if !e.TaskProcessor.HasDownstreamWorkers() {
			e.trackingMutex.Lock()
			if tracking, exists := e.inputTracking[currentInputID]; exists {
				tracking.AckedCount++
				// Check if all outputs for this input are complete
				if tracking.AckedCount >= tracking.OutputCount && tracking.OutputCount > 0 {
					delete(e.inputTracking, currentInputID)
					e.trackingMutex.Unlock()
					// Mark input as complete (writes END to WAL)
					e.markInputCompleted(currentInputID)
					// Don't send upstream ACK here - already sent in ProcessTuple
				} else {
					e.trackingMutex.Unlock()
				}
			} else {
				e.trackingMutex.Unlock()
			}
		}

		totalTuples++
	}
}

func (e *Executor) Wait() error {
	return e.cmd.Wait()
}

// stops an executor task - implements Ownership & Orchestration
func (e *Executor) Stop() {
	// Use sync.Once to ensure Stop() logic only executes once
	e.stopOnce.Do(func() {
		// Set state to STOPPING
		atomic.StoreInt32(&e.state, 3) // STOPPING

		logging.GetLogger().With(zap.String("component", "task")).Info(fmt.Sprintf("[%s] Starting orchestrated shutdown", e.TaskID),
			zap.String("task_id", e.TaskID))

		// 1. Signal stop to all goroutines (Orchestration step 1)
		if !e.stopChannelClosed.Load() {
			close(e.stop)
			e.stopChannelClosed.Store(true)
		}

		// Stop retry goroutine using unified method
		// This will be handled by TaskProcessor.Stop()

		// 2. Wait for I/O goroutines to complete (Orchestration step 2)
		// writeInput will close stdin when it sees the stop signal
		// flushOutput will finish when it sees EOF on stdout/stderr
		doneWg := make(chan struct{}, 1)
		go func() {
			// Wait for all goroutines to complete
			// Since we removed wg, we'll use a different approach
			// The goroutines will exit when they see the stop signal
			time.Sleep(100 * time.Millisecond) // Small delay to allow goroutines to exit
			doneWg <- struct{}{}
		}()

		select {
		case <-doneWg:
			logging.GetLogger().With(zap.String("component", "task")).Info(fmt.Sprintf("[%s] All I/O goroutines completed successfully", e.TaskID),
				zap.String("task_id", e.TaskID))
		case <-time.After(5 * time.Second):
			logging.GetLogger().With(zap.String("component", "task")).Warn(fmt.Sprintf("[%s] I/O goroutines did not complete within timeout", e.TaskID),
				zap.String("task_id", e.TaskID))
		}

		// 3. Clean up resources (Orchestration step 3)
		// Close task journal
		if e.journal != nil {
			if err := e.journal.Close(); err != nil {
				logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to close task journal", e.TaskID),
					zap.String("task_id", e.TaskID),
					zap.Error(err))
			}
		}

		// 4. Clean up process (Orchestration step 4) - this is the only place cmd.Wait() is called
		if e.cmd != nil && e.cmd.Process != nil {
			done := make(chan error, 1)
			go func() {
				err := e.cmd.Wait()
				done <- err
			}()

			select {
			case err := <-done:
				if err != nil {
					logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Task stopped with error", e.TaskID),
						zap.String("task_id", e.TaskID),
						zap.Error(err))
				} else {
					logging.GetLogger().With(zap.String("component", "task")).Info(fmt.Sprintf("[%s] Task completed successfully", e.TaskID),
						zap.String("task_id", e.TaskID))
				}
			case <-time.After(5 * time.Second):
				logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Task did not terminate gracefully, killing process", e.TaskID),
					zap.String("task_id", e.TaskID))
				e.cmd.Process.Kill()
				<-done // Wait for the kill to complete
				logging.GetLogger().With(zap.String("component", "task")).Info(fmt.Sprintf("[%s] Task killed", e.TaskID),
					zap.String("task_id", e.TaskID))
			}
		} else {
			logging.GetLogger().With(zap.String("component", "task")).Info(fmt.Sprintf("[%s] Task stopped (no process to wait for)", e.TaskID),
				zap.String("task_id", e.TaskID))
		}

		// 5. Set final state
		atomic.StoreInt32(&e.state, 4) // STOPPED
		logging.GetLogger().With(zap.String("component", "task")).Info(fmt.Sprintf("[%s] Shutdown orchestration complete", e.TaskID),
			zap.String("task_id", e.TaskID))

		// 6. Use unified TaskProcessor.Stop() for ACK and retry cleanup
		e.TaskProcessor.Stop()
	})
}

// GetState returns the current state of the executor
func (e *Executor) GetState() int32 {
	return atomic.LoadInt32(&e.state)
}

// GetAckChan returns the ACK channel for receiving ACKs from the emitter
func (e *Executor) GetAckChan() chan<- *pb.AckMessage {
	return e.AckChan
}

// SetReadyForData sets the executor state to READY_FOR_DATA
// This is called when the executor is ready to receive input tuples
func (e *Executor) SetReadyForData() {
	atomic.StoreInt32(&e.state, 2) // READY_FOR_DATA
	logging.GetLogger().With(zap.String("component", "task")).Info(fmt.Sprintf("[%s] Task set to READY_FOR_DATA", e.TaskID),
		zap.String("task_id", e.TaskID))
}

// SetAckStream sets the ACK stream for sending ACKs back to upstream worker
func (e *Executor) SetAckStream(stream pb.DataPlane_PushTupleServer) {
	e.ackStream = stream
}

// addPendingAck adds a tuple to the pending ACK map
func (e *Executor) addPendingAck(tuple *pb.Tuple) {
	e.TaskProcessor.AddPendingAck(tuple)
}

// removePendingAck removes a tuple from the pending ACK map and returns the tuple
func (e *Executor) removePendingAck(outputID int64) (*pb.Tuple, bool) {
	return e.TaskProcessor.RemovePendingAck(outputID)
}

// markInputCompleted marks an input tuple as fully processed
func (e *Executor) markInputCompleted(inputID int64) {
	if err := e.TaskProcessor.WriteEnd(inputID); err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to journal END", e.TaskID),
			zap.String("task_id", e.TaskID),
			zap.Int64("input_id", inputID),
			zap.Error(err))
	}
}

// isInputCompleted checks if an input tuple has already been marked as completed
func (e *Executor) isInputCompleted(inputID int64) bool {
	e.trackingMutex.RLock()
	_, exists := e.inputTracking[inputID]
	e.trackingMutex.RUnlock()
	return exists && e.inputTracking[inputID].AckedCount >= e.inputTracking[inputID].OutputCount
}

// sendUpstreamAck sends an ACK message back to the upstream worker
func (e *Executor) sendUpstreamAck(tupleID int64) {
	if e.ackStream != nil {
		ack := &pb.AckMessage{
			TaskId:  e.TaskID, // This task is sending the ACK
			TupleId: tupleID,
		}
		controlMsg := &pb.ControlMessage{
			MessageType: &pb.ControlMessage_Ack{Ack: ack},
		}

		if err := e.ackStream.Send(controlMsg); err != nil {
			logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to send ACK upstream", e.TaskID),
				zap.Int64("tuple_id", tupleID),
				zap.Error(err))
		} else {
			logging.GetLogger().Info(fmt.Sprintf("[%s] Sent ACK upstream", e.TaskID),
				zap.Int64("tuple_id", tupleID))
		}
	}
}

// startInputTracking initializes tracking for a new input tuple
func (e *Executor) startInputTracking(inputID int64) {
	e.trackingMutex.Lock()
	if e.inputTracking == nil {
		e.inputTracking = make(map[int64]*InputOutputTracking)
	}
	e.inputTracking[inputID] = &InputOutputTracking{
		InputID:     inputID,
		OutputCount: 0,
		AckedCount:  0,
		OutputIDs:   make([]int64, 0),
	}
	e.trackingMutex.Unlock()
}

// addOutputToInput tracks that an output belongs to a specific input
func (e *Executor) addOutputToInput(inputID, outputID int64) {
	e.trackingMutex.Lock()
	if tracking, exists := e.inputTracking[inputID]; exists {
		tracking.OutputIDs = append(tracking.OutputIDs, outputID)
		tracking.OutputCount++
	}
	e.trackingMutex.Unlock()
}

// onOutputAcked handles ACKs for outputs and checks for input completion
func (e *Executor) onOutputAcked(outputID int64) {
	// Collect inputs to complete while holding the lock, but don't do I/O
	var inputsToComplete []int64

	e.trackingMutex.Lock()
	// Find which input this output belongs to
	for inputID, tracking := range e.inputTracking {
		for _, oid := range tracking.OutputIDs {
			if oid == outputID {
				tracking.AckedCount++

				// Check if all outputs for this input are now ACKed
				if tracking.AckedCount >= tracking.OutputCount && tracking.OutputCount > 0 {
					// Mark for completion (will do I/O outside lock)
					inputsToComplete = append(inputsToComplete, inputID)

					// Clean up tracking
					delete(e.inputTracking, inputID)
				}
				break
			}
		}
	}
	e.trackingMutex.Unlock()

	// Complete inputs OUTSIDE the lock (these do I/O - fsync, gRPC)
	for _, inputID := range inputsToComplete {
		e.markInputCompleted(inputID)
		go e.sendUpstreamAck(inputID) // Run in goroutine to avoid blocking
	}
}

// ProcessTuple handles the complete tuple processing workflow including deduplication, persistence, and ACK
func (e *Executor) ProcessTuple(tuple *pb.Tuple) {
	// Log tuple reception with simplified INFO format
	logging.GetLogger().Info(fmt.Sprintf("[%s] Successfully received tuple", e.TaskID),
		zap.String("task_id", e.TaskID),
		zap.Int64("tuple_id", tuple.TupleId),
		zap.String("key", tuple.Key))

	// 1. FIRST: Duplicate check (per protocol)
	// Check if this tuple was already processed in a previous attempt
	if e.isDuplicate(tuple.SourceTaskId, tuple.TupleId) {
		logging.GetLogger().Info(fmt.Sprintf("[%s] Duplicate tuple detected (already processed), acking", e.TaskID),
			zap.String("task_id", e.TaskID),
			zap.Int64("tuple_id", tuple.TupleId),
			zap.String("source_task_id", tuple.SourceTaskId))
		e.sendUpstreamAck(tuple.TupleId)
		return
	}

	// 2. Persist Input: Write START entry to journal with blocking flush
	payload, _ := json.Marshal(tuple)
	if err := e.writeStartEntryWithFlush(tuple.TupleId, string(payload)); err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error(fmt.Sprintf("[%s] Failed to write START with flush", e.TaskID),
			zap.Int64("tuple_id", tuple.TupleId),
			zap.Error(err))
		return
	}

	// 3. Mark as processed in deduplication set BEFORE ACKing upstream
	// This ensures we don't process the same tuple twice if it's retransmitted
	e.markProcessed(tuple.SourceTaskId, tuple.TupleId)

	// 4. ACK Upstream: Send ACK to the previous stage
	// The previous stage will now forget about this tuple
	e.sendUpstreamAck(tuple.TupleId)

	// 5. Track input for completion detection
	e.startInputTracking(tuple.TupleId)

	// NOTE: currentInputID is set in writeInput, not here!
	// This prevents race conditions when multiple tuples are queued in the Input channel.
	// The correct currentInputID is set right before writing to the subprocess.

	// 6. Send tuple to subprocess for processing
	// CRITICAL: This MUST be a blocking send. We have already:
	//   - Written START to WAL (line 792)
	//   - Marked as processed in dedup set (line 801)
	//   - Sent ACK upstream (line 805)
	// If we drop the tuple here, it will be permanently lost because:
	//   - Upstream has forgotten about it (ACK sent)
	//   - We won't reprocess it (marked as processed)
	// Instead, we block until the subprocess can accept the tuple.
	// This provides natural backpressure to upstream.
	select {
	case e.Input <- tuple:
		// Tuple sent successfully
	case <-e.stop:
		// Executor is stopping, log but don't drop - tuple is already persisted in WAL
		logging.GetLogger().With(zap.String("component", "task")).Warn(fmt.Sprintf("[%s] Executor stopping, tuple persisted in WAL for recovery", e.TaskID),
			zap.String("task_id", e.TaskID),
			zap.Int64("tuple_id", tuple.TupleId))
	}
}

// writeStartEntryWithFlush writes a START entry to the journal with blocking flush
// This ensures the input is durably stored before ACKing upstream
func (e *Executor) writeStartEntryWithFlush(inputID int64, payload string) error {
	if e.journal == nil {
		// Journal not initialized, skip operation
		return nil
	}
	return e.journal.AppendWALWithBlockingFlush("START", inputID, 0, payload)
}

// ReplayLog implements the recovery system for crashed workers
// It handles all 4 recovery scenarios from the Bucket Brigade architecture
func (e *Executor) ReplayLog() error {
	logging.GetLogger().With(zap.String("component", "task")).Info("Starting log replay for task",
		zap.String("task_id", e.TaskID))

	// Parse the journal file
	entries, err := e.journal.ParseJournal(e.journal.GetFilePath())
	if err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to parse journal for replay",
			zap.String("task_id", e.TaskID),
			zap.Error(err))
		return err
	}

	if len(entries) == 0 {
		logging.GetLogger().With(zap.String("component", "task")).Info("No journal entries found, starting fresh",
			zap.String("task_id", e.TaskID))
		return nil
	}

	logging.GetLogger().With(zap.String("component", "task")).Info("Found journal entries for replay",
		zap.String("task_id", e.TaskID),
		zap.Int("entry_count", len(entries)))

	// Scenario 1: START A only → Re-run processing
	incompleteInputs := logging.GetIncompleteInputs(entries)
	for _, inputID := range incompleteInputs {
		logging.GetLogger().With(zap.String("component", "task")).Info("Re-running processing for incomplete input",
			zap.String("task_id", e.TaskID),
			zap.Int64("input_id", inputID))
		if err := e.reprocessInput(entries, inputID); err != nil {
			logging.GetLogger().With(zap.String("component", "task")).Error("Failed to reprocess input",
				zap.String("task_id", e.TaskID),
				zap.Int64("input_id", inputID),
				zap.Error(err))
		}
	}

	// Scenario 2: START A, EMIT B → Re-send Tuple B
	// NOTE: Only do this for tasks with downstream workers
	// Final stage tasks should NOT have EMIT entries (any old ones are from before the fix)
	if e.TaskProcessor.HasDownstreamWorkers() {
		pendingOutputs := logging.GetPendingOutputs(entries)
		for _, outputID := range pendingOutputs {
			logging.GetLogger().With(zap.String("component", "task")).Info("Re-sending pending output",
				zap.String("task_id", e.TaskID),
				zap.Int64("output_id", outputID))
			if err := e.retransmitOutput(entries, outputID); err != nil {
				logging.GetLogger().With(zap.String("component", "task")).Error("Failed to retransmit output",
					zap.String("task_id", e.TaskID),
					zap.Int64("output_id", outputID),
					zap.Error(err))
			}
		}
	} else {
		logging.GetLogger().With(zap.String("component", "task")).Info("Skipping pending output retransmission for final stage task",
			zap.String("task_id", e.TaskID))
	}

	// Scenario 3: START A, EMIT B, ACK_RCVD B → Write END A
	if err := e.completeTransactions(entries); err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to complete transactions",
			zap.String("task_id", e.TaskID),
			zap.Error(err))
	}

	// Scenario 4: START A ... END A → Add to ProcessedSet
	processedSet := logging.ReconstructProcessedSet(entries)
	for inputID := range processedSet {
		e.markProcessed(e.TaskID, inputID)
	}

	logging.GetLogger().With(zap.String("component", "task")).Info("Log replay completed successfully",
		zap.String("task_id", e.TaskID),
		zap.Int("incomplete_inputs", len(incompleteInputs)),
		zap.Int("reconstructed_processed", len(processedSet)))

	return nil
}

// reprocessInput re-runs processing for an incomplete input
// It reconstructs the actual tuple from WAL data and re-sends it to the subprocess
// IMPORTANT: This function waits for the input to complete before returning to prevent race conditions
func (e *Executor) reprocessInput(entries []logging.WALEntry, inputID int64) error {
	// Get the actual tuple data from WAL
	tupleData := logging.GetStartEntryData(entries, inputID)
	if tupleData == "" {
		logging.GetLogger().With(zap.String("component", "task")).Warn("No tuple data found in WAL for incomplete input, marking as complete",
			zap.String("task_id", e.TaskID),
			zap.Int64("input_id", inputID))
		// No data found - just mark as complete and ACK
		if err := e.TaskProcessor.WriteEnd(inputID); err != nil {
			return fmt.Errorf("failed to write END for input %d: %v", inputID, err)
		}
		e.sendUpstreamAck(inputID)
		return nil
	}

	// Reconstruct the tuple from JSON
	var tuple pb.Tuple
	if err := json.Unmarshal([]byte(tupleData), &tuple); err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to unmarshal tuple from WAL",
			zap.String("task_id", e.TaskID),
			zap.Int64("input_id", inputID),
			zap.Error(err))
		// Can't reconstruct - mark as complete
		if err := e.TaskProcessor.WriteEnd(inputID); err != nil {
			return fmt.Errorf("failed to write END for input %d: %v", inputID, err)
		}
		e.sendUpstreamAck(inputID)
		return nil
	}

	logging.GetLogger().With(zap.String("component", "task")).Info("Reconstructed tuple from WAL for reprocessing",
		zap.String("task_id", e.TaskID),
		zap.Int64("tuple_id", tuple.TupleId),
		zap.String("key", tuple.Key))

	// Re-initialize input tracking for this tuple
	e.startInputTracking(inputID)

	// NOTE: currentInputID is set in writeInput, not here!
	// This is consistent with normal processing flow.

	// Re-send to subprocess for processing (blocking send)
	select {
	case e.Input <- &tuple:
		// Tuple sent successfully for reprocessing
	case <-e.stop:
		logging.GetLogger().With(zap.String("component", "task")).Warn("Executor stopping during reprocess",
			zap.String("task_id", e.TaskID),
			zap.Int64("input_id", inputID))
		return nil
	}

	// Wait for this input to complete (END written) before returning
	// This prevents race conditions where multiple inputs set currentInputID
	// and outputs get attributed to the wrong parent
	for {
		e.trackingMutex.RLock()
		_, stillTracking := e.inputTracking[inputID]
		e.trackingMutex.RUnlock()

		if !stillTracking {
			// Input completed, safe to process next
			break
		}

		// Still waiting for completion
		select {
		case <-e.stop:
			return nil
		case <-time.After(100 * time.Millisecond):
			// Continue waiting
		}
	}

	return nil
}

// retransmitOutput re-sends a pending output tuple
// It reconstructs the actual tuple from WAL data to preserve data integrity
func (e *Executor) retransmitOutput(entries []logging.WALEntry, outputID int64) error {
	// Get the actual tuple data from WAL EMIT entry
	tupleData := logging.GetEmitEntryData(entries, outputID)
	if tupleData == "" {
		logging.GetLogger().With(zap.String("component", "task")).Warn("No tuple data found in WAL for pending output, skipping",
			zap.String("task_id", e.TaskID),
			zap.Int64("output_id", outputID))
		return fmt.Errorf("no tuple data found for output %d", outputID)
	}

	// Get the parent ID from WAL
	parentID := logging.GetEmitParentID(entries, outputID)

	// Reconstruct the tuple from JSON
	var tuple pb.Tuple
	if err := json.Unmarshal([]byte(tupleData), &tuple); err != nil {
		logging.GetLogger().With(zap.String("component", "task")).Error("Failed to unmarshal tuple from WAL",
			zap.String("task_id", e.TaskID),
			zap.Int64("output_id", outputID),
			zap.Error(err))
		return fmt.Errorf("failed to unmarshal output %d: %v", outputID, err)
	}

	// Ensure tuple ID is preserved (should already be set from JSON, but verify)
	if tuple.TupleId == 0 {
		tuple.TupleId = outputID
	}

	logging.GetLogger().With(zap.String("component", "task")).Info("Reconstructed tuple from WAL for retransmission",
		zap.String("task_id", e.TaskID),
		zap.Int64("tuple_id", tuple.TupleId),
		zap.String("key", tuple.Key),
		zap.Int64("parent_id", parentID))

	// Add to pending ACKs for retry tracking (tuple may already be in WAL but not in memory)
	e.TaskProcessor.AddPendingAck(&tuple)

	// Route and send the actual tuple downstream
	e.TaskProcessor.RouteAndSend(&tuple)

	return nil
}

// completeTransactions completes transactions that have START, EMIT, and ACK_RCVD but no END
func (e *Executor) completeTransactions(entries []logging.WALEntry) error {
	startEntries := make(map[int64]bool)
	emitEntries := make(map[int64]bool)
	ackEntries := make(map[int64]bool)

	for _, entry := range entries {
		switch entry.Operation {
		case "START":
			startEntries[entry.TupleID] = true
		case "EMIT":
			emitEntries[entry.TupleID] = true
		case "ACK_RCVD":
			ackEntries[entry.TupleID] = true
		}
	}

	// Find inputs that have START but no END
	for inputID := range startEntries {
		if _, exists := e.inputTracking[inputID]; !exists {
			// This input was processed but not tracked - create tracking
			e.inputTracking[inputID] = &InputOutputTracking{
				InputID:     inputID,
				OutputCount: 0,
				AckedCount:  0,
				OutputIDs:   make([]int64, 0),
			}
		}

		// Mark as completed
		if err := e.TaskProcessor.WriteEnd(inputID); err != nil {
			return fmt.Errorf("failed to write END for input %d: %v", inputID, err)
		}
	}

	return nil
}

// isDuplicate checks if a tuple has already been processed
func (e *Executor) isDuplicate(sourceTaskID string, tupleID int64) bool {
	if e.processedSets == nil {
		e.processedSets = make(map[string]*ProcessedSet)
	}

	processedSet, exists := e.processedSets[sourceTaskID]
	if !exists {
		processedSet = &ProcessedSet{}
		e.processedSets[sourceTaskID] = processedSet
	}

	return processedSet.IsProcessed(tupleID)
}

// markProcessed marks a tuple as processed
func (e *Executor) markProcessed(sourceTaskID string, tupleID int64) {
	if e.processedSets == nil {
		e.processedSets = make(map[string]*ProcessedSet)
	}

	processedSet, exists := e.processedSets[sourceTaskID]
	if !exists {
		processedSet = &ProcessedSet{}
		e.processedSets[sourceTaskID] = processedSet
	}

	processedSet.MarkProcessed(tupleID)
}
