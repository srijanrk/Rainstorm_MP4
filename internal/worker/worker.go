package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mp4/internal/common/collectors"
	"mp4/internal/common/logging"
	"mp4/internal/common/types"
	"mp4/internal/pb"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"
)

type WorkerNode struct {
	pb.UnimplementedWorkerServiceServer
	pb.UnimplementedDataPlaneServer

	id           string
	address      string
	leaderClient pb.LeaderServiceClient
	Executors    map[string]*Executor
	stop         chan struct{}
	operatorPath string // Path to operator executables directory
	mutex        sync.RWMutex

	// Flow rate tracking
	FlowRateTrackers map[string]*types.TaskFlowRate // task_id -> flow rate tracker
	FlowRateMutex    sync.RWMutex
	FlowRateConfig   types.FlowRateConfig
	WorkerID         string // Unique identifier for this worker

	// ProcessedSet for deduplication
	processedSets map[string]*ProcessedSet // task_id -> deduplication set
}

func NewWorker() *WorkerNode {
	return NewWorkerWithOperatorPath("/opt/rainstorm/operators")
}

// NewWorkerWithOperatorPath creates a WorkerNode with a specific operator path
func NewWorkerWithOperatorPath(operatorPath string) *WorkerNode {
	worker := &WorkerNode{
		Executors:        make(map[string]*Executor),
		operatorPath:     operatorPath,
		FlowRateTrackers: make(map[string]*types.TaskFlowRate),
		FlowRateConfig:   types.DefaultFlowRateConfig(),
	}

	// Start the background flow rate reporter goroutine
	go worker.startBackgroundFlowRateReporter()

	return worker
}

// NewWorkerWithLeader creates a WorkerNode with a specific leader client (for testing)
func NewWorkerWithLeader(leaderClient pb.LeaderServiceClient) *WorkerNode {
	return &WorkerNode{
		Executors:    make(map[string]*Executor),
		leaderClient: leaderClient,
	}
}

func (w *WorkerNode) GetExecutables(ctx context.Context, req *pb.GetExecutablesRequest) (*pb.GetExecutablesResponse, error) {
	// Try to read the operator directory
	files, err := os.ReadDir(w.operatorPath)
	if err != nil {
		// Fall back to some default executables if directory doesn't exist
		defaultExecutables := []string{
			"/bin/cat",
			"/usr/bin/grep",
			"/usr/bin/wc",
			"/bin/echo",
		}
		return &pb.GetExecutablesResponse{
			ExePaths: defaultExecutables,
		}, nil
	}

	var exePaths []string

	for _, file := range files {
		if file.IsDir() {
			continue // Skip directories
		}

		filePath := fmt.Sprintf("%s/%s", w.operatorPath, file.Name())

		// Check if the file is executable
		fileInfo, err := os.Stat(filePath)
		if err != nil {
			continue
		}

		// Check if file is executable (simplified check)
		if fileInfo.Mode()&0111 != 0 {
			exePaths = append(exePaths, filePath)
		} else {
		}
	}

	// If no executables found, provide some defaults
	if len(exePaths) == 0 {
		logging.GetLogger().Warn("No executables found, returning defaults")
		defaultExecutables := []string{
			"/bin/cat",
			"/usr/bin/grep",
			"/usr/bin/wc",
			"/bin/echo",
		}
		exePaths = defaultExecutables
	}

	return &pb.GetExecutablesResponse{
		ExePaths: exePaths,
	}, nil
}

// GetTaskLog implements the GetTaskLog RPC method
func (w *WorkerNode) GetTaskLog(ctx context.Context, req *pb.TaskLogRequest) (*pb.TaskLogResponse, error) {
	// Determine the log file path
	logFile := req.LogFile
	if logFile == "" {
		// Default log file path based on task ID
		logFile = fmt.Sprintf("/tmp/rainstorm-logs/%s.log", req.TaskId)
	}

	// Read the log file
	content, err := w.readLogFromFile(logFile, req.Offset, req.Limit)
	if err != nil {
		logging.GetLogger().Error("Error reading log file",
			zap.String("task_id", req.TaskId),
			zap.String("log_file", logFile),
			zap.Error(err))
		return &pb.TaskLogResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Failed to read log file: %v", err),
		}, nil
	}

	fileInfo, err := os.Stat(logFile)
	var totalSize int64
	if err == nil {
		totalSize = fileInfo.Size()
	}

	return &pb.TaskLogResponse{
		TaskId:     req.TaskId,
		LogContent: content,
		TotalSize:  totalSize,
		Success:    true,
		Message:    "Log retrieved successfully",
	}, nil
}

// StreamTaskLog implements the StreamTaskLog RPC method for real-time log streaming
func (w *WorkerNode) StreamTaskLog(req *pb.TaskLogRequest, stream pb.WorkerService_StreamTaskLogServer) error {
	// Determine the log file path
	logFile := req.LogFile
	if logFile == "" {
		logFile = fmt.Sprintf("/tmp/rainstorm-logs/%s.log", req.TaskId)
	}

	// Check if we should follow the file for real-time updates
	if req.Follow {
		return w.followLogFile(req.TaskId, logFile, stream)
	}

	// For non-follow mode, read the file in chunks
	return w.streamLogFile(req.TaskId, logFile, req.Offset, req.Limit, stream)
}

// GetTaskLogTail implements the GetTaskLogTail RPC method
func (w *WorkerNode) GetTaskLogTail(ctx context.Context, req *pb.TaskLogTailRequest) (*pb.TaskLogTailResponse, error) {
	// For now, we'll use a default log file path
	logFile := fmt.Sprintf("/tmp/rainstorm-logs/%s.log", req.TaskId)

	// Read the last N lines from the log file
	lines, err := w.tailLogFile(logFile, int(req.Lines))
	if err != nil {
		logging.GetLogger().Error("Error tailing log file",
			zap.String("task_id", req.TaskId),
			zap.String("log_file", logFile),
			zap.Error(err))
		return &pb.TaskLogTailResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Failed to tail log file: %v", err),
		}, nil
	}

	return &pb.TaskLogTailResponse{
		TaskId:   req.TaskId,
		LogLines: lines,
		Success:  true,
		Message:  "Log tail retrieved successfully",
	}, nil
}

// ListTasks returns information about all running tasks on this worker
func (w *WorkerNode) ListTasks(ctx context.Context, req *pb.ListTasksRequest) (*pb.ListTasksResponse, error) {
	w.mutex.RLock()
	defer w.mutex.RUnlock()

	var tasks []*pb.TaskInfo

	for taskID, executor := range w.Executors {
		// Convert executor state to TaskStatus
		state := executor.GetState()
		var status pb.TaskStatus
		switch state {
		case 0: // STARTING
			status = pb.TaskStatus_STARTING
		case 1: // STREAMING
			status = pb.TaskStatus_STARTING // Still initializing
		case 2: // READY_FOR_DATA
			status = pb.TaskStatus_RUNNING // Now ready for data
		case 3: // STOPPING
			status = pb.TaskStatus_FAILED
		case 4: // STOPPED
			status = pb.TaskStatus_COMPLETED
		default:
			status = pb.TaskStatus_UNKNOWN
		}

		taskInfo := &pb.TaskInfo{
			TaskId:   taskID,
			WorkerId: "",                  // Will be filled by leader
			Pid:      int32(executor.PID), // Use actual PID from executor
			OpExe:    "unknown",           // We don't track the executable path in executor
			LogFile:  fmt.Sprintf("/tmp/rainstorm-logs/%s.log", taskID),
			Status:   status,
		}

		tasks = append(tasks, taskInfo)
	}

	return &pb.ListTasksResponse{Tasks: tasks}, nil
}

// KillTask kills a task process by PID
func (w *WorkerNode) KillTask(ctx context.Context, req *pb.KillTaskRequest) (*pb.KillTaskResponse, error) {
	logging.GetLogger().With(zap.String("component", "worker")).Info("Received kill task request",
		zap.Int32("pid", req.Pid))

	// Use syscall.Kill to send SIGKILL directly to the process
	err := syscall.Kill(int(req.Pid), syscall.SIGKILL)
	if err != nil {
		logging.GetLogger().With(zap.String("component", "worker")).Error("Failed to kill process",
			zap.Int32("pid", req.Pid),
			zap.Error(err))
		return &pb.KillTaskResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to kill process %d: %v", req.Pid, err),
		}, nil
	}

	logging.GetLogger().With(zap.String("component", "worker")).Info("Successfully killed process",
		zap.Int32("pid", req.Pid))

	return &pb.KillTaskResponse{
		Success: true,
		Message: fmt.Sprintf("Successfully killed process %d", req.Pid),
	}, nil
}

// GetTaskStatus returns detailed information about a specific task
func (w *WorkerNode) GetTaskStatus(ctx context.Context, req *pb.WorkerGetTaskStatusRequest) (*pb.WorkerGetTaskStatusResponse, error) {
	w.mutex.RLock()
	executor, exists := w.Executors[req.TaskId]
	w.mutex.RUnlock()

	if !exists {
		return &pb.WorkerGetTaskStatusResponse{
			Task: &pb.TaskInfo{
				TaskId:   req.TaskId,
				WorkerId: "",
				Pid:      0,
				OpExe:    "",
				LogFile:  "",
				Status:   pb.TaskStatus_UNKNOWN,
			},
		}, nil
	}

	// Convert executor state to TaskStatus
	state := executor.GetState()
	var status pb.TaskStatus
	switch state {
	case 0: // STARTING
		status = pb.TaskStatus_STARTING
	case 1: // STREAMING
		status = pb.TaskStatus_STARTING // Still initializing
	case 2: // READY_FOR_DATA
		status = pb.TaskStatus_RUNNING // Now ready for data
	case 3: // STOPPING
		status = pb.TaskStatus_FAILED
	case 4: // STOPPED
		status = pb.TaskStatus_COMPLETED
	default:
		status = pb.TaskStatus_UNKNOWN
	}

	taskInfo := &pb.TaskInfo{
		TaskId:   req.TaskId,
		WorkerId: "",                  // Will be filled by leader
		Pid:      int32(executor.PID), // Use actual PID from executor
		OpExe:    "unknown",           // We don't track the executable path in executor
		LogFile:  fmt.Sprintf("/tmp/rainstorm-logs/%s.log", req.TaskId),
		Status:   status,
	}

	return &pb.WorkerGetTaskStatusResponse{Task: taskInfo}, nil
}

// readLogFromFile reads a log file with optional offset and limit
func (w *WorkerNode) readLogFromFile(logFile string, offset int64, limit int32) (string, error) {
	file, err := os.Open(logFile)
	if err != nil {
		return "", err
	}
	defer file.Close()

	// Seek to the specified offset if provided
	if offset > 0 {
		_, err = file.Seek(offset, 0)
		if err != nil {
			return "", err
		}
	}

	// Read the file content
	var reader io.Reader = file
	if limit > 0 {
		reader = io.LimitReader(file, int64(limit))
	}

	content, err := io.ReadAll(reader)
	if err != nil {
		return "", err
	}

	return string(content), nil
}

// streamLogFile streams log file content in chunks
func (w *WorkerNode) streamLogFile(taskID, logFile string, offset int64, limit int32, stream pb.WorkerService_StreamTaskLogServer) error {
	file, err := os.Open(logFile)
	if err != nil {
		return err
	}
	defer file.Close()

	// Seek to offset if provided
	if offset > 0 {
		_, err = file.Seek(offset, 0)
		if err != nil {
			return err
		}
	}

	// Stream the file in chunks
	const chunkSize = 4096
	buffer := make([]byte, chunkSize)
	offsetCursor := offset

	for {
		n, err := file.Read(buffer)
		if n > 0 {
			chunk := &pb.TaskLogChunk{
				TaskId:      taskID,
				ChunkData:   buffer[:n],
				ChunkOffset: offsetCursor,
				IsComplete:  false,
			}

			if err := stream.Send(chunk); err != nil {
				return err
			}

			offsetCursor += int64(n)

			// Apply limit if specified
			if limit > 0 && offsetCursor >= offset+int64(limit) {
				break
			}
		}

		if err == io.EOF {
			// Send final chunk to indicate completion
			finalChunk := &pb.TaskLogChunk{
				TaskId:      taskID,
				ChunkData:   []byte{},
				ChunkOffset: offsetCursor,
				IsComplete:  true,
			}
			return stream.Send(finalChunk)
		}

		if err != nil {
			return err
		}
	}

	return nil
}

// followLogFile follows a log file for real-time updates (simplified implementation)
func (w *WorkerNode) followLogFile(taskID, logFile string, stream pb.WorkerService_StreamTaskLogServer) error {
	// This is a simplified implementation
	// In a real system, you might use inotify or similar mechanisms
	file, err := os.Open(logFile)
	if err != nil {
		return err
	}
	defer file.Close()

	// Seek to end of file
	_, err = file.Seek(0, 2) // Seek to end
	if err != nil {
		return err
	}

	// Monitor file for new content
	// This is a basic polling implementation
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	var offset int64
	for {
		select {
		case <-ticker.C:
			// Check for new content
			chunks, newOffset, hasNewContent, err := w.readNewContent(file, offset)
			if err != nil {
				return err
			}
			offset = newOffset

			for _, chunk := range chunks {
				chunk.TaskId = taskID
				if err := stream.Send(chunk); err != nil {
					return err
				}
			}

			if !hasNewContent {
				continue
			}

		case <-stream.Context().Done():
			return nil
		}
	}
}

// readNewContent reads new content from a file since the last offset
func (w *WorkerNode) readNewContent(file *os.File, offset int64) ([]*pb.TaskLogChunk, int64, bool, error) {
	currentOffset, err := file.Seek(0, 1) // Get current position
	if err != nil {
		return nil, offset, false, err
	}

	if currentOffset <= offset {
		return nil, offset, false, nil
	}

	// Read new content
	buffer := make([]byte, 4096)
	var chunks []*pb.TaskLogChunk
	newOffset := offset

	for {
		n, err := file.Read(buffer)
		if n > 0 {
			chunks = append(chunks, &pb.TaskLogChunk{
				ChunkData:   buffer[:n],
				ChunkOffset: newOffset,
				IsComplete:  false,
			})
			newOffset += int64(n)
		}

		if err == io.EOF {
			break
		}

		if err != nil {
			return chunks, newOffset, true, err
		}
	}

	return chunks, newOffset, len(chunks) > 0, nil
}

// tailLogFile reads the last N lines from a file
func (w *WorkerNode) tailLogFile(logFile string, lines int) ([]string, error) {
	file, err := os.Open(logFile)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	// Read the entire file
	content, err := io.ReadAll(file)
	if err != nil {
		return nil, err
	}

	// Split into lines
	allLines := strings.Split(string(content), "\n")

	// Remove empty lines at the end
	for len(allLines) > 0 && allLines[len(allLines)-1] == "" {
		allLines = allLines[:len(allLines)-1]
	}

	// Get the last N lines
	if len(allLines) <= lines {
		return allLines, nil
	}

	startIndex := len(allLines) - lines
	return allLines[startIndex:], nil
}

// StartTask starts a task on this worker
func (w *WorkerNode) StartTask(ctx context.Context, config *pb.TaskConfig) (*pb.StartTaskResponse, error) {
	// Build output destinations string for logging
	var outputDestinations []string
	for _, output := range config.Outputs {
		outputDestinations = append(outputDestinations, fmt.Sprintf("%s->%s", output.StreamId, output.Address))
	}

	logging.GetLogger().With(zap.String("component", "worker")).Info("StartTask called",
		zap.String("task_id", config.TaskId),
		zap.String("exe_path", config.ExePath),
		zap.Strings("exe_args", config.ExeArgs),
		zap.Int("output_count", len(config.Outputs)),
		zap.Strings("output_destinations", outputDestinations))

	w.mutex.Lock()
	defer w.mutex.Unlock()

	// Create an executor with the operator path (ACK stream will be set later in PushTuple)
	logging.GetLogger().With(zap.String("component", "worker")).Debug("Creating executor",
		zap.String("task_id", config.TaskId),
		zap.String("operator_path", w.operatorPath))

	// Create executor with replayFromJournal flag
	executor, err := NewExecutorWithAckStreamAndOperatorPath(
		config.TaskId,
		config.ExePath,
		config.ExeArgs,
		nil, // ACK stream will be set later
		w.operatorPath,
		config.AutoscaleEnabled,
		config.ExactlyOnce,
		config.ReplayFromJournal,
	)
	if err != nil {
		logging.GetLogger().With(zap.String("component", "worker")).Error("Failed to create executor",
			zap.String("task_id", config.TaskId),
			zap.Error(err))
		return &pb.StartTaskResponse{
			Success: false,
			TaskId:  config.TaskId,
			Error:   err.Error(),
		}, nil
	}

	// Update executor with job-level configuration flags
	executor.AutoscaleEnabled = config.AutoscaleEnabled
	executor.ExactlyOnce = config.ExactlyOnce

	// Set routes from config outputs (logical task IDs only)
	if len(config.Outputs) > 0 {
		routes := make([]collectors.Route, len(config.Outputs))
		for i, output := range config.Outputs {
			routes[i] = collectors.Route{
				TaskID:  output.StreamId,
				Address: output.Address, // Use the address from TaskEndpoint
			}
		}
		executor.SetRoutes(routes)
	}

	// Check for replay from journal flag
	if config.ReplayFromJournal {
		logging.GetLogger().With(zap.String("component", "worker")).Info(fmt.Sprintf("Replaying %s.journal", config.TaskId),
			zap.String("task_id", config.TaskId))
	}

	if err := executor.Start(); err != nil {
		return &pb.StartTaskResponse{
			Success: false,
			TaskId:  config.TaskId,
			Error:   err.Error(),
		}, nil
	}

	// Set worker reference for failure detection
	executor.SetWorker(w)

	// Start local failure detection routine for event-driven failure detection
	go w.startLocalFailureDetectionRoutine()

	// Log crucial task startup information
	logging.GetLogger().With(zap.String("component", "task")).Info("Task started",
		zap.String("task_id", config.TaskId),
		zap.String("exe_name", config.ExePath),
		zap.Int("output_count", len(config.Outputs)),
		zap.String("output_file", config.OutputFile))

	w.Executors[config.TaskId] = executor

	// NEW: Open output file if specified
	if config.OutputFile != "" {
		if err := executor.SetOutputFile(config.OutputFile); err != nil {
			logging.GetLogger().With(zap.String("component", "worker")).Error("Failed to open output file",
				zap.String("task_id", config.TaskId),
				zap.String("output_file", config.OutputFile),
				zap.Error(err))
			// Continue execution even if output file fails - task might still work
		}
	}

	// NEW: Wait for executor to reach READY_FOR_DATA state before returning
	// This makes StartTask() synchronous - it won't return until task is ready for data
	logging.GetLogger().With(zap.String("component", "worker")).Info("Waiting for executor to be ready for data",
		zap.String("task_id", config.TaskId))

	timeout := time.After(10 * time.Second)
	startTime := time.Now()

	for {
		select {
		case <-timeout:
			// Timeout waiting for task to be ready
			elapsed := time.Since(startTime)
			logging.GetLogger().With(zap.String("component", "worker")).Error("Timeout waiting for task to be ready",
				zap.String("task_id", config.TaskId),
				zap.Duration("elapsed", elapsed),
				zap.Int("final_state", int(executor.GetState())))
			return &pb.StartTaskResponse{
				Success: false,
				TaskId:  config.TaskId,
				Error:   "timeout waiting for task to be ready",
			}, nil

		case <-ctx.Done():
			// Request was cancelled or timed out
			logging.GetLogger().With(zap.String("component", "worker")).Warn("StartTask context cancelled",
				zap.String("task_id", config.TaskId),
				zap.Error(ctx.Err()))
			return &pb.StartTaskResponse{
				Success: false,
				TaskId:  config.TaskId,
				Error:   ctx.Err().Error(),
			}, nil

		default:
		}

		// Check if executor is ready for data
		currentState := executor.GetState()
		if currentState == 2 { // READY_FOR_DATA
			elapsed := time.Since(startTime)
			logging.GetLogger().With(zap.String("component", "worker")).Info("Task is now ready for data",
				zap.String("task_id", config.TaskId),
				zap.Duration("elapsed", elapsed),
				zap.Int("pid", executor.PID))

			return &pb.StartTaskResponse{
				Success:     true,
				TaskId:      config.TaskId,
				Pid:         int32(executor.PID),
				LogFile:     fmt.Sprintf("/tmp/rainstorm-logs/%s.log", config.TaskId), // Return log file path for leader
				JournalFile: executor.journal.GetFilePath(),                           // Return journal file path for leader
			}, nil
		}

		// Check if task failed to start
		if currentState == 3 || currentState == 4 { // STOPPING or STOPPED
			logging.GetLogger().With(zap.String("component", "worker")).Error("Task failed to start",
				zap.String("task_id", config.TaskId),
				zap.Int("final_state", int(currentState)))
			return &pb.StartTaskResponse{
				Success: false,
				TaskId:  config.TaskId,
				Error:   "task failed to start",
			}, nil
		}

		// Log state every second for debugging
		if int(time.Since(startTime).Seconds())%1 == 0 && time.Since(startTime) > time.Second {
			logging.GetLogger().With(zap.String("component", "worker")).Debug("Still waiting for task to be ready",
				zap.String("task_id", config.TaskId),
				zap.Int("current_state", int(currentState)),
				zap.Duration("elapsed", time.Since(startTime)))
		}

		// Wait a bit before checking again
		time.Sleep(100 * time.Millisecond)
	}
}

func (w *WorkerNode) StopTask(ctx context.Context, req *pb.StopTaskRequest) (*pb.StopTaskResponse, error) {
	w.mutex.Lock()

	executor, exists := w.Executors[req.TaskId]
	if exists {
		delete(w.Executors, req.TaskId)
	}
	w.mutex.Unlock()

	if !exists {
		return &pb.StopTaskResponse{}, nil
	}

	// Stop the executor
	executor.Stop()

	// Wait for the executor to actually terminate
	// This makes StopTask() synchronous - it won't return until task is fully stopped
	timeout := time.After(10 * time.Second)

	for {
		select {
		case <-timeout:
			// Timeout waiting for task to stop
			return &pb.StopTaskResponse{}, nil

		case <-ctx.Done():
			// Request was cancelled or timed out
			return &pb.StopTaskResponse{}, nil

		default:
		}

		// Check if executor has stopped
		state := executor.GetState()
		if state == 4 { // STOPPED
			return &pb.StopTaskResponse{}, nil
		}

		// Wait a bit before checking again
		time.Sleep(100 * time.Millisecond)
	}
}

func (w *WorkerNode) monitorTask(taskID string, executor *Executor) {
	executor.Wait()

	w.mutex.Lock()
	// if the task exists in the map, we need to remove it
	// (either crashed or completed)
	_, exists := w.Executors[taskID]
	if exists {
		delete(w.Executors, taskID)
	}
	w.mutex.Unlock()

	// Send final cumulative throughput report for this task
	w.FlowRateMutex.RLock()
	tracker, exists := w.FlowRateTrackers[taskID]
	if exists && tracker.StartTime.After(time.Time{}) && tracker.TupleCount > 0 {
		endTime := time.Now()
		duration := endTime.Sub(tracker.StartTime).Seconds()
		var finalRate float64
		if duration > 0 {
			finalRate = float64(tracker.TupleCount) / duration
		} else {
			finalRate = 0.0
		}

		finalRates := map[string]float64{taskID: finalRate}
		w.sendAggregatedFlowRateReport(finalRates)
	}
	w.FlowRateMutex.RUnlock()
}

// DataPlane server implementation - handles incoming data from other workers or leader
func (w *WorkerNode) PushTuple(stream pb.DataPlane_PushTupleServer) error {
	logging.GetLogger().Info("WORKER: Starting tuple stream processing",
		zap.String("worker_id", w.WorkerID))

	tupleCount := 0
	for {
		tupleCount++

		// Receive a tuple from the stream
		tuple, err := stream.Recv()
		if err != nil {
			logging.GetLogger().Error("WORKER: Error receiving tuple",
				zap.String("worker_id", w.WorkerID),
				zap.Int("total_tuples_received", tupleCount-1),
				zap.Error(err))
			return err
		}

		// Check if this is a control message (ACK from downstream)
		if tuple == nil {
			// This shouldn't happen with our current protobuf design, but handle it gracefully
			continue
		}

		// This is a regular tuple - process it normally
		// Determine target executor for this tuple
		targetExecutorID := tuple.DestinationTaskId

		// Validate that destination_task_id is set
		if targetExecutorID == "" {
			logging.GetLogger().Error("WORKER: Received tuple without destination_task_id, dropping",
				zap.String("source_task_id", tuple.SourceTaskId),
				zap.Int64("tuple_id", tuple.TupleId),
				zap.String("key", tuple.Key))
			continue
		}

		w.mutex.RLock()
		executor, exists := w.Executors[targetExecutorID]
		w.mutex.RUnlock()

		// If executor doesn't exist or isn't ready, wait for it (with timeout)
		// This handles the case where a task is restarting
		if !exists {
			// Wait up to 10 seconds for executor to appear
			waitStart := time.Now()
			for !exists && time.Since(waitStart) < 10*time.Second {
				time.Sleep(100 * time.Millisecond)
				w.mutex.RLock()
				executor, exists = w.Executors[targetExecutorID]
				w.mutex.RUnlock()
			}

			if !exists {
				logging.GetLogger().Error(fmt.Sprintf("[%s] No executor found for task after waiting, returning error to trigger upstream retry", targetExecutorID),
					zap.String("task_id", targetExecutorID),
					zap.String("destination_task_id", tuple.DestinationTaskId),
					zap.Int("available_executors", len(w.Executors)))
				// Return error to break the stream - upstream will reconnect and retry
				return fmt.Errorf("executor %s not found", targetExecutorID)
			}
		}

		// Check if executor is in a valid state for receiving data
		state := executor.GetState()
		if state != 1 && state != 2 { // Not STREAMING or READY_FOR_DATA
			// Wait for executor to be ready (with timeout)
			waitStart := time.Now()
			for state != 1 && state != 2 && time.Since(waitStart) < 10*time.Second {
				time.Sleep(100 * time.Millisecond)
				state = executor.GetState()
			}

			if state != 1 && state != 2 {
				logging.GetLogger().Error(fmt.Sprintf("[%s] Executor not ready for data after waiting, returning error to trigger upstream retry", targetExecutorID),
					zap.String("executor_id", targetExecutorID),
					zap.Int32("state", state),
					zap.String("key", tuple.Key))
				return fmt.Errorf("executor %s not ready (state=%d)", targetExecutorID, state)
			}
		}

		// **MEASURE INPUT FLOW RATE HERE** - before any processing
		w.trackInputFlowRate(targetExecutorID, tuple)

		// Set the ACK stream on the executor so it can send ACKs back
		executor.SetAckStream(stream)

		// Log tuple reception for debugging
		// logging.GetLogger().Debug("WORKER: Received tuple for processing",
		// 	zap.String("worker_id", w.WorkerID),
		// 	zap.String("target_executor", targetExecutorID),
		// 	zap.String("source_task_id", tuple.SourceTaskId),
		// 	zap.Int64("tuple_id", tuple.TupleId),
		// 	zap.String("key", tuple.Key))

		// Delegate all duplicate checking, persistence, ACK sending, and processing to the executor
		executor.ProcessTuple(tuple)
	}
}

// determineTargetExecutor determines which executor should handle a tuple based on its key
// This implements a simple hash-based partitioning scheme
func (w *WorkerNode) determineTargetExecutor(key string) string {
	// Get all executor IDs
	w.mutex.RLock()
	executorIDs := make([]string, 0, len(w.Executors))
	for id := range w.Executors {
		executorIDs = append(executorIDs, id)
	}
	w.mutex.RUnlock()

	if len(executorIDs) == 0 {
		return ""
	}

	// Simple hash function: sum of ASCII values
	hash := 0
	for _, char := range key {
		hash += int(char)
	}

	// Modulo to select executor
	index := hash % len(executorIDs)
	targetExecutor := executorIDs[index]

	return targetExecutor
}

// trackInputFlowRate tracks the input flow rate for a specific task
func (w *WorkerNode) trackInputFlowRate(taskID string, tuple *pb.Tuple) {
	if taskID == "" {
		return // Skip if no specific task ID
	}

	w.FlowRateMutex.Lock()
	defer w.FlowRateMutex.Unlock()

	tracker, exists := w.FlowRateTrackers[taskID]
	if !exists {
		now := time.Now()
		tracker = &types.TaskFlowRate{
			TaskID:         taskID,
			WindowStart:    now,
			StartTime:      now, // Set start time on first tuple
			LastReportTime: now,
		}
		w.FlowRateTrackers[taskID] = tracker
	}

	// Set StartTime if this is the first tuple (redundancy check)
	if tracker.TupleCount == 0 {
		oldStartTime := tracker.StartTime
		tracker.StartTime = time.Now()
		if oldStartTime != tracker.StartTime {
		}
	}

	// Increment tuple count - **THIS IS INPUT COUNT**
	tracker.TupleCount++

	// Log every 100 tuples for diagnostics
	if tracker.TupleCount%100 == 0 {
		elapsed := time.Since(tracker.StartTime).Seconds()
		currentRate := 0.0
		if elapsed > 0 {
			currentRate = float64(tracker.TupleCount) / elapsed
			_ = currentRate
		}
	}
}

// SetWorkerID sets the worker ID for this worker node
func (w *WorkerNode) SetWorkerID(workerID string) {
	w.WorkerID = workerID
}

// SetLeaderClient sets the leader client for this worker node
func (w *WorkerNode) SetLeaderClient(client pb.LeaderServiceClient) {
	w.leaderClient = client
}

// startBackgroundFlowRateReporter starts a background goroutine that periodically calculates
// and reports flow rates for all tasks on this worker to the leader
func (w *WorkerNode) startBackgroundFlowRateReporter() {
	// Use a ticker to run calculations every 1 second for better precision
	// Reports will be sent every 3 seconds (every 3rd iteration)
	calculationInterval := 1 * time.Second
	ticker := time.NewTicker(calculationInterval)
	defer ticker.Stop()

	var iterationCount int

	for {
		select {
		case <-ticker.C:
			iterationCount++

			// Always calculate and update rates for precision
			w.calculateAllTaskFlowRates()

			// Report to leader every 3 seconds (every 3rd iteration)
			if iterationCount%3 == 0 {
				w.reportAllTaskFlowRates()
			}
		}
	}
}

// calculateAllTaskFlowRates calculates and updates flow rates for all tasks on this worker
// This runs every 1 second for better precision, but doesn't reset measurement windows
func (w *WorkerNode) calculateAllTaskFlowRates() {
	// Get a snapshot of all tasks and their flow rates
	w.FlowRateMutex.Lock()
	defer w.FlowRateMutex.Unlock()

	// Calculate rates for all trackers without resetting windows
	for _, tracker := range w.FlowRateTrackers {
		now := time.Now()
		elapsed := now.Sub(tracker.WindowStart)

		// Calculate current rate if we have data
		if elapsed >= w.FlowRateConfig.WindowDuration && tracker.TupleCount > 0 {
			rate := float64(tracker.TupleCount) / elapsed.Seconds()
			// Update the tracker's last rate for precision, but don't reset window
			tracker.LastRate = rate
		}
	}

	// Also check for any tasks that might not have trackers yet
	w.mutex.RLock()
	tasksToCreate := make([]string, 0)
	for taskID := range w.Executors {
		if _, exists := w.FlowRateTrackers[taskID]; !exists {
			tasksToCreate = append(tasksToCreate, taskID)
		}
	}
	w.mutex.RUnlock()

	// Create trackers for tasks that don't have them
	for _, taskID := range tasksToCreate {
		w.FlowRateTrackers[taskID] = &types.TaskFlowRate{
			TaskID:         taskID,
			WindowStart:    time.Now(),
			LastReportTime: time.Now(),
		}
	}
}

func (w *WorkerNode) reportAllTaskFlowRates() {
	w.FlowRateMutex.RLock()
	allTaskRates := make(map[string]float64)

	for taskID, tracker := range w.FlowRateTrackers {
		if tracker.StartTime.After(time.Time{}) && tracker.TupleCount > 0 {
			now := time.Now()
			duration := now.Sub(tracker.StartTime).Seconds()
			var rate float64
			if duration > 0 {
				rate = float64(tracker.TupleCount) / duration
			} else {
				rate = 0.0
			}
			allTaskRates[taskID] = rate
		} else {
			allTaskRates[taskID] = 0.0
		}
	}
	w.FlowRateMutex.RUnlock()

	if len(allTaskRates) == 0 {
		return
	}

	w.sendAggregatedFlowRateReport(allTaskRates)
}

// sendAggregatedFlowRateReport sends an aggregated flow rate report to the leader
func (w *WorkerNode) sendAggregatedFlowRateReport(taskRates map[string]float64) {
	if w.leaderClient == nil {
		return
	}

	report := &pb.FlowRateReport{
		WorkerId:  w.WorkerID,
		TaskRates: taskRates,
		Timestamp: time.Now().UnixNano(),
	}

	// Send to leader via gRPC
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := w.leaderClient.ReportFlowRate(ctx, report)
	if err != nil {
	} else {
	}
}

// isDuplicate checks if a tuple has already been processed
func (w *WorkerNode) isDuplicate(sourceTaskID string, tupleID int64) bool {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.processedSets == nil {
		w.processedSets = make(map[string]*ProcessedSet)
	}

	processedSet, exists := w.processedSets[sourceTaskID]
	if !exists {
		processedSet = &ProcessedSet{}
		w.processedSets[sourceTaskID] = processedSet
	}

	return processedSet.IsProcessed(tupleID)
}

// markProcessed marks a tuple as processed
func (w *WorkerNode) markProcessed(sourceTaskID string, tupleID int64) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.processedSets == nil {
		w.processedSets = make(map[string]*ProcessedSet)
	}

	processedSet, exists := w.processedSets[sourceTaskID]
	if !exists {
		processedSet = &ProcessedSet{}
		w.processedSets[sourceTaskID] = processedSet
	}

	processedSet.MarkProcessed(tupleID)
}

// persistTuple persists a tuple to WAL for durability
func (w *WorkerNode) persistTuple(tuple *pb.Tuple) error {
	// For now, we'll use a simple approach - create a journal for the source task
	// In a real implementation, you might want to use a shared journal or HyDFS

	// Create or get the journal for this source task
	journalPath := fmt.Sprintf("/tmp/rainstorm-logs/%s.journal", tuple.SourceTaskId)

	// Create directory if it doesn't exist
	logDir := "/tmp/rainstorm-logs"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return fmt.Errorf("failed to create journal directory: %v", err)
	}

	// Open journal file for append
	file, err := os.OpenFile(journalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to open journal file: %v", err)
	}
	defer file.Close()

	// Create WAL entry
	entry := logging.WALEntry{
		Operation: "START",
		TupleID:   tuple.TupleId,
		Timestamp: time.Now(),
	}

	// Marshal to JSON
	jsonData, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("failed to marshal WAL entry: %v", err)
	}

	// Write to file
	_, err = file.Write(jsonData)
	if err != nil {
		return fmt.Errorf("failed to write WAL entry: %v", err)
	}

	// Add newline for readability
	_, err = file.WriteString("\n")
	if err != nil {
		return fmt.Errorf("failed to write newline: %v", err)
	}

	// Ensure data is written to disk
	return file.Sync()
}

// sendAckToUpstream sends an ACK message back to the upstream worker via the gRPC stream
// This method is called by executors via the ACK callback
func (w *WorkerNode) sendAckToUpstream(ack *pb.AckMessage) {
	logging.GetLogger().Info("WORKER: Sending ACK to upstream",
		zap.String("worker_id", w.WorkerID),
		zap.String("task_id", ack.TaskId),
		zap.Int64("tuple_id", ack.TupleId))

	// For now, we don't have access to the stream here since ACKs are sent asynchronously
	// In the current architecture, ACKs are sent directly in the PushTuple method
	// This method is a placeholder for future refactoring if needed
}

// UpdateTaskMapping updates the task mapping for a specific task with hot-swapping capability
func (w *WorkerNode) UpdateTaskMapping(ctx context.Context, req *pb.UpdateTaskMappingRequest) (*pb.UpdateTaskMappingResponse, error) {
	// The request contains task_mappings which is a map of task_id -> address
	// We need to update routes for executors that send to these tasks

	updatedTasks := make([]string, 0)
	w.mutex.RLock()
	for executorID, executor := range w.Executors {
		// Get current routes for this executor
		currentRoutes := executor.GetRoutes()

		// Check if any of the current routes need address updates
		updatedRoutes := make([]collectors.Route, len(currentRoutes))
		needsUpdate := false

		for i, route := range currentRoutes {
			updatedRoutes[i] = route
			// If this route's TaskID is in the mapping and address is empty or different, update it
			if newAddress, exists := req.TaskMappings[route.TaskID]; exists {
				if route.Address != newAddress {
					updatedRoutes[i].Address = newAddress
					needsUpdate = true
					logging.GetLogger().With(zap.String("component", "worker")).Debug("Updated route address",
						zap.String("executor_id", executorID),
						zap.String("task_id", route.TaskID),
						zap.String("old_address", route.Address),
						zap.String("new_address", newAddress))
				}
			}
		}

		if needsUpdate {
			// Update the executor's routes atomically
			// The retry mechanism will automatically handle pending tuples with new routes
			executor.SetRoutes(updatedRoutes)
			updatedTasks = append(updatedTasks, executorID)
		}
	}
	w.mutex.RUnlock()

	logging.GetLogger().With(zap.String("component", "worker")).Info("UpdateTaskMapping completed",
		zap.String("worker_id", w.WorkerID),
		zap.Strings("updated_tasks", updatedTasks),
		zap.Int("mapping_count", len(req.TaskMappings)))

	return &pb.UpdateTaskMappingResponse{
		Success: true,
		Message: "Task mapping updated successfully",
	}, nil
}

// startLocalFailureDetectionRoutine starts the background local failure detection goroutine
func (w *WorkerNode) startLocalFailureDetectionRoutine() {
	logging.GetLogger().With(zap.String("component", "worker")).Info("Starting local failure detection routine")

	ticker := time.NewTicker(2 * time.Second) // Check every 2 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			w.detectLocalTaskFailures()
		case <-w.stop:
			logging.GetLogger().With(zap.String("component", "worker")).Info("Stopping local failure detection routine")
			return
		}
	}
}

// detectLocalTaskFailures checks for failed tasks on this worker and reports them to the leader
func (w *WorkerNode) detectLocalTaskFailures() {
	w.mutex.RLock()
	defer w.mutex.RUnlock()

	for taskID, executor := range w.Executors {
		// Check if executor is in failed state
		if executor.isTaskFailed() {
			reason := executor.getFailureReason()
			logging.GetLogger().With(zap.String("component", "worker")).Warn("Detected failed task",
				zap.String("task_id", taskID),
				zap.String("reason", reason))

			// Report failure to leader
			go w.reportTaskFailureToLeader(taskID, reason)
		}
	}
}

// reportTaskFailureToLeader reports a task failure to the leader via dedicated RPC
func (w *WorkerNode) reportTaskFailureToLeader(taskID, reason string) {
	if w.leaderClient == nil {
		logging.GetLogger().With(zap.String("component", "worker")).Error("Cannot report failure: no leader client",
			zap.String("task_id", taskID),
			zap.String("reason", reason))
		return
	}

	report := &pb.WorkerFailureReport{
		WorkerId:  w.WorkerID,
		TaskId:    taskID,
		Reason:    reason,
		Timestamp: time.Now().UnixNano(),
		Pid:       int32(0), // PID not available in worker context
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := w.leaderClient.HandleWorkerFailureReport(ctx, report)
	if err != nil {
		logging.GetLogger().With(zap.String("component", "worker")).Error("Failed to report task failure to leader",
			zap.String("task_id", taskID),
			zap.String("reason", reason),
			zap.Error(err))
	} else {
		logging.GetLogger().With(zap.String("component", "worker")).Info("Successfully reported task failure to leader",
			zap.String("task_id", taskID),
			zap.String("reason", reason),
			zap.String("response", resp.Message))
	}
}
