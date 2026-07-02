package leader

import (
	"context"
	"fmt"
	"go.uber.org/zap"
	"mp4/internal/common/collectors"
	"mp4/internal/common/logging"
	"mp4/internal/common/sources"
	"mp4/internal/pb"
	"mp4/internal/ui"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type TaskInfo struct {
	config   pb.TaskConfig
	status   pb.TaskStatus
	workerId string
}

type WorkerInfo struct {
	id         string
	address    string
	capacity   int
	freeSlots  int
	client     pb.WorkerServiceClient
	dataClient pb.DataPlaneClient
	dataConn   *grpc.ClientConn
}

type LeaderNode struct {
	pb.UnimplementedLeaderServiceServer

	mutex        sync.RWMutex
	nextWorkerID int
	nextJobID    int

	JobID string // Current job ID

	NumStages     int
	TasksPerStage int
	HydfsSource   string
	HydfsDest     string
	ExactlyOnce   bool
	Autoscale     bool
	InputRate     int // tuples per second (0 = unlimited)

	// topology structure
	Stages map[int]*StageMetadata

	Workers map[string]*WorkerInfo

	// Source reader management
	SourceReader     *sources.SourceTask
	SourceReaderLock sync.RWMutex

	// Flow rate tracking
	TaskFlowRates map[string]float64 // task_id -> current_rate
	StageAverages map[int]float64    // stage_id -> stage_throughput
	FlowRateMutex sync.RWMutex

	// Autoscaling configuration
	AutoscaleEnabled bool
	LowWatermark     int32 // tuples/sec per task
	HighWatermark    int32 // tuples/sec per task

	// Autoscaling state
	autoscalingActive bool

	// Control channel for stopping background routines
	stop chan struct{}
}

func NewLeader(sinkAddr string) (*LeaderNode, error) {
	l := &LeaderNode{
		Stages:  make(map[int]*StageMetadata),
		Workers: make(map[string]*WorkerInfo),
		// Initialize flow rate tracking maps
		TaskFlowRates: make(map[string]float64),
		StageAverages: make(map[int]float64),
		// Initialize stop channel for background routines
		stop: make(chan struct{}),
	}

	return l, nil
}

type StageMetadata struct {
	ExeName  string
	Args     []string
	NumTasks int
	Tasks    map[int]*TaskMetadata
}

func (l *LeaderNode) SubmitJob(ctx context.Context, req *pb.JobConfig) (*pb.SubmitJobResponse, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	// Start background failed task scanner (every 2 seconds)
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			<-ticker.C
			// CheckAndRescheduleFailedTasks functionality removed
		}
	}()

	// Generate 4-digit job ID
	l.nextJobID++
	jobID := fmt.Sprintf("%04d", l.nextJobID)
	l.JobID = jobID

	logging.GetLogger().With(zap.String("component", "leader")).Info("Received job submission",
		zap.String("job_id", jobID),
		zap.Int("stages", int(req.NumStages)),
		zap.Int("tasks_per_stage", int(req.TasksPerStage)),
		zap.String("source", req.HydfsSource),
		zap.String("dest", req.HydfsDest),
		zap.Int("input_rate", int(req.InputRate)))

	// Clear previous job configuration
	l.Stages = make(map[int]*StageMetadata)
	l.NumStages = int(req.NumStages)
	l.TasksPerStage = int(req.TasksPerStage)
	l.HydfsSource = req.HydfsSource
	l.HydfsDest = req.HydfsDest
	l.ExactlyOnce = req.ExactlyOnce
	l.Autoscale = req.AutoscaleEnabled
	l.AutoscaleEnabled = req.AutoscaleEnabled
	l.LowWatermark = req.LowWatermark
	l.HighWatermark = req.HighWatermark
	l.InputRate = int(req.InputRate) // Store the input rate

	if len(req.OpConfigs) != l.NumStages {
		return nil, fmt.Errorf("Number of op configs (%d) does not match number of stages (%d)", len(req.OpConfigs), l.NumStages)
	}

	for i := 0; i < l.NumStages; i++ {
		opConfig := req.OpConfigs[i]
		stageSize := l.TasksPerStage

		l.Stages[i] = &StageMetadata{
			ExeName:  opConfig.ExePath,
			Args:     opConfig.ExeArgs,
			NumTasks: stageSize,
			Tasks:    make(map[int]*TaskMetadata, stageSize),
		}

		for t := 0; t < stageSize; t++ {
			// Generate unique task ID with job ID
			taskID := fmt.Sprintf("%s:%d:%d", l.JobID, i, t)
			l.Stages[i].Tasks[t] = &TaskMetadata{
				ID:    taskID,
				State: "IDLE",
			}
		}
	}

	logging.GetLogger().With(zap.String("component", "leader")).Info("Job configured successfully",
		zap.Int("total_stages", l.NumStages),
		zap.Int("tasks_per_stage", l.TasksPerStage),
		zap.Int("input_rate", l.InputRate))

	// Note: NetworkEmitter is no longer used - TaskProcessor handles rate limiting directly
	logging.GetLogger().With(zap.String("component", "leader")).Info("Using TaskProcessor with rate limiting",
		zap.Int("rate", l.InputRate),
		zap.Int("burst", l.InputRate*2))

	// Start task assignment and source reader in a goroutine to avoid blocking
	go func() {
		if err := l.AssignAndStartAllTasks(); err != nil {
			logging.GetLogger().With(zap.String("component", "leader")).Error("Failed to assign and start tasks",
				zap.Error(err))
			return
		}

		// Wait for all tasks to be ready for data before starting source reader
		if err := l.WaitForAllTasksReady(); err != nil {
			logging.GetLogger().With(zap.String("component", "leader")).Error("Failed waiting for tasks to be ready",
				zap.Error(err))
			return
		}

		// NOW start source reader (synchronously) - all downstream tasks are ready
		if req.HydfsSource != "" {
			if err := l.CreateSourceReaderTask(req.HydfsSource); err != nil {
				logging.GetLogger().With(zap.String("component", "leader")).Error("Failed to create source reader",
					zap.Error(err))
				return
			}
		}

		logging.GetLogger().With(zap.String("component", "leader")).Info("Job submission completed successfully")

		// Start autoscaling monitor if enabled
		if l.AutoscaleEnabled {
			go l.StartAutoscalingMonitor()
		}

		// Start status polling routine (replaces heartbeat mechanism)
		go l.StartStatusPollingRoutine()

		// Start failure handling routine to reschedule failed tasks
		go l.startFailureHandlingRoutine()
	}()

	return &pb.SubmitJobResponse{JobId: l.JobID}, nil
}

// GetTaskStatus implements the GetTaskStatus RPC
func (l *LeaderNode) GetTaskStatus(ctx context.Context, req *pb.GetTaskStatusRequest) (*pb.GetTaskStatusResponse, error) {
	l.mutex.RLock()
	defer l.mutex.RUnlock()

	var tasks []*pb.TaskInfo

	// Use internal topology to get task information
	for _, stage := range l.Stages {
		for _, task := range stage.Tasks {
			var status pb.TaskStatus
			switch task.State {
			case "IDLE":
				status = pb.TaskStatus_UNKNOWN
			case "ASSIGNED":
				status = pb.TaskStatus_STARTING
			case "RUNNING":
				status = pb.TaskStatus_RUNNING
			case "COMPLETED":
				status = pb.TaskStatus_COMPLETED
			case "FAILED":
				status = pb.TaskStatus_FAILED
			default:
				status = pb.TaskStatus_UNKNOWN
			}

			// Convert string outputs to TaskEndpoint format for TaskInfo
			var downstreamTaskEndpoints []*pb.TaskEndpoint
			for _, output := range task.Outputs {
				downstreamTaskEndpoints = append(downstreamTaskEndpoints, &pb.TaskEndpoint{
					StreamId: output,
					Address:  "", // Will be filled in by worker
				})
			}
			taskInfo := &pb.TaskInfo{
				TaskId:            task.ID,
				WorkerId:          task.AssignedWorker,
				Pid:               int32(task.PID),
				OpExe:             "", // We don't track executable path in leader
				LogFile:           fmt.Sprintf("/tmp/rainstorm-logs/%s.log", task.ID),
				Status:            status,
				DownstreamTaskIds: task.Outputs, // Keep as []string for TaskInfo
			}

			tasks = append(tasks, taskInfo)

			logging.GetLogger().With(zap.String("component", "leader")).Debug("Task info from topology",
				zap.String("task_id", task.ID),
				zap.String("worker_id", task.AssignedWorker),
				zap.Int("pid", task.PID),
				zap.String("status", task.State))
		}
	}

	logging.GetLogger().With(zap.String("component", "leader")).Info("Returning task status",
		zap.Int("task_count", len(tasks)))
	return &pb.GetTaskStatusResponse{Tasks: tasks}, nil
}

// KillTask implements the KillTask RPC
func (l *LeaderNode) KillTask(ctx context.Context, req *pb.KillTaskRequest) (*pb.KillTaskResponse, error) {
	logging.GetLogger().With(zap.String("component", "leader")).Info("Received kill task request",
		zap.Int32("pid", req.Pid))

	// Find the worker that has a task with this PID
	var targetWorker *WorkerInfo
	var targetTaskID string

	l.mutex.RLock()
	for _, stage := range l.Stages {
		for _, task := range stage.Tasks {
			logging.GetLogger().With(zap.String("component", "leader")).Debug("Checking task for PID match",
				zap.String("task_id", task.ID),
				zap.Int("task_pid", task.PID),
				zap.Int32("requested_pid", req.Pid))
			if task.PID == int(req.Pid) {
				targetTaskID = task.ID
				targetWorker = l.Workers[task.AssignedWorker]
				logging.GetLogger().With(zap.String("component", "leader")).Info("Found task with matching PID",
					zap.String("task_id", targetTaskID),
					zap.String("worker_id", task.AssignedWorker),
					zap.Int32("pid", req.Pid))
				break
			}
		}
		if targetWorker != nil {
			break
		}
	}
	l.mutex.RUnlock()

	if targetWorker == nil {
		message := fmt.Sprintf("No task found with PID %d", req.Pid)
		logging.GetLogger().With(zap.String("component", "leader")).Error("Kill task failed",
			zap.String("message", message))
		// Debug: Log all current tasks and their PIDs
		l.mutex.RLock()
		for _, stage := range l.Stages {
			for _, task := range stage.Tasks {
				logging.GetLogger().With(zap.String("component", "leader")).Error("Current task info",
					zap.String("task_id", task.ID),
					zap.Int("pid", task.PID),
					zap.String("state", task.State))
			}
		}
		l.mutex.RUnlock()
		return &pb.KillTaskResponse{
			Success: false,
			Message: message,
		}, nil
	}

	// Call the worker's KillTask RPC
	killReq := &pb.KillTaskRequest{
		Pid: req.Pid,
	}

	resp, err := targetWorker.client.KillTask(ctx, killReq)
	if err != nil {
		logging.GetLogger().With(zap.String("component", "leader")).Error("Failed to kill task on worker",
			zap.String("worker_id", targetWorker.id),
			zap.String("task_id", targetTaskID),
			zap.Int32("pid", req.Pid),
			zap.Error(err))
		return &pb.KillTaskResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to kill task on worker: %v", err),
		}, nil
	}

	if resp.Success {
		logging.GetLogger().With(zap.String("component", "leader")).Info("Successfully killed task",
			zap.String("task_id", targetTaskID),
			zap.String("worker_id", targetWorker.id),
			zap.Int32("pid", req.Pid))
	}

	return resp, nil
}

// GetWorkerTaskList gets the list of tasks running on a specific worker
func (l *LeaderNode) GetWorkerTaskList(ctx context.Context, workerID string) (*pb.ListTasksResponse, error) {
	logging.GetLogger().Debug("Getting task list for worker",
		zap.String("worker_id", workerID))

	l.mutex.RLock()
	worker := l.Workers[workerID]
	l.mutex.RUnlock()

	if worker == nil {
		return nil, fmt.Errorf("worker %s not found", workerID)
	}

	// Call the worker's ListTasks RPC
	resp, err := worker.client.ListTasks(ctx, &pb.ListTasksRequest{})
	if err != nil {
		logging.GetLogger().Error("Failed to get task list from worker",
			zap.String("worker_id", workerID),
			zap.Error(err))
		return nil, err
	}

	logging.GetLogger().Debug("Successfully got task list from worker",
		zap.String("worker_id", workerID),
		zap.Int("task_count", len(resp.Tasks)))
	return resp, nil
}

// GetWorkerTaskStatus gets the status of a specific task on a worker
func (l *LeaderNode) GetWorkerTaskStatus(ctx context.Context, workerID string, taskID string) (*pb.WorkerGetTaskStatusResponse, error) {
	logging.GetLogger().Debug("Getting task status",
		zap.String("worker_id", workerID),
		zap.String("task_id", taskID))

	l.mutex.RLock()
	worker := l.Workers[workerID]
	l.mutex.RUnlock()

	if worker == nil {
		return nil, fmt.Errorf("worker %s not found", workerID)
	}

	// Call the worker's GetTaskStatus RPC
	resp, err := worker.client.GetTaskStatus(ctx, &pb.WorkerGetTaskStatusRequest{TaskId: taskID})
	if err != nil {
		logging.GetLogger().Error("Failed to get task status from worker",
			zap.String("worker_id", workerID),
			zap.String("task_id", taskID),
			zap.Error(err))
		return nil, err
	}

	logging.GetLogger().Debug("Successfully got task status",
		zap.String("worker_id", workerID),
		zap.String("task_id", taskID))
	return resp, nil
}

// StopWorkerTask stops a specific task on a worker
func (l *LeaderNode) StopWorkerTask(ctx context.Context, workerID string, taskID string) error {
	logging.GetLogger().Info("Stopping task on worker",
		zap.String("task_id", taskID),
		zap.String("worker_id", workerID))

	l.mutex.RLock()
	worker := l.Workers[workerID]
	l.mutex.RUnlock()

	if worker == nil {
		return fmt.Errorf("worker %s not found", workerID)
	}

	// Call the worker's StopTask RPC
	_, err := worker.client.StopTask(ctx, &pb.StopTaskRequest{TaskId: taskID})
	if err != nil {
		logging.GetLogger().Error("Failed to stop task on worker",
			zap.String("task_id", taskID),
			zap.String("worker_id", workerID),
			zap.Error(err))
		return err
	}

	logging.GetLogger().Info("Successfully stopped task on worker",
		zap.String("task_id", taskID),
		zap.String("worker_id", workerID))
	return nil
}

// GetWorkerTaskLog implements the log proxy method
func (l *LeaderNode) GetWorkerTaskLog(ctx context.Context, req *pb.TaskLogRequest) (*pb.TaskLogResponse, error) {
	logging.GetLogger().Debug("Received log request for task",
		zap.String("task_id", req.TaskId))

	// Find which worker is running this task
	l.mutex.RLock()
	var targetWorker *WorkerInfo
	var taskInfo *TaskMetadata

	// Search through all stages to find the task
	for _, stage := range l.Stages {
		for _, task := range stage.Tasks {
			if task.ID == req.TaskId {
				taskInfo = task
				if task.AssignedWorker != "" {
					targetWorker = l.Workers[task.AssignedWorker]
				}
				break
			}
		}
	}
	l.mutex.RUnlock()

	if taskInfo == nil {
		return &pb.TaskLogResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Task %s not found", req.TaskId),
		}, nil
	}

	if targetWorker == nil {
		return &pb.TaskLogResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Worker %s not found or not available", taskInfo.AssignedWorker),
		}, nil
	}

	// Proxy the request to the worker
	logging.GetLogger().Debug("Forwarding log request to worker",
		zap.String("task_id", req.TaskId),
		zap.String("worker_id", targetWorker.id))

	resp, err := targetWorker.client.GetTaskLog(ctx, req)
	if err != nil {
		logging.GetLogger().Error("Failed to get log from worker",
			zap.String("task_id", req.TaskId),
			zap.String("worker_id", targetWorker.id),
			zap.Error(err))
		return &pb.TaskLogResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Failed to get log from worker: %v", err),
		}, nil
	}

	logging.GetLogger().Debug("Successfully retrieved log from worker",
		zap.String("task_id", req.TaskId),
		zap.String("worker_id", targetWorker.id))
	return resp, nil
}

// StreamWorkerTaskLog is not implemented as a gRPC method - streaming is handled via HTTP endpoints

// GetWorkerTaskLogTail implements the log tail proxy method
func (l *LeaderNode) GetWorkerTaskLogTail(ctx context.Context, req *pb.TaskLogTailRequest) (*pb.TaskLogTailResponse, error) {
	logging.GetLogger().Debug("Received log tail request for task",
		zap.String("task_id", req.TaskId))

	// Find which worker is running this task
	l.mutex.RLock()
	var targetWorker *WorkerInfo
	var taskInfo *TaskMetadata

	// Search through all stages to find the task
	for _, stage := range l.Stages {
		for _, task := range stage.Tasks {
			if task.ID == req.TaskId {
				taskInfo = task
				if task.AssignedWorker != "" {
					targetWorker = l.Workers[task.AssignedWorker]
				}
				break
			}
		}
	}
	l.mutex.RUnlock()

	if taskInfo == nil {
		return &pb.TaskLogTailResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Task %s not found", req.TaskId),
		}, nil
	}

	if targetWorker == nil {
		return &pb.TaskLogTailResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Worker %s not found or not available", taskInfo.AssignedWorker),
		}, nil
	}

	// Proxy the request to the worker
	logging.GetLogger().Debug("Forwarding log tail request to worker",
		zap.String("task_id", req.TaskId),
		zap.String("worker_id", targetWorker.id))

	resp, err := targetWorker.client.GetTaskLogTail(ctx, req)
	if err != nil {
		logging.GetLogger().Error("Failed to get log tail from worker",
			zap.String("task_id", req.TaskId),
			zap.String("worker_id", targetWorker.id),
			zap.Error(err))
		return &pb.TaskLogTailResponse{
			TaskId:  req.TaskId,
			Success: false,
			Message: fmt.Sprintf("Failed to get log tail from worker: %v", err),
		}, nil
	}

	logging.GetLogger().Debug("Successfully retrieved log tail from worker",
		zap.String("task_id", req.TaskId),
		zap.String("worker_id", targetWorker.id))
	return resp, nil
}

func (l *LeaderNode) Register(ctx context.Context, req *pb.RegisterRequest) (*pb.RegisterResponse, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	workerAddress := req.WorkerAddress

	logging.GetLogger().Info("Registering worker",
		zap.String("worker_address", workerAddress))

	conn, err := grpc.Dial(workerAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logging.GetLogger().Error("Failed to connect to worker",
			zap.String("worker_address", workerAddress),
			zap.Error(err))
		// Decide if you want to fail registration or just log the error
		return nil, err
	}
	client := pb.NewWorkerServiceClient(conn)

	// Also create DataPlane client for streaming data to this worker
	dataConn, err := grpc.Dial(workerAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logging.GetLogger().Error("Failed to create DataPlane connection to worker",
			zap.String("worker_address", workerAddress),
			zap.Error(err))
		conn.Close()
		return nil, err
	}
	dataClient := pb.NewDataPlaneClient(dataConn)

	l.Workers[workerAddress] = &WorkerInfo{
		id:         workerAddress, // Use address as ID
		address:    workerAddress,
		client:     client,
		dataClient: dataClient,
		dataConn:   dataConn,
	}

	logging.GetLogger().Info("Successfully registered worker",
		zap.String("worker_address", workerAddress))

	return &pb.RegisterResponse{}, nil
}

// ReportFlowRate handles flow rate reports from workers
func (l *LeaderNode) ReportFlowRate(ctx context.Context, report *pb.FlowRateReport) (*pb.FlowRateResponse, error) {
	l.FlowRateMutex.Lock()
	defer l.FlowRateMutex.Unlock()

	// Store individual task rates
	for taskID, rate := range report.TaskRates {
		l.TaskFlowRates[taskID] = rate
	}

	// Recalculate stage throughput
	l.calculateStageThroughput()

	// Format stage throughputs as comma-separated string
	var stageThroughputs []string
	for stageID, avg := range l.StageAverages {
		stageThroughputs = append(stageThroughputs, fmt.Sprintf("Stage %d: %.2f tuples/sec", stageID, avg))
	}

	// Log the one-liner flow rate report at INFO level
	logging.GetLogger().Debug("Flow rate report",
		zap.String("worker_id", report.WorkerId),
		zap.String("stages", strings.Join(stageThroughputs, ", ")),
		zap.Int("total_tasks", len(report.TaskRates)),
		zap.Int("total_stages", len(l.StageAverages)))

	return &pb.FlowRateResponse{
		Success: true,
		Message: "Flow rate reported successfully",
	}, nil
}

// calculateStageThroughput calculates total throughput for each stage (sum of all task throughputs)
func (l *LeaderNode) calculateStageThroughput() {
	// Clear existing throughput values
	l.StageAverages = make(map[int]float64)

	// Group task rates by stage
	stageTaskRates := make(map[int][]float64)

	for taskID, rate := range l.TaskFlowRates {
		// Extract stage ID from task ID (format: "jobID:stage_num:task_num")
		parts := strings.Split(taskID, ":")
		if len(parts) >= 3 {
			stageID, err := strconv.Atoi(parts[1])
			if err == nil {
				stageTaskRates[stageID] = append(stageTaskRates[stageID], rate)
			}
		}
	}

	// Calculate total throughput for each stage (sum of all task throughputs)
	for stageID, rates := range stageTaskRates {
		if len(rates) > 0 {
			var sum float64
			for _, rate := range rates {
				sum += rate
			}
			l.StageAverages[stageID] = sum
		}
	}

	logging.GetLogger().Debug("Updated stage throughput",
		zap.Any("stage_throughput", l.StageAverages))
}

// GetFlowRateReport returns the current flow rate information
func (l *LeaderNode) GetFlowRateReport() (map[string]float64, map[int]float64) {
	l.FlowRateMutex.RLock()
	defer l.FlowRateMutex.RUnlock()

	// Return copies to avoid race conditions
	taskRates := make(map[string]float64)
	for taskID, rate := range l.TaskFlowRates {
		taskRates[taskID] = rate
	}

	stageAverages := make(map[int]float64)
	for stageID, avg := range l.StageAverages {
		stageAverages[stageID] = avg
	}

	return taskRates, stageAverages
}

// findTask finds a task by ID and returns its stage and metadata
func (l *LeaderNode) findTask(taskID string) (*StageMetadata, *TaskMetadata) {
	for _, s := range l.Stages {
		for _, task := range s.Tasks {
			if task.ID == taskID {
				return s, task
			}
		}
	}
	return nil, nil
}

type TaskMetadata struct {
	ID                string
	AssignedWorker    string
	State             string
	PID               int
	Outputs           []string // Downstream task IDs (logical identifiers)
	DownstreamTaskIDs []string // Task IDs that this task sends data to
	LastHeartbeat     int64    // Last heartbeat timestamp from worker
	FailureReason     string   // Reason for task failure
	FailureTime       int64    // Timestamp when failure was detected
	LogFile           string   // Log file path for leader (for monitoring/debugging)
}

// HandleFailures scans for failed tasks and handles them by rescheduling
func (l *LeaderNode) HandleFailures() {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	var failedTasks []*TaskMetadata
	var failedStages []*StageMetadata

	// Scan all tasks for FAILED state
	for _, stage := range l.Stages {
		for _, task := range stage.Tasks {
			if task.State == "FAILED" {
				failedTasks = append(failedTasks, task)
				failedStages = append(failedStages, stage)
				logging.GetLogger().Warn("Found failed task for rescheduling",
					zap.String("task_id", task.ID),
					zap.String("worker_id", task.AssignedWorker))
			}
		}
	}

	// Handle each failed task
	for i, task := range failedTasks {
		stage := failedStages[i]
		l.rescheduleFailedTask(task, stage)
	}

}

// rescheduleFailedTask implements the actual rescheduling logic for a failed task
func (l *LeaderNode) rescheduleFailedTask(task *TaskMetadata, stage *StageMetadata) {
	// Clean up state from the failed task on the original worker
	l.cleanupFailedTaskState(task, stage)

	// Select new worker using AssignTask for proper load balancing
	worker := l.AssignTask()

	if worker == nil {
		logging.GetLogger().Error("Cannot reschedule failed task - no workers available",
			zap.String("task_id", task.ID),
			zap.String("current_state", task.State),
			zap.String("original_worker", task.AssignedWorker))
		return
	}

	// Update task metadata with new worker assignment
	task.AssignedWorker = worker.address
	task.State = "ASSIGNED" // Reset to ASSIGNED state for restart

	logging.GetLogger().Info("Rescheduling failed task on new worker",
		zap.String("task_id", task.ID),
		zap.String("new_worker", worker.id),
		zap.String("worker_address", worker.address))

	// Set up input/output endpoints for the rescheduled task
	l.setupTaskEndpointsForRescheduledTask(task, stage, worker)

	// Start the task on the new worker with recovery flag
	go l.StartTaskWithRecovery(task, stage)

	// Wait for task to successfully start before updating upstream routes
	go l.waitForTaskToStartAndUpdateUpstreamRoutes(task.ID, worker.address)
}

// waitForTaskToStartAndUpdateUpstreamRoutes waits for a task to reach RUNNING state before updating upstream routes
func (l *LeaderNode) waitForTaskToStartAndUpdateUpstreamRoutes(taskID string, newWorkerAddress string) {
	const (
		pollInterval = 500 * time.Millisecond
		timeout      = 10 * time.Second
	)

	logging.GetLogger().With(zap.String("component", "leader")).Info("Waiting for task to start before updating upstream routes",
		zap.String("task_id", taskID),
		zap.String("new_worker_address", newWorkerAddress))

	timeoutChan := time.After(timeout)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-timeoutChan:
			// Timeout reached - task didn't start successfully
			l.mutex.RLock()
			var task *TaskMetadata
			for _, stage := range l.Stages {
				for _, t := range stage.Tasks {
					if t.ID == taskID {
						task = t
						break
					}
				}
				if task != nil {
					break
				}
			}
			currentState := "UNKNOWN"
			if task != nil {
				currentState = task.State
			}
			l.mutex.RUnlock()

			logging.GetLogger().With(zap.String("component", "leader")).Error("Timeout waiting for task to start - not updating upstream routes",
				zap.String("task_id", taskID),
				zap.String("new_worker_address", newWorkerAddress),
				zap.String("final_state", currentState))
			return

		case <-ticker.C:
			// Check task status with proper locking
			l.mutex.RLock()
			var task *TaskMetadata
			for _, stage := range l.Stages {
				for _, t := range stage.Tasks {
					if t.ID == taskID {
						task = t
						break
					}
				}
				if task != nil {
					break
				}
			}
			l.mutex.RUnlock()

			if task == nil {
				logging.GetLogger().With(zap.String("component", "leader")).Error("Task not found during status check",
					zap.String("task_id", taskID))
				return
			}

			currentState := task.State

			switch currentState {
			case "RUNNING":
				// Task started successfully - update upstream routes directly
				logging.GetLogger().With(zap.String("component", "leader")).Info("Task started successfully - updating upstream routes",
					zap.String("task_id", taskID),
					zap.String("new_worker_address", newWorkerAddress))
				l.updateUpstreamRoutesDirectly(taskID, newWorkerAddress)
				return

			case "FAILED":
				// Task failed to start - don't update routes
				logging.GetLogger().With(zap.String("component", "leader")).Error("Task failed to start - not updating upstream routes",
					zap.String("task_id", taskID))
				return

			case "ASSIGNED":
				// Still starting up - continue waiting
				logging.GetLogger().With(zap.String("component", "leader")).Debug("Task still starting up",
					zap.String("task_id", taskID),
					zap.String("state", currentState))
				// Continue polling

			default:
				// Unexpected state - log and continue waiting
				logging.GetLogger().With(zap.String("component", "leader")).Warn("Task in unexpected state during startup",
					zap.String("task_id", taskID),
					zap.String("state", currentState))
				// Continue polling in case it transitions to RUNNING
			}
		}
	}
}

// setupTaskEndpointsForRescheduledTask sets up input/output endpoints for a rescheduled task
func (l *LeaderNode) setupTaskEndpointsForRescheduledTask(task *TaskMetadata, stage *StageMetadata, worker *WorkerInfo) {
	var outputs []string
	var downstreamTaskIDs []string

	// Extract stage index from task ID (format: jobID:stageIndex:taskIndex)
	parts := strings.Split(task.ID, ":")
	if len(parts) < 3 {
		logging.GetLogger().Error("Invalid task ID format",
			zap.String("task_id", task.ID))
		return
	}

	stageIndex, err := strconv.Atoi(parts[1])
	if err != nil {
		logging.GetLogger().Error("Cannot parse stage index from task ID",
			zap.String("task_id", task.ID),
			zap.Error(err))
		return
	}

	logging.GetLogger().With(zap.String("component", "leader")).Info("Setting up endpoints for rescheduled task",
		zap.String("task_id", task.ID),
		zap.Int("stage_index", stageIndex),
		zap.String("new_worker_id", task.AssignedWorker))

	// Set up outputs to next stage (except for final stage)
	if stageIndex < l.NumStages-1 {
		nextStage := l.Stages[stageIndex+1]
		if nextStage != nil {
			logging.GetLogger().With(zap.String("component", "leader")).Debug("Setting up output routes to next stage",
				zap.String("task_id", task.ID),
				zap.Int("next_stage_index", stageIndex+1),
				zap.Int("next_stage_tasks", nextStage.NumTasks))

			for _, nextTask := range nextStage.Tasks {
				outputs = append(outputs, nextTask.ID) // Just task IDs
				downstreamTaskIDs = append(downstreamTaskIDs, nextTask.ID)

				logging.GetLogger().With(zap.String("component", "leader")).Debug("Added output route",
					zap.String("task_id", task.ID),
					zap.String("downstream_task_id", nextTask.ID))
			}

			logging.GetLogger().With(zap.String("component", "leader")).Info("Output routes configured",
				zap.String("task_id", task.ID),
				zap.Int("output_count", len(outputs)),
				zap.Int("downstream_task_count", len(downstreamTaskIDs)))
		}
	} else {
		// Final stage - no output routes
		logging.GetLogger().With(zap.String("component", "leader")).Info("Final stage task - no output routes needed",
			zap.String("task_id", task.ID))
	}

	task.Outputs = outputs
	task.DownstreamTaskIDs = downstreamTaskIDs
}

/*
AssignTask selects the worker with the least number of running tasks.
Returns nil if no workers are available.
*/
func (l *LeaderNode) AssignTask() *WorkerInfo {
	if len(l.Workers) == 0 {
		return nil
	}

	// Count running tasks per worker
	taskCounts := make(map[string]int)
	for _, stage := range l.Stages {
		for _, task := range stage.Tasks {
			if task.AssignedWorker != "" && task.State == "RUNNING" {
				taskCounts[task.AssignedWorker]++
			}
		}
	}

	// Find worker with minimum running tasks
	var minWorker *WorkerInfo
	minTasks := -1
	for id, worker := range l.Workers {
		count := taskCounts[id]
		if minTasks == -1 || count < minTasks {
			minTasks = count
			minWorker = worker
		}
	}
	return minWorker
}

// selectWorker implements round-robin worker selection
func (l *LeaderNode) selectWorker(stage int, taskIndex int) *WorkerInfo {
	l.mutex.RLock()
	defer l.mutex.RUnlock()

	if len(l.Workers) == 0 {
		return nil
	}

	// Round-robin assignment: workerIndex = (stage * tasksPerStage + taskIndex) % numWorkers
	workers := make([]*WorkerInfo, 0, len(l.Workers))
	for _, worker := range l.Workers {
		workers = append(workers, worker)
	}

	workerIndex := (stage*l.TasksPerStage + taskIndex) % len(workers)
	return workers[workerIndex]
}

func (l *LeaderNode) AssignTasks() {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	logging.GetLogger().Info("Starting task assignment",
		zap.Int("stages", l.NumStages),
		zap.Int("tasks_per_stage", l.TasksPerStage))

	// Track which workers have been assigned tasks
	assignedWorkers := make(map[string]int)

	for stage := 0; stage < l.NumStages; stage++ {
		stageMetadata := l.Stages[stage]

		for taskIndex := 0; taskIndex < stageMetadata.NumTasks; taskIndex++ {
			task := stageMetadata.Tasks[taskIndex]

			// Select worker for this task
			worker := l.selectWorker(stage, taskIndex)
			if worker == nil {
				logging.GetLogger().Error("No workers available for task",
					zap.String("task_id", task.ID))
				continue
			}

			task.AssignedWorker = worker.id
			task.State = "ASSIGNED"

			// Set up input/output endpoints for this task
			l.setupTaskEndpoints(stage, taskIndex, task, worker)

			assignedWorkers[worker.id]++

			logging.GetLogger().Info("Assigned task to worker",
				zap.String("task_id", task.ID),
				zap.String("worker_id", worker.id),
				zap.Int("stage", stage),
				zap.Int("task_index", taskIndex))

			// Start the task immediately
			go l.StartTask(task, stageMetadata)
		}
	}

	logging.GetLogger().Info("Task assignment completed",
		zap.Any("assigned_workers", assignedWorkers))
}

// setupTaskEndpoints sets up output endpoints for a task (inputs not needed in push model)
func (l *LeaderNode) setupTaskEndpoints(stage, taskIndex int, task *TaskMetadata, worker *WorkerInfo) {
	var outputs []string
	var downstreamTaskIDs []string

	// Set up outputs to next stage (except for final stage)
	if stage < l.NumStages-1 {
		nextStageSize := l.Stages[stage+1].NumTasks
		for nextTaskIndex := 0; nextTaskIndex < nextStageSize; nextTaskIndex++ {
			// Find which worker is running the next task
			nextTask := l.Stages[stage+1].Tasks[nextTaskIndex]
			outputs = append(outputs, nextTask.ID) // Just task IDs, not addresses
			downstreamTaskIDs = append(downstreamTaskIDs, nextTask.ID)
		}
	}
	// Final stage tasks have empty outputs (write to file/console)

	task.Outputs = outputs
	task.DownstreamTaskIDs = downstreamTaskIDs
}

// StartTask starts a task on its assigned worker
func (l *LeaderNode) StartTask(task *TaskMetadata, stage *StageMetadata) {
	l.mutex.RLock()
	worker := l.Workers[task.AssignedWorker]
	l.mutex.RUnlock()

	if worker == nil {
		logging.GetLogger().Error("Cannot start task: worker not found",
			zap.String("task_id", task.ID),
			zap.String("worker_address", task.AssignedWorker))
		return
	}

	// Determine operator type based on stage characteristics
	operatorType := l.getOperatorTypeForStage(stage)

	// Convert string outputs to TaskEndpoint format for TaskConfig
	// Since task.AssignedWorker is now the address, we need to find the address for each downstream task
	var taskEndpoints []*pb.TaskEndpoint
	for _, output := range task.Outputs {
		// Find the task with this ID and get its AssignedWorker (which is now the address)
		var address string
		for _, stage := range l.Stages {
			for _, taskMeta := range stage.Tasks {
				if taskMeta.ID == output {
					address = taskMeta.AssignedWorker
					break
				}
			}
			if address != "" {
				break
			}
		}
		taskEndpoints = append(taskEndpoints, &pb.TaskEndpoint{
			StreamId: output,
			Address:  address,
		})
	}
	taskConfig := &pb.TaskConfig{
		TaskId:       task.ID,
		OperatorType: operatorType,
		ExePath:      stage.ExeName,
		ExeArgs:      stage.Args,
		Outputs:      taskEndpoints, // Convert to TaskEndpoint format
	}

	logging.GetLogger().Info("Starting task on worker",
		zap.String("task_id", task.ID),
		zap.String("worker_address", worker.id),
		zap.String("operator_type", operatorType),
		zap.String("exe_path", stage.ExeName),
		zap.Strings("exe_args", stage.Args))

	// Start the task on the worker
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := worker.client.StartTask(ctx, taskConfig)
	if err != nil {
		logging.GetLogger().Error("Failed to start task on worker",
			zap.String("task_id", task.ID),
			zap.String("worker_address", worker.id),
			zap.Error(err))
		task.State = "FAILED"
		return
	}

	task.State = "RUNNING"
	logging.GetLogger().Info("Successfully started task",
		zap.String("task_id", task.ID))
}

// getOperatorTypeForStage determines operator type based on stage configuration
func (l *LeaderNode) getOperatorTypeForStage(stage *StageMetadata) string {
	exePath := strings.ToLower(stage.ExeName)

	// Map operator executable paths to operator types
	switch {
	case strings.Contains(exePath, "pattern_filter") || strings.Contains(exePath, "operators/pattern_filter"):
		return "FILTER"
	case strings.Contains(exePath, "text_replacer") || strings.Contains(exePath, "operators/text_replacer"):
		return "TRANSFORM"
	case strings.Contains(exePath, "field_extractor") || strings.Contains(exePath, "operators/field_extractor"):
		return "TRANSFORM"
	case strings.Contains(exePath, "count_aggregator") || strings.Contains(exePath, "operators/count_aggregator"):
		return "AGGREGATE"
	case strings.Contains(exePath, "operators/"):
		// Default for any other operators in the operators directory
		return "TRANSFORM"
	default:
		// Legacy fallback for any non-operator executables
		return "TRANSFORM"
	}
}

// CreateSourceReaderTask creates and starts a source reader task
func (l *LeaderNode) CreateSourceReaderTask(sourcePath string) error {
	l.SourceReaderLock.Lock()
	defer l.SourceReaderLock.Unlock()

	if l.SourceReader != nil {
		return fmt.Errorf("source reader task already exists")
	}

	// Use FileReader for local files
	// For HyDFS files, you can use: reader := sources.NewHyDFSSourceReader(sourcePath)
	logging.GetLogger().With(zap.String("component", "leader")).Info("Creating source reader with plain file reader",
		zap.String("source_path", sourcePath),
		zap.String("reader_type", "FileReader"))

	// Check if file exists and get file info for debugging
	if fileInfo, err := os.Stat(sourcePath); err == nil {
		logging.GetLogger().With(zap.String("component", "leader")).Info("Source file info",
			zap.String("source_path", sourcePath),
			zap.Int64("file_size_bytes", fileInfo.Size()),
			zap.Time("file_mod_time", fileInfo.ModTime()))
	} else {
		logging.GetLogger().With(zap.String("component", "leader")).Error("Source file not found",
			zap.String("source_path", sourcePath),
			zap.Error(err))
		return fmt.Errorf("source file not found: %v", err)
	}

	// Use FileReader for local files
	reader := sources.NewFileReader(sourcePath, "\n")

	// Set up outputs to stage 0 tasks with correct addresses
	routes := l.getStage0RoutesWithAddresses()

	// Create the source reader task using common infrastructure with input rate
	taskID := "source-reader"
	// Convert routes to TaskEndpoint format for source reader
	var taskEndpoints []*pb.TaskEndpoint
	for _, route := range routes {
		taskEndpoints = append(taskEndpoints, &pb.TaskEndpoint{
			StreamId: route.TaskID,
			Address:  route.Address,
		})
	}
	l.SourceReader = sources.NewSourceReaderTaskWithRate(taskID, reader, taskEndpoints, l.InputRate)

	// Apply rate limiting to the source reader's TaskProcessor if input rate is specified
	if l.InputRate > 0 {
		l.SourceReader.TaskProcessor.SetRateLimit(float64(l.InputRate), float64(l.InputRate*2))
		logging.GetLogger().With(zap.String("component", "leader")).Info("Applied rate limiting to source reader",
			zap.String("task_id", taskID),
			zap.Int("rate", l.InputRate),
			zap.Int("burst", l.InputRate*2))
	}

	// Start the task
	if err := l.SourceReader.Start(); err != nil {
		l.SourceReader = nil
		return fmt.Errorf("failed to start source reader: %v", err)
	}

	logging.GetLogger().Info("Source reader task created and started",
		zap.String("source_path", sourcePath),
		zap.Int("input_rate", l.InputRate))
	return nil
}

// getStage0Endpoints returns the task IDs for stage 0 tasks
func (l *LeaderNode) getStage0Endpoints() []string {
	var outputs []string

	stage0 := l.Stages[0]
	for taskIndex := 0; taskIndex < stage0.NumTasks; taskIndex++ {
		task := stage0.Tasks[taskIndex]
		outputs = append(outputs, task.ID) // Just task IDs
	}

	return outputs
}

// getStage0RoutesWithAddresses returns routes with addresses for stage 0 tasks
func (l *LeaderNode) getStage0RoutesWithAddresses() []collectors.Route {
	var routes []collectors.Route

	stage0 := l.Stages[0]
	for taskIndex := 0; taskIndex < stage0.NumTasks; taskIndex++ {
		task := stage0.Tasks[taskIndex]
		if task.AssignedWorker != "" {
			worker := l.Workers[task.AssignedWorker]
			if worker != nil {
				routes = append(routes, collectors.Route{
					TaskID:  task.ID,
					Address: worker.address,
				})
			}
		}
	}

	return routes
}

// StopSourceReader stops the source reader task
func (l *LeaderNode) StopSourceReader() {
	l.SourceReaderLock.Lock()
	defer l.SourceReaderLock.Unlock()

	if l.SourceReader != nil {
		l.SourceReader.Stop()
		l.SourceReader = nil
		logging.GetLogger().Info("Source reader task stopped")
	}
}

// GetSourceReaderStatus returns the status of the source reader
func (l *LeaderNode) GetSourceReaderStatus() *sources.SourceReaderStatus {
	l.SourceReaderLock.RLock()
	defer l.SourceReaderLock.RUnlock()

	if l.SourceReader != nil {
		status := l.SourceReader.GetStatus()
		return &status
	}

	return nil
}

// GetStatus implements the LeaderService interface
func (l *LeaderNode) GetStatus(ctx context.Context) (*ui.DashboardStatus, error) {
	l.mutex.RLock()
	defer l.mutex.RUnlock()

	workersView := make(map[string]ui.WorkerStatusView)
	for id, worker := range l.Workers {
		workersView[id] = ui.WorkerStatusView{
			WorkerID:   id,
			Address:    worker.address,
			TotalSlots: worker.capacity,
			FreeSlots:  worker.freeSlots,
		}
	}

	// Get source reader status
	var sourceReaderStatus *sources.SourceReaderStatus
	if l.SourceReader != nil {
		status := l.SourceReader.GetStatus()
		sourceReaderStatus = &status
	}

	// Convert topology to UI types
	topology := make(map[int]*ui.StageMetadata)
	for stageID, stage := range l.Stages {
		topology[stageID] = &ui.StageMetadata{
			ExeName:  stage.ExeName,
			Args:     stage.Args,
			NumTasks: stage.NumTasks,
			Tasks:    make(map[int]*ui.TaskMetadata),
		}
		for taskID, task := range stage.Tasks {
			// Convert string outputs to TaskEndpoint format for UI
			var taskEndpoints []*pb.TaskEndpoint
			for _, output := range task.Outputs {
				taskEndpoints = append(taskEndpoints, &pb.TaskEndpoint{
					StreamId: output,
					Address:  "", // Will be filled in by worker
				})
			}
			topology[stageID].Tasks[taskID] = &ui.TaskMetadata{
				ID:             task.ID,
				AssignedWorker: task.AssignedWorker,
				State:          task.State,
				Outputs:        taskEndpoints,
			}
		}
	}

	status := &ui.DashboardStatus{
		Workers:      workersView,
		Topology:     topology,
		SourceReader: sourceReaderStatus,
	}

	return status, nil
}

// WaitForAllTasksReady waits for all tasks to be ready for data
// Returns nil when all tasks are ready, or an error if timeout occurs
func (l *LeaderNode) WaitForAllTasksReady() error {
	logging.GetLogger().Info("Waiting for all tasks to be ready for data")

	totalTasks := l.NumStages * l.TasksPerStage
	readyTasks := make(map[string]bool)

	// Poll task states from workers
	timeout := time.After(30 * time.Second)

	for {
		select {
		case <-timeout:
			return fmt.Errorf("timeout waiting for %d/%d tasks to be ready",
				len(readyTasks), totalTasks)

		default:
		}

		// Check readiness of all tasks
		for stage := 0; stage < l.NumStages; stage++ {
			for taskIndex := 0; taskIndex < l.Stages[stage].NumTasks; taskIndex++ {
				task := l.Stages[stage].Tasks[taskIndex]

				if task.AssignedWorker == "" {
					continue
				}

				// Get task status from worker
				worker := l.Workers[task.AssignedWorker]
				if worker == nil {
					continue
				}

				resp, err := l.GetWorkerTaskStatus(context.Background(), worker.id, task.ID)
				if err != nil {
					logging.GetLogger().Error("Failed to get status for task",
						zap.String("task_id", task.ID),
						zap.Error(err))
					continue
				}

				// Check if task is ready for data (RUNNING status means READY_FOR_DATA)
				if resp.Task.Status == pb.TaskStatus_RUNNING {
					readyTasks[task.ID] = true
				}
			}
		}

		if len(readyTasks) == totalTasks {
			logging.GetLogger().Info("All tasks are ready for data",
				zap.Int("total_tasks", totalTasks))
			return nil
		}

		logging.GetLogger().Debug("Waiting for tasks to be ready",
			zap.Int("ready_tasks", len(readyTasks)),
			zap.Int("total_tasks", totalTasks))
		time.Sleep(500 * time.Millisecond)
	}
}

// AssignAndStartAllTasks synchronously assigns and starts all tasks in the job
// Returns only when all tasks are successfully started
func (l *LeaderNode) AssignAndStartAllTasks() error {
	logging.GetLogger().Info("Starting synchronous task assignment",
		zap.Int("stages", l.NumStages),
		zap.Int("tasks_per_stage", l.TasksPerStage))

	// Wait for at least one worker to be available
	if len(l.Workers) == 0 {
		logging.GetLogger().Info("Waiting for workers to register before starting tasks")
		timeout := time.After(30 * time.Second)
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-timeout:
				return fmt.Errorf("timeout waiting for workers to register")
			case <-ticker.C:
				l.mutex.RLock()
				workerCount := len(l.Workers)
				l.mutex.RUnlock()
				if workerCount > 0 {
					logging.GetLogger().Info("Workers available, proceeding with task assignment",
						zap.Int("worker_count", workerCount))
					break
				}
			}
		}
	}

	// Track which workers have been assigned tasks
	assignedWorkers := make(map[string]int)
	successfulTasks := 0
	totalTasks := l.NumStages * l.TasksPerStage

	// Step 1: Assign workers to all tasks in all stages
	for stage := 0; stage < l.NumStages; stage++ {
		stageMetadata := l.Stages[stage]
		for taskIndex := 0; taskIndex < stageMetadata.NumTasks; taskIndex++ {
			task := stageMetadata.Tasks[taskIndex]
			worker := l.selectWorker(stage, taskIndex)
			if worker == nil {
				return fmt.Errorf("no workers available for task %s", task.ID)
			}
			task.AssignedWorker = worker.id
			task.State = "ASSIGNED"
			assignedWorkers[worker.id]++
		}
	}

	// Step 2: Set up input/output endpoints for all tasks (now all AssignedWorker are set)
	for stage := 0; stage < l.NumStages; stage++ {
		stageMetadata := l.Stages[stage]
		for taskIndex := 0; taskIndex < stageMetadata.NumTasks; taskIndex++ {
			task := stageMetadata.Tasks[taskIndex]
			worker := l.Workers[task.AssignedWorker]
			l.setupTaskEndpoints(stage, taskIndex, task, worker)
		}
	}

	// Step 3: Start all tasks synchronously
	for stage := 0; stage < l.NumStages; stage++ {
		stageMetadata := l.Stages[stage]
		for taskIndex := 0; taskIndex < stageMetadata.NumTasks; taskIndex++ {
			task := stageMetadata.Tasks[taskIndex]
			if err := l.StartTaskSync(task, stageMetadata); err != nil {
				return fmt.Errorf("failed to start task %s: %v", task.ID, err)
			}
			successfulTasks++
			logging.GetLogger().Info("Successfully started task",
				zap.String("task_id", task.ID),
				zap.Int("successful_tasks", successfulTasks),
				zap.Int("total_tasks", totalTasks))
		}
	}

	logging.GetLogger().Info("All tasks started successfully",
		zap.Int("successful_tasks", successfulTasks),
		zap.Any("assigned_workers", assignedWorkers))
	return nil
}

// StartTaskSync synchronously starts a task on its assigned worker and waits for completion
func (l *LeaderNode) StartTaskSync(task *TaskMetadata, stage *StageMetadata) error {
	l.mutex.RLock()
	worker := l.Workers[task.AssignedWorker]
	l.mutex.RUnlock()

	if worker == nil {
		return fmt.Errorf("cannot start task %s: worker %s not found", task.ID, task.AssignedWorker)
	}

	// Determine operator type based on stage characteristics
	operatorType := l.getOperatorTypeForStage(stage)

	// Parse stage number from task ID to determine if this is a final stage task
	var outputFile string
	parts := strings.Split(task.ID, ":")
	if len(parts) >= 3 {
		if stageNum, err := strconv.Atoi(parts[1]); err == nil {
			// If this is the final stage, set output_file to the job's hydfs destination
			if stageNum == l.NumStages-1 {
				outputFile = l.HydfsDest
			}
		}
	}

	// Convert string outputs to TaskEndpoint format for TaskConfig
	// Build task ID to worker address mapping
	taskIDToAddress := make(map[string]string)
	for _, stage := range l.Stages {
		for _, taskMeta := range stage.Tasks {
			if taskMeta.AssignedWorker != "" {
				if worker, exists := l.Workers[taskMeta.AssignedWorker]; exists {
					taskIDToAddress[taskMeta.ID] = worker.address
					logging.GetLogger().Debug("Mapped task to address",
						zap.String("task_id", taskMeta.ID),
						zap.String("worker_id", taskMeta.AssignedWorker),
						zap.String("address", worker.address))
				} else {
					logging.GetLogger().Warn("Worker not found for task",
						zap.String("task_id", taskMeta.ID),
						zap.String("worker_id", taskMeta.AssignedWorker))
				}
			} else {
				logging.GetLogger().Warn("Task not assigned to worker",
					zap.String("task_id", taskMeta.ID))
			}
		}
	}

	var taskEndpoints []*pb.TaskEndpoint
	for _, output := range task.Outputs {
		address := taskIDToAddress[output]
		taskEndpoints = append(taskEndpoints, &pb.TaskEndpoint{
			StreamId: output,
			Address:  address,
		})
	}
	taskConfig := &pb.TaskConfig{
		TaskId:           task.ID,
		OperatorType:     operatorType,
		ExePath:          stage.ExeName,
		ExeArgs:          stage.Args,
		Outputs:          taskEndpoints, // Convert to TaskEndpoint format
		OutputFile:       outputFile,
		AutoscaleEnabled: l.AutoscaleEnabled,
		ExactlyOnce:      l.ExactlyOnce,
	}

	logging.GetLogger().Info("Starting task on worker",
		zap.String("task_id", task.ID),
		zap.String("worker_id", worker.id),
		zap.String("operator_type", operatorType),
		zap.String("exe_path", stage.ExeName),
		zap.Strings("exe_args", stage.Args))

	// Start the task on the worker synchronously
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := worker.client.StartTask(ctx, taskConfig)
	if err != nil {
		task.State = "FAILED"
		return fmt.Errorf("failed to start task %s on worker %s: %v", task.ID, worker.id, err)
	}

	// Handle the new synchronous response
	if !resp.Success {
		task.State = "FAILED"
		return fmt.Errorf("task %s failed to start on worker %s: %s", task.ID, worker.id, resp.Error)
	}

	// Task started successfully
	task.State = "RUNNING"
	task.PID = int(resp.Pid)

	// Store the log file path returned by the worker
	if resp.LogFile != "" {
		task.LogFile = resp.LogFile
		logging.GetLogger().With(zap.String("component", "leader")).Info("Stored log file path for task",
			zap.String("task_id", task.ID),
			zap.String("log_file", task.LogFile))
	}

	logging.GetLogger().With(zap.String("component", "leader")).Info("Task started successfully",
		zap.String("task_id", task.ID),
		zap.String("worker_id", worker.id),
		zap.Int("pid", task.PID))

	return nil
}

// HandleWorkerFailureReport handles failure reports from workers (event-driven)
func (l *LeaderNode) HandleWorkerFailureReport(ctx context.Context, report *pb.WorkerFailureReport) (*pb.WorkerFailureReportResponse, error) {
	logging.GetLogger().With(zap.String("component", "leader")).Info("Received worker failure report",
		zap.String("worker_id", report.WorkerId),
		zap.String("task_id", report.TaskId),
		zap.String("reason", report.Reason),
		zap.Int32("pid", report.Pid))

	// Update task state to FAILED
	l.mutex.Lock()
	var task *TaskMetadata
	var stage *StageMetadata
	for _, s := range l.Stages {
		for _, t := range s.Tasks {
			if t.ID == report.TaskId {
				task = t
				stage = s
				break
			}
		}
		if task != nil {
			break
		}
	}
	l.mutex.Unlock()

	if task == nil {
		logging.GetLogger().With(zap.String("component", "leader")).Error("Task not found for failure report",
			zap.String("task_id", report.TaskId))
		return &pb.WorkerFailureReportResponse{
			Success: false,
			Message: fmt.Sprintf("Task %s not found", report.TaskId),
		}, nil
	}

	// Update task metadata with failure details
	task.State = "FAILED"
	task.FailureReason = report.Reason
	task.FailureTime = report.Timestamp

	// Log failure to console
	l.logTaskFailure(report.TaskId, report.Reason)

	// Trigger rescheduling on new worker - SYNCHRONOUS
	l.rescheduleFailedTask(task, stage)

	return &pb.WorkerFailureReportResponse{
		Success: true,
		Message: "Failure report processed successfully",
	}, nil
}

// logTaskFailure logs task failures to console with timestamp and details
func (l *LeaderNode) logTaskFailure(taskID, reason string) {
	now := time.Now()
	logging.GetLogger().With(zap.String("component", "leader")).Error("TASK FAILED",
		zap.String("task_id", taskID),
		zap.String("reason", reason),
		zap.Time("time", now))
	fmt.Printf("[%s] TASK FAILED: %s - %s\n", now.Format(time.RFC3339), taskID, reason)
}

// cleanupFailedTaskState cleans up state from the failed task on the original worker
func (l *LeaderNode) cleanupFailedTaskState(task *TaskMetadata, stage *StageMetadata) {
	if task.AssignedWorker == "" {
		return
	}

	// Find the worker that was running the failed task
	worker := l.Workers[task.AssignedWorker]
	if worker == nil {
		logging.GetLogger().With(zap.String("component", "leader")).Warn("Worker not found for failed task cleanup",
			zap.String("task_id", task.ID),
			zap.String("worker_id", task.AssignedWorker))
		return
	}

	// Stop the failed task on the original worker
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := l.StopWorkerTask(ctx, worker.id, task.ID); err != nil {
		logging.GetLogger().With(zap.String("component", "leader")).Error("Failed to stop failed task on original worker",
			zap.String("task_id", task.ID),
			zap.String("worker_id", worker.id),
			zap.Error(err))
	} else {
		logging.GetLogger().With(zap.String("component", "leader")).Info("Stopped failed task on original worker",
			zap.String("task_id", task.ID),
			zap.String("worker_id", worker.id))
	}

	// Reset task state for rescheduling
	task.State = "IDLE"
	task.PID = 0
	task.AssignedWorker = ""
	logging.GetLogger().With(zap.String("component", "leader")).Info("Cleaned up failed task state",
		zap.String("task_id", task.ID))
}

// findUpstreamTasks identifies all tasks that send data to the target task
func (l *LeaderNode) findUpstreamTasks(targetTaskID string) []UpstreamTaskInfo {
	var upstreamTasks []UpstreamTaskInfo

	// Search through all stages to find tasks that have targetTaskID in their Outputs
	for _, stage := range l.Stages {
		for _, task := range stage.Tasks {
			// Check if this task sends data to the target task
			for _, output := range task.Outputs {
				if output == targetTaskID {
					// This task is an upstream task
					upstreamTasks = append(upstreamTasks, UpstreamTaskInfo{
						TaskID:     task.ID,
						WorkerID:   task.AssignedWorker,
						WorkerAddr: l.Workers[task.AssignedWorker].address,
					})
					break // Found it, no need to check other outputs
				}
			}
		}
	}

	logging.GetLogger().With(zap.String("component", "leader")).Info("Found upstream tasks",
		zap.String("target_task_id", targetTaskID),
		zap.Int("upstream_count", len(upstreamTasks)))

	return upstreamTasks
}

// UpstreamTaskInfo represents information about an upstream task
type UpstreamTaskInfo struct {
	TaskID     string
	WorkerID   string
	WorkerAddr string
}

// updateTaskRoutesOnWorker directly calls SetRoutes on a specific worker for a specific task
func (l *LeaderNode) updateTaskRoutesOnWorker(workerID string, taskID string, newRoutes []collectors.Route) {
	worker := l.Workers[workerID]
	if worker == nil {
		logging.GetLogger().With(zap.String("component", "leader")).Error("Worker not found for route update",
			zap.String("worker_id", workerID),
			zap.String("task_id", taskID))
		return
	}

	// Convert routes to task mappings for UpdateTaskMapping RPC
	taskMappings := make(map[string]string)
	for _, route := range newRoutes {
		taskMappings[route.TaskID] = route.Address
	}

	req := &pb.UpdateTaskMappingRequest{
		TaskMappings: taskMappings,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := worker.client.UpdateTaskMapping(ctx, req)
	if err != nil {
		logging.GetLogger().With(zap.String("component", "leader")).Error("Failed to update routes on worker",
			zap.String("worker_id", workerID),
			zap.String("task_id", taskID),
			zap.Error(err))
	} else {
		logging.GetLogger().With(zap.String("component", "leader")).Info("Updated routes on worker",
			zap.String("worker_id", workerID),
			zap.String("task_id", taskID),
			zap.Int("route_count", len(newRoutes)))
	}
}

// updateUpstreamRoutesDirectly updates routes for all upstream tasks that send data to the rescheduled task
func (l *LeaderNode) updateUpstreamRoutesDirectly(taskID string, newWorkerAddress string) {
	// Find all upstream tasks that send data to this task
	upstreamTasks := l.findUpstreamTasks(taskID)

	// Log all upstream tasks found (regardless of count)
	if len(upstreamTasks) > 0 {
		var upstreamTaskIDs []string
		for _, upstreamTask := range upstreamTasks {
			upstreamTaskIDs = append(upstreamTaskIDs, upstreamTask.TaskID)
		}
		logging.GetLogger().With(zap.String("component", "leader")).Info("Found upstream tasks for rescheduled task",
			zap.String("task_id", taskID),
			zap.Strings("upstream_task_ids", upstreamTaskIDs))
	}

	// Update routes for regular upstream tasks
	for _, upstreamTask := range upstreamTasks {
		// Get the current routes for this upstream task
		l.mutex.RLock()
		upstreamTaskMetadata, exists := l.Stages[0].Tasks[0] // We need to find the actual task metadata
		// Find the task in the topology
		for _, stage := range l.Stages {
			for _, task := range stage.Tasks {
				if task.ID == upstreamTask.TaskID {
					upstreamTaskMetadata = task
					break
				}
			}
		}
		l.mutex.RUnlock()

		if !exists {
			logging.GetLogger().With(zap.String("component", "leader")).Error("Upstream task not found in topology",
				zap.String("upstream_task_id", upstreamTask.TaskID))
			continue
		}

		// Create new routes with updated address for the rescheduled task
		newRoutes := make([]collectors.Route, len(upstreamTaskMetadata.Outputs))
		for i, outputTaskID := range upstreamTaskMetadata.Outputs {
			route := collectors.Route{
				TaskID:  outputTaskID,
				Address: newWorkerAddress, // Update address for the rescheduled task
			}
			// If this is not the rescheduled task, get the original address
			if outputTaskID != taskID {
				// Find the original worker address for this task
				for _, stage := range l.Stages {
					for _, task := range stage.Tasks {
						if task.ID == outputTaskID {
							route.Address = task.AssignedWorker
							break
						}
					}
				}
			}
			newRoutes[i] = route
		}

		// Update routes on the worker running this upstream task
		l.updateTaskRoutesOnWorker(upstreamTask.WorkerID, upstreamTask.TaskID, newRoutes)
	}

	// Check if this is a stage 0 task and update source task routes
	if l.isStage0Task(taskID) {
		logging.GetLogger().With(zap.String("component", "leader")).Info("Updating source task routes for rescheduled stage 0 task",
			zap.String("task_id", taskID),
			zap.String("new_worker_address", newWorkerAddress))
		l.updateSourceTaskRoutes(taskID, newWorkerAddress)
	}
}

// isStage0Task checks if a task is in stage 0
func (l *LeaderNode) isStage0Task(taskID string) bool {
	// Extract stage index from task ID (format: jobID:stageIndex:taskIndex)
	parts := strings.Split(taskID, ":")
	if len(parts) < 2 {
		return false
	}

	stageIndex, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}

	return stageIndex == 0
}

// updateSourceTaskRoutes updates the routes for the source task to point to the new worker address
func (l *LeaderNode) updateSourceTaskRoutes(rescheduledTaskID string, newWorkerAddress string) {
	l.SourceReaderLock.RLock()
	defer l.SourceReaderLock.RUnlock()

	if l.SourceReader == nil {
		logging.GetLogger().With(zap.String("component", "leader")).Warn("Source reader not found, cannot update routes",
			zap.String("rescheduled_task_id", rescheduledTaskID))
		return
	}

	// Get current routes from source task
	currentRoutes := l.SourceReader.TaskProcessor.GetRoutes()

	// Create new routes with updated address for the rescheduled task
	newRoutes := make([]collectors.Route, len(currentRoutes))
	for i, route := range currentRoutes {
		if route.TaskID == rescheduledTaskID {
			// Update address for the rescheduled task
			newRoutes[i] = collectors.Route{
				TaskID:  route.TaskID,
				Address: newWorkerAddress,
			}
		} else {
			// Keep original route
			newRoutes[i] = route
		}
	}

	// Update routes on the source task
	l.SourceReader.TaskProcessor.SetRoutes(newRoutes)

	logging.GetLogger().With(zap.String("component", "leader")).Info("Updated source task routes",
		zap.String("rescheduled_task_id", rescheduledTaskID),
		zap.String("new_worker_address", newWorkerAddress),
		zap.Int("route_count", len(newRoutes)))
}

// StartAutoscalingMonitor starts the background autoscaling goroutine
func (l *LeaderNode) StartAutoscalingMonitor() {
	if l.autoscalingActive {
		return
	}

	l.autoscalingActive = true
	logging.GetLogger().Info("Starting autoscaling monitor",
		zap.Int32("low_watermark", l.LowWatermark),
		zap.Int32("high_watermark", l.HighWatermark))

	ticker := time.NewTicker(5 * time.Second) // Check every 5 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if l.AutoscaleEnabled {
				l.performAutoscalingCheck()
			}
		}
	}
}

// performAutoscalingCheck checks all stages for watermark crossings
func (l *LeaderNode) performAutoscalingCheck() {
	l.FlowRateMutex.RLock()
	stageAverages := make(map[int]float64)
	for k, v := range l.StageAverages {
		stageAverages[k] = v
	}
	l.FlowRateMutex.RUnlock()

	logging.GetLogger().Info("Checking stages for scaling opportunities",
		zap.Int("stage_count", len(stageAverages)))

	for stageID, avgRate := range stageAverages {
		l.checkStageForScaling(stageID, avgRate)
	}
}

// checkStageForScaling determines if a stage needs scaling
func (l *LeaderNode) checkStageForScaling(stageID int, avgRate float64) {
	l.mutex.RLock()
	stage := l.Stages[stageID]
	currentTasks := stage.NumTasks
	l.mutex.RUnlock()

	if currentTasks == 0 {
		return
	}

	// Calculate per-task rate
	perTaskRate := avgRate / float64(currentTasks)

	logging.GetLogger().Debug("Checking stage for scaling",
		zap.Int("stage_id", stageID),
		zap.Float64("avg_rate", avgRate),
		zap.Int("current_tasks", currentTasks),
		zap.Float64("per_task_rate", perTaskRate),
		zap.Int32("low_watermark", l.LowWatermark),
		zap.Int32("high_watermark", l.HighWatermark))

	// Check high watermark (scale up)
	if perTaskRate > float64(l.HighWatermark) {
		logging.GetLogger().Warn("Stage crossing HIGH watermark - scaling up",
			zap.Int("stage_id", stageID))
		l.scaleUpStage(stageID)
	} else if perTaskRate < float64(l.LowWatermark) && currentTasks > 1 {
		// Check low watermark (scale down)
		logging.GetLogger().Warn("Stage crossing LOW watermark - scaling down",
			zap.Int("stage_id", stageID))
		l.scaleDownStage(stageID)
	}
}

// scaleUpStage adds one task to a stage
func (l *LeaderNode) scaleUpStage(stageID int) {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	stage := l.Stages[stageID]
	newTaskIndex := stage.NumTasks

	// Generate unique task ID
	taskID := fmt.Sprintf("stage-%d-task-%d", stageID, newTaskIndex)

	// Create new task metadata
	newTask := &TaskMetadata{
		ID:    taskID,
		State: "IDLE",
	}

	// Set up endpoints for the new task
	l.setupTaskEndpoints(stageID, newTaskIndex, newTask, nil) // worker assigned below

	// Add task to stage
	stage.Tasks[newTaskIndex] = newTask
	stage.NumTasks++

	// Select worker and assign task
	worker := l.selectWorker(stageID, newTaskIndex)
	if worker == nil {
		logging.GetLogger().Error("No available worker for new task",
			zap.String("task_id", taskID))
		return
	}

	newTask.AssignedWorker = worker.id

	logging.GetLogger().Info("Created new task on worker",
		zap.String("task_id", taskID),
		zap.String("worker_id", worker.id))

	// Start the task asynchronously
	go l.StartTask(newTask, stage)
}

/*
broadcastTaskMappingUpdate sends downstream task routes to each worker.
Each worker receives routes only for tasks in the next stage (downstream stage).
*/
func (l *LeaderNode) broadcastTaskMappingUpdate() {
	l.mutex.RLock()
	defer l.mutex.RUnlock()

	logging.GetLogger().With(zap.String("component", "leader")).Info("Broadcasting task mapping update with downstream-only routing")

	// For each worker, determine which downstream task routes to send
	for _, worker := range l.Workers {
		// Get all tasks running on this worker
		tasksOnWorker := make(map[string]*TaskMetadata)
		for _, stage := range l.Stages {
			for _, task := range stage.Tasks {
				if task.AssignedWorker == worker.id {
					tasksOnWorker[task.ID] = task
				}
			}
		}

		if len(tasksOnWorker) == 0 {
			logging.GetLogger().With(zap.String("component", "leader")).Debug("Worker has no tasks, skipping mapping update",
				zap.String("worker_id", worker.id))
			continue
		}

		// Collect downstream task routes for this worker
		taskMappings := make(map[string]string)
		downstreamStages := make(map[int]bool)

		for _, task := range tasksOnWorker {
			// Extract stage index from task ID (format: jobID:stageIndex:taskIndex)
			parts := strings.Split(task.ID, ":")
			if len(parts) < 3 {
				continue
			}

			stageIndex, err := strconv.Atoi(parts[1])
			if err != nil {
				continue
			}

			// Mark the next stage as needing to be included
			if stageIndex < l.NumStages-1 {
				downstreamStages[stageIndex+1] = true
			}
		}

		// Collect all task routes from downstream stages
		for downstreamStageIndex := range downstreamStages {
			downstreamStage := l.Stages[downstreamStageIndex]
			for _, task := range downstreamStage.Tasks {
				if task.AssignedWorker != "" {
					downstreamWorker := l.Workers[task.AssignedWorker]
					if downstreamWorker != nil {
						taskMappings[task.ID] = downstreamWorker.address
					}
				}
			}
		}

		// Log the task mapping being sent to this worker
		var mappingSummary []string
		for taskID, address := range taskMappings {
			if address == "" {
				logging.GetLogger().With(zap.String("component", "leader")).Error("EMPTY ADDRESS DETECTED in worker-specific task mapping",
					zap.String("worker_id", worker.id),
					zap.String("task_id", taskID),
					zap.String("address", address))
			}
			mappingSummary = append(mappingSummary, fmt.Sprintf("%s->%s", taskID, address))
		}

		logging.GetLogger().With(zap.String("component", "leader")).Info("Sending task mapping to worker",
			zap.String("worker_id", worker.id),
			zap.Int("mapping_count", len(taskMappings)),
			zap.Strings("task_mappings", mappingSummary),
			zap.Int("downstream_stages", len(downstreamStages)))

		// Send the mapping to this specific worker
		req := &pb.UpdateTaskMappingRequest{
			TaskMappings: taskMappings,
		}

		go func(w *WorkerInfo) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := w.client.UpdateTaskMapping(ctx, req)
			if err != nil {
				logging.GetLogger().Error("Failed to update task mapping on worker",
					zap.String("worker_id", w.id),
					zap.Error(err))
			} else {
				logging.GetLogger().Info("Updated task mapping on worker",
					zap.String("worker_id", w.id))
			}
		}(worker)
	}
}

// scaleDownStage removes one task from a stage
func (l *LeaderNode) scaleDownStage(stageID int) {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	stage := l.Stages[stageID]

	// Find a task to remove (preferably one that's running)
	taskToRemove := -1
	for i := stage.NumTasks - 1; i >= 0; i-- {
		task := stage.Tasks[i]
		if task.State == "RUNNING" {
			taskToRemove = i
			break
		}
	}

	// If no running task found, remove the last task
	if taskToRemove == -1 {
		taskToRemove = stage.NumTasks - 1
	}

	if taskToRemove == -1 {
		return
	}

	task := stage.Tasks[taskToRemove]
	taskID := task.ID
	workerID := task.AssignedWorker

	logging.GetLogger().Info("Removing task from worker",
		zap.String("task_id", taskID),
		zap.String("worker_id", workerID))

	// Stop the task
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if workerID != "" {
			if err := l.StopWorkerTask(ctx, workerID, taskID); err != nil {
				logging.GetLogger().Error("Failed to stop task",
					zap.String("task_id", taskID),
					zap.Error(err))
			}
		}
	}()

	// Remove task from stage
	delete(stage.Tasks, taskToRemove)
	stage.NumTasks--

	logging.GetLogger().Info("Successfully removed task",
		zap.String("task_id", taskID),
		zap.Int("stage_id", stageID),
		zap.Int("remaining_tasks", stage.NumTasks))
}

// startFailureHandlingRoutine starts the background failure handling goroutine
func (l *LeaderNode) startFailureHandlingRoutine() {
	logging.GetLogger().With(zap.String("component", "leader")).Info("Starting failure handling routine")

	ticker := time.NewTicker(2 * time.Second) // Check every 2 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			l.HandleFailures()
		case <-l.stop:
			logging.GetLogger().With(zap.String("component", "leader")).Info("Stopping failure handling routine")
			return
		}
	}
}

// StartStatusPollingRoutine starts the periodic worker status polling goroutine
// This replaces the heartbeat mechanism - leader polls workers instead of workers pushing status
func (l *LeaderNode) StartStatusPollingRoutine() {
	logging.GetLogger().With(zap.String("component", "leader")).Info("Starting status polling routine")

	ticker := time.NewTicker(5 * time.Second) // Poll every 5 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			l.pollAllWorkersStatus()
		case <-l.stop:
			logging.GetLogger().With(zap.String("component", "leader")).Info("Stopping status polling routine")
			return
		}
	}
}

// pollAllWorkersStatus polls all registered workers for their current status
func (l *LeaderNode) pollAllWorkersStatus() {
	l.mutex.RLock()
	workers := make([]*WorkerInfo, 0, len(l.Workers))
	for _, worker := range l.Workers {
		workers = append(workers, worker)
	}
	l.mutex.RUnlock()

	if len(workers) == 0 {
		return
	}

	// Poll each worker concurrently
	type workerStatusResult struct {
		workerID string
		status   *pb.ListTasksResponse
		error    error
	}

	resultChan := make(chan workerStatusResult, len(workers))

	for _, worker := range workers {
		go func(w *WorkerInfo) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			req := &pb.ListTasksRequest{}

			resp, err := w.client.ListTasks(ctx, req)
			resultChan <- workerStatusResult{
				workerID: w.id,
				status:   resp,
				error:    err,
			}
		}(worker)
	}

	// Collect results
	for i := 0; i < len(workers); i++ {
		result := <-resultChan

		if result.error != nil {
			logging.GetLogger().With(zap.String("component", "leader")).Warn("Failed to get worker status",
				zap.String("worker_id", result.workerID),
				zap.Error(result.error))
			continue
		}

		if result.status == nil {
			logging.GetLogger().With(zap.String("component", "leader")).Warn("Received nil status from worker",
				zap.String("worker_id", result.workerID))
			continue
		}

		// Update leader's view of worker status
		l.updateWorkerStatusFromPoll(result.workerID, result.status)
	}
}

// updateWorkerStatusFromPoll updates the leader's internal state based on polled worker status
func (l *LeaderNode) updateWorkerStatusFromPoll(workerID string, status *pb.ListTasksResponse) {
	l.mutex.Lock()
	defer l.mutex.Unlock()

	// Update worker's task information based on polled status
	// This helps keep the leader's view in sync with actual worker state
	logging.GetLogger().With(zap.String("component", "leader")).Debug("Updated worker status from polling",
		zap.String("worker_id", workerID),
		zap.Int("task_count", len(status.Tasks)))

	// Update flow rate tracking with polled data - we'll get flow rates from the ReportFlowRate calls
	// rather than from the status polling, since that's the primary mechanism
}

// StartTaskWithRecovery starts a task on its assigned worker with recovery flag
func (l *LeaderNode) StartTaskWithRecovery(task *TaskMetadata, stage *StageMetadata) {
	l.mutex.RLock()
	worker := l.Workers[task.AssignedWorker]
	l.mutex.RUnlock()

	if worker == nil {
		logging.GetLogger().Error("Cannot start task: worker not found",
			zap.String("task_id", task.ID),
			zap.String("worker_address", task.AssignedWorker))
		return
	}

	// Determine operator type based on stage characteristics
	operatorType := l.getOperatorTypeForStage(stage)

	// Parse stage number from task ID to determine if this is a final stage task
	var outputFile string
	parts := strings.Split(task.ID, ":")
	if len(parts) >= 3 {
		if stageNum, err := strconv.Atoi(parts[1]); err == nil {
			// If this is the final stage, set output_file to the job's hydfs destination
			if stageNum == l.NumStages-1 {
				outputFile = l.HydfsDest
			}
		}
	}

	// Convert string outputs to TaskEndpoint format for TaskConfig
	// Build task ID to worker address mapping
	taskIDToAddress := make(map[string]string)
	for _, stage := range l.Stages {
		for _, taskMeta := range stage.Tasks {
			if taskMeta.AssignedWorker != "" {
				if worker, exists := l.Workers[taskMeta.AssignedWorker]; exists {
					taskIDToAddress[taskMeta.ID] = worker.address
					logging.GetLogger().Debug("Mapped task to address",
						zap.String("task_id", taskMeta.ID),
						zap.String("worker_id", taskMeta.AssignedWorker),
						zap.String("address", worker.address))
				} else {
					logging.GetLogger().Warn("Worker not found for task",
						zap.String("task_id", taskMeta.ID),
						zap.String("worker_id", taskMeta.AssignedWorker))
				}
			} else {
				logging.GetLogger().Warn("Task not assigned to worker",
					zap.String("task_id", taskMeta.ID))
			}
		}
	}

	var taskEndpoints []*pb.TaskEndpoint
	for _, output := range task.Outputs {
		address := taskIDToAddress[output]
		taskEndpoints = append(taskEndpoints, &pb.TaskEndpoint{
			StreamId: output,
			Address:  address,
		})
	}
	taskConfig := &pb.TaskConfig{
		TaskId:            task.ID,
		OperatorType:      operatorType,
		ExePath:           stage.ExeName,
		ExeArgs:           stage.Args,
		Outputs:           taskEndpoints, // Convert to TaskEndpoint format
		OutputFile:        outputFile,
		AutoscaleEnabled:  l.AutoscaleEnabled,
		ExactlyOnce:       l.ExactlyOnce,
		ReplayFromJournal: true, // NEW: Enable replay from journal
	}

	logging.GetLogger().Info("Starting task on worker with recovery",
		zap.String("task_id", task.ID),
		zap.String("worker_id", worker.id),
		zap.String("operator_type", operatorType),
		zap.String("exe_path", stage.ExeName),
		zap.Strings("exe_args", stage.Args))

	// Start the task on the worker synchronously
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := worker.client.StartTask(ctx, taskConfig)
	if err != nil {
		task.State = "FAILED"
		return
	}

	// Handle the new synchronous response
	if !resp.Success {
		task.State = "FAILED"
		return
	}

	// Task started successfully
	task.State = "RUNNING"
	task.PID = int(resp.Pid)

	// Store the log file path returned by the worker
	if resp.LogFile != "" {
		task.LogFile = resp.LogFile
		logging.GetLogger().With(zap.String("component", "leader")).Info("Stored log file path for task",
			zap.String("task_id", task.ID),
			zap.String("log_file", task.LogFile))
	}

	logging.GetLogger().With(zap.String("component", "leader")).Info("Task started successfully with recovery",
		zap.String("task_id", task.ID),
		zap.String("worker_id", worker.id),
		zap.Int("pid", task.PID))
}

// Enhanced SubmitJob to include source reader creation and task assignment
