package ui

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"mp4/internal/pb"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// DashboardServer handles HTTP requests for the dashboard
type DashboardServer struct {
	leaderService LeaderService
}

// NewDashboardServer creates a new dashboard server
func NewDashboardServer(leaderService LeaderService) *DashboardServer {
	return &DashboardServer{
		leaderService: leaderService,
	}
}

// panicRecovery is a middleware that recovers from panics in HTTP handlers
func (ds *DashboardServer) panicRecovery(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				log.Printf("PANIC recovered in HTTP handler for %s %s: %v", r.Method, r.URL.Path, err)
				http.Error(w, "Internal server error", http.StatusInternalServerError)
			}
		}()
		next(w, r)
	}
}

// StartHttp starts the HTTP server for the dashboard
func (ds *DashboardServer) StartHttp(listenAddr string) {
	mux := http.NewServeMux()

	// This serves the HTML dashboard page
	mux.HandleFunc("/", ds.panicRecovery(ds.handleDashboard))

	// This serves the raw JSON data
	mux.HandleFunc("/api/status", ds.panicRecovery(ds.handleApiStatus))
	mux.HandleFunc("/api/workers/", ds.panicRecovery(ds.handleGetExecutables)) // Note the trailing slash

	// Job submission endpoints
	mux.HandleFunc("/api/jobs/submit", ds.panicRecovery(ds.handleJobSubmission))
	mux.HandleFunc("/api/tasks", ds.panicRecovery(ds.handleTaskList))
	mux.HandleFunc("/api/tasks/kill", ds.panicRecovery(ds.handleTaskKill))

	// Worker task management endpoints
	mux.HandleFunc("/api/workers/tasks", ds.panicRecovery(ds.handleWorkerTaskList))
	mux.HandleFunc("/api/workers/task/status", ds.panicRecovery(ds.handleWorkerTaskStatus))
	mux.HandleFunc("/api/workers/task/stop", ds.panicRecovery(ds.handleWorkerTaskStop))

	// Source reader control endpoints
	mux.HandleFunc("/api/source-reader", ds.panicRecovery(ds.handleSourceReaderControl))

	// Log viewing endpoints
	mux.HandleFunc("/api/logs/task/", ds.panicRecovery(ds.handleTaskLogRequest))

	// Start the server
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}
	log.Printf("Leader HTTP dashboard starting on http://%s%s", hostname, listenAddr)
	if err := http.ListenAndServe(listenAddr, mux); err != nil {
		log.Fatalf("HTTP server failed: %v", err)
	}
}

// HTTP Handlers
func (ds *DashboardServer) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(dashboardHTML))
}

// handleApiStatus is the JSON API endpoint.
func (ds *DashboardServer) handleApiStatus(w http.ResponseWriter, r *http.Request) {
	status, err := ds.leaderService.GetStatus(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

func (ds *DashboardServer) handleGetExecutables(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) < 4 {
		http.NotFound(w, r)
		return
	}
	workerID := parts[3]

	resp, err := ds.leaderService.GetWorkerTaskList(r.Context(), workerID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleJobSubmission handles job submission via web UI
func (ds *DashboardServer) handleJobSubmission(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		NumStages     int `json:"num_stages"`
		TasksPerStage int `json:"tasks_per_stage"`
		OpConfigs     []struct {
			ExePath string   `json:"exe_path"`
			ExeArgs []string `json:"exe_args"`
		} `json:"op_configs"`
		HydfsSource      string `json:"hydfs_source"`
		HydfsDest        string `json:"hydfs_dest"`
		ExactlyOnce      bool   `json:"exactly_once"`
		AutoscaleEnabled bool   `json:"autoscale_enabled"`
		InputRate        int    `json:"input_rate"`
		LowWatermark     int    `json:"low_watermark"`
		HighWatermark    int    `json:"high_watermark"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Validate input
	if req.NumStages <= 0 || req.TasksPerStage <= 0 {
		http.Error(w, "num_stages and tasks_per_stage must be positive", http.StatusBadRequest)
		return
	}

	if len(req.OpConfigs) != req.NumStages {
		http.Error(w, fmt.Sprintf("Number of op_configs (%d) must match num_stages (%d)", len(req.OpConfigs), req.NumStages), http.StatusBadRequest)
		return
	}

	// Convert to pb.JobConfig
	opConfigs := make([]*pb.OpConfig, len(req.OpConfigs))
	for i, opConfig := range req.OpConfigs {
		opConfigs[i] = &pb.OpConfig{
			ExePath: opConfig.ExePath,
			ExeArgs: opConfig.ExeArgs,
		}
	}

	jobConfig := &pb.JobConfig{
		NumStages:        int32(req.NumStages),
		TasksPerStage:    int32(req.TasksPerStage),
		OpConfigs:        opConfigs,
		HydfsSource:      req.HydfsSource,
		HydfsDest:        req.HydfsDest,
		ExactlyOnce:      req.ExactlyOnce,
		AutoscaleEnabled: req.AutoscaleEnabled,
		InputRate:        int32(req.InputRate),
		LowWatermark:     int32(req.LowWatermark),
		HighWatermark:    int32(req.HighWatermark),
	}

	// Submit the job
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := ds.leaderService.SubmitJob(ctx, jobConfig)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"status": "success",
		"job_id": resp.JobId,
	})
}

// handleTaskList handles task listing (equivalent to rainstorm list_tasks)
func (ds *DashboardServer) handleTaskList(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Get task status from existing GetTaskStatus method
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &pb.GetTaskStatusRequest{}
	resp, err := ds.leaderService.GetTaskStatus(ctx, req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Convert pb.TaskInfo to a more web-friendly format
	tasks := make([]map[string]interface{}, len(resp.Tasks))
	for i, task := range resp.Tasks {
		tasks[i] = map[string]interface{}{
			"task_id":   task.TaskId,
			"worker_id": task.WorkerId,
			"pid":       task.Pid,
			"op_exe":    task.OpExe,
			"log_file":  task.LogFile,
			"status":    task.Status.String(),
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"tasks":       tasks,
		"total_count": len(tasks),
	})
}

// handleTaskKill handles task killing (equivalent to rainstorm kill_task)
func (ds *DashboardServer) handleTaskKill(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Pid int32 `json:"pid"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Validate input
	if req.Pid <= 0 {
		http.Error(w, "pid is required and must be positive", http.StatusBadRequest)
		return
	}

	// Kill the task
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	killReq := &pb.KillTaskRequest{
		Pid: req.Pid,
	}

	resp, err := ds.leaderService.KillTask(ctx, killReq)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": resp.Success,
		"message": resp.Message,
	})
}

// handleSourceReaderControl handles source reader start/stop operations
func (ds *DashboardServer) handleSourceReaderControl(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "POST":
		// Start source reader
		var req struct {
			SourcePath string `json:"source_path"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if req.SourcePath == "" {
			http.Error(w, "source_path is required", http.StatusBadRequest)
			return
		}

		if err := ds.leaderService.CreateSourceReaderTask(req.SourcePath); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"status":      "started",
			"source_path": req.SourcePath,
		})

	case "DELETE":
		// Stop source reader
		ds.leaderService.StopSourceReader()

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "stopped"})

	case "GET":
		// Get source reader status
		status := ds.leaderService.GetSourceReaderStatus()

		w.Header().Set("Content-Type", "application/json")
		if status != nil {
			json.NewEncoder(w).Encode(status)
		} else {
			json.NewEncoder(w).Encode(map[string]string{"status": "not_running"})
		}

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleTaskLogRequest handles both log viewing and log tailing based on query parameters
func (ds *DashboardServer) handleTaskLogRequest(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) < 5 {
		http.NotFound(w, r)
		return
	}
	taskID := parts[4]

	// Parse query parameters
	query := r.URL.Query()
	follow := false
	offset := int64(0)
	limit := int32(0)
	lines := int32(100)

	if followStr := query.Get("follow"); followStr == "true" {
		follow = true
	}

	if offsetStr := query.Get("offset"); offsetStr != "" {
		if val, err := strconv.ParseInt(offsetStr, 10, 64); err == nil {
			offset = val
		}
	}

	if limitStr := query.Get("limit"); limitStr != "" {
		if val, err := strconv.ParseInt(limitStr, 10, 32); err == nil {
			limit = int32(val)
		}
	}

	if linesStr := query.Get("lines"); linesStr != "" {
		if val, err := strconv.ParseInt(linesStr, 10, 32); err == nil && val > 0 {
			lines = int32(val)
		}
	}

	// Handle streaming case
	if follow {
		ds.handleTaskLogStreaming(w, r, taskID, lines)
		return
	}

	// Handle non-streaming cases
	if limit > 0 || offset > 0 {
		// Handle log viewing with offset/limit
		ds.handleTaskLogViewInternal(w, r, taskID, offset, limit)
	} else {
		// Handle log tailing (default behavior when no offset/limit specified)
		ds.handleTaskLogTailInternal(w, r, taskID, lines)
	}
}

// handleTaskLogViewInternal handles viewing task logs with offset and limit
func (ds *DashboardServer) handleTaskLogViewInternal(w http.ResponseWriter, r *http.Request, taskID string, offset int64, limit int32) {
	// Create log request
	req := &pb.TaskLogRequest{
		TaskId: taskID,
		Offset: offset,
		Limit:  limit,
	}

	// Get log from worker
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := ds.leaderService.GetWorkerTaskLog(ctx, req)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to get task log: %v", err), http.StatusInternalServerError)
		return
	}

	if !resp.Success {
		http.Error(w, resp.Message, http.StatusNotFound)
		return
	}

	// Set appropriate headers for text content
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf("inline; filename=\"%s.log\"", taskID))

	// Write the log content
	fmt.Fprint(w, resp.LogContent)
}

// handleTaskLogTailInternal handles tailing task logs (last N lines)
func (ds *DashboardServer) handleTaskLogTailInternal(w http.ResponseWriter, r *http.Request, taskID string, lines int32) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Create log tail request
	req := &pb.TaskLogTailRequest{
		TaskId: taskID,
		Lines:  lines,
		Follow: false,
	}

	resp, err := ds.leaderService.GetWorkerTaskLogTail(ctx, req)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to get task log tail: %v", err), http.StatusInternalServerError)
		return
	}

	if !resp.Success {
		http.Error(w, resp.Message, http.StatusNotFound)
		return
	}

	// Set appropriate headers for text content
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf("inline; filename=\"%s.tail.log\"", taskID))

	// Write the log lines
	for _, line := range resp.LogLines {
		fmt.Fprintln(w, line)
	}
}

// handleTaskLogStreaming handles real-time log streaming
func (ds *DashboardServer) handleTaskLogStreaming(w http.ResponseWriter, r *http.Request, taskID string, lines int32) {
	// Set up server-sent events
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Create a stream context that can be cancelled
	streamCtx, cancel := context.WithCancel(context.Background())

	// Set up a channel to detect when client disconnects
	notifyClose := w.(http.CloseNotifier).CloseNotify()

	go func() {
		<-notifyClose
		cancel()
	}()

	// For now, we'll implement streaming directly via HTTP
	// In a real implementation, you would use the worker's StreamTaskLog gRPC method
	// log.Printf("[LogStream] Starting log stream for task %s", taskID)

	// Keep the connection alive
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-streamCtx.Done():
			// log.Printf("[LogStream] Stream cancelled for task %s", taskID)
			return
		case <-ticker.C:
			// Send a heartbeat to keep connection alive
			fmt.Fprint(w, ":\n\n")
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
	}
}

// handleWorkerTaskList handles getting the list of tasks running on a specific worker
func (ds *DashboardServer) handleWorkerTaskList(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Extract worker ID from query parameter
	workerID := r.URL.Query().Get("worker_id")
	if workerID == "" {
		http.Error(w, "worker_id parameter is required", http.StatusBadRequest)
		return
	}

	// log.Printf("[handleWorkerTaskList] Getting tasks for worker %s", workerID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := ds.leaderService.GetWorkerTaskList(ctx, workerID)
	if err != nil {
		// log.Printf("[handleWorkerTaskList] Failed to get tasks for worker %s: %v", workerID, err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Convert to web-friendly format
	tasks := make([]map[string]interface{}, len(resp.Tasks))
	for i, task := range resp.Tasks {
		tasks[i] = map[string]interface{}{
			"task_id":   task.TaskId,
			"worker_id": workerID, // We know this from the request
			"status":    task.Status.String(),
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"worker_id": workerID,
		"tasks":     tasks,
		"count":     len(tasks),
	})
}

// handleWorkerTaskStatus handles getting the status of a specific task on a worker
func (ds *DashboardServer) handleWorkerTaskStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Extract parameters from query
	workerID := r.URL.Query().Get("worker_id")
	taskID := r.URL.Query().Get("task_id")

	if workerID == "" {
		http.Error(w, "worker_id parameter is required", http.StatusBadRequest)
		return
	}

	if taskID == "" {
		http.Error(w, "task_id parameter is required", http.StatusBadRequest)
		return
	}

	// log.Printf("[handleWorkerTaskStatus] Getting status for task %s on worker %s", taskID, workerID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := ds.leaderService.GetWorkerTaskStatus(ctx, workerID, taskID)
	if err != nil {
		// log.Printf("[handleWorkerTaskStatus] Failed to get status for task %s on worker %s: %v", taskID, workerID, err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"task_id":   resp.Task.TaskId,
		"worker_id": workerID,
		"status":    resp.Task.Status.String(),
		"log_file":  resp.Task.LogFile,
	})
}

// handleWorkerTaskStop handles stopping a specific task on a worker
func (ds *DashboardServer) handleWorkerTaskStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		WorkerID string `json:"worker_id"`
		TaskID   string `json:"task_id"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Validate input
	if req.WorkerID == "" {
		http.Error(w, "worker_id is required", http.StatusBadRequest)
		return
	}

	if req.TaskID == "" {
		http.Error(w, "task_id is required", http.StatusBadRequest)
		return
	}

	// log.Printf("[handleWorkerTaskStop] Stopping task %s on worker %s", req.TaskID, req.WorkerID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := ds.leaderService.StopWorkerTask(ctx, req.WorkerID, req.TaskID)
	if err != nil {
		// log.Printf("[handleWorkerTaskStop] Failed to stop task %s on worker %s: %v", req.TaskID, req.WorkerID, err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success":   true,
		"message":   fmt.Sprintf("Task %s stopped successfully on worker %s", req.TaskID, req.WorkerID),
		"task_id":   req.TaskID,
		"worker_id": req.WorkerID,
	})
}
