package ui

import (
	"context"
	"mp4/internal/common/sources"
	"mp4/internal/pb"
)

// LeaderService defines the interface for leader functionality that the UI needs
type LeaderService interface {
	// Status and monitoring
	GetStatus(ctx context.Context) (*DashboardStatus, error)
	GetTaskStatus(ctx context.Context, req *pb.GetTaskStatusRequest) (*pb.GetTaskStatusResponse, error)
	GetWorkerTaskList(ctx context.Context, workerID string) (*pb.ListTasksResponse, error)
	GetWorkerTaskStatus(ctx context.Context, workerID string, taskID string) (*pb.WorkerGetTaskStatusResponse, error)

	// Job management
	SubmitJob(ctx context.Context, req *pb.JobConfig) (*pb.SubmitJobResponse, error)

	// Task management
	KillTask(ctx context.Context, req *pb.KillTaskRequest) (*pb.KillTaskResponse, error)
	StopWorkerTask(ctx context.Context, workerID string, taskID string) error

	// Source reader management
	CreateSourceReaderTask(sourcePath string) error
	StopSourceReader()
	GetSourceReaderStatus() *sources.SourceReaderStatus

	// Log management
	GetWorkerTaskLog(ctx context.Context, req *pb.TaskLogRequest) (*pb.TaskLogResponse, error)
	GetWorkerTaskLogTail(ctx context.Context, req *pb.TaskLogTailRequest) (*pb.TaskLogTailResponse, error)
}

// ManualTaskSinkInterface defines the interface for manual task data handling
type ManualTaskSinkInterface interface {
	GetData(taskID string) []byte
	RegisterManualTask(taskID string, inputs []*pb.TaskEndpoint, outputs []*pb.TaskEndpoint)
	SetTaskWorker(taskID string, workerID string)
	GetTaskRoute(taskID string) *ManualTaskRoute
	ClearTask(taskID string)
}

// ManualTaskRoute represents routing information for manual tasks
type ManualTaskRoute struct {
	TaskID   string
	Inputs   []*pb.TaskEndpoint
	Outputs  []*pb.TaskEndpoint
	WorkerID string
}

// ManualTaskInfo represents routing information for manual tasks (internal type)
type ManualTaskInfo struct {
	TaskID   string
	Inputs   []*pb.TaskEndpoint
	Outputs  []*pb.TaskEndpoint
	WorkerID string
}

// DashboardStatus represents the complete dashboard status
type DashboardStatus struct {
	Workers      map[string]WorkerStatusView `json:"workers"`
	Topology     map[int]*StageMetadata      `json:"topology"`
	SourceReader *sources.SourceReaderStatus `json:"source_reader,omitempty"`
}

// WorkerStatusView represents worker status for the dashboard
type WorkerStatusView struct {
	WorkerID   string `json:"worker_id"`
	Address    string `json:"address"`
	TotalSlots int    `json:"total_slots"`
	FreeSlots  int    `json:"free_slots"`
}

// StageMetadata represents stage configuration (copied from leader package)
type StageMetadata struct {
	ExeName  string                `json:"exe_name"`
	Args     []string              `json:"args"`
	NumTasks int                   `json:"num_tasks"`
	Tasks    map[int]*TaskMetadata `json:"tasks"`
}

// TaskMetadata represents task configuration (copied from leader package)
type TaskMetadata struct {
	ID             string             `json:"id"`
	AssignedWorker string             `json:"assigned_worker"`
	State          string             `json:"state"`
	Inputs         []*pb.TaskEndpoint `json:"inputs"`
	Outputs        []*pb.TaskEndpoint `json:"outputs"`
}
