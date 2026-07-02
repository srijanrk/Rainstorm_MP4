package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"mp4/internal/pb"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	defaultLeaderAddress = "localhost:9090"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	command := os.Args[1]

	switch command {
	case "submit":
		handleJobSubmission(os.Args[2:])
	case "list_tasks":
		handleListTasks()
	case "kill_task":
		handleKillTask(os.Args[2:])
	default:
		// Backward compatibility: assume job submission
		handleJobSubmission(os.Args[1:])
	}
}

func handleJobSubmission(args []string) {
	// Parse flags specific to the submit command
	fs := flag.NewFlagSet("submit", flag.ExitOnError)
	leaderAddr := fs.String("leader_addr", defaultLeaderAddress, "Address of the RainStorm leader")
	fs.Parse(args)

	// Get the actual args after flags
	actualArgs := fs.Args()

	if len(actualArgs) < 8 {
		printJobSubmissionUsage()
		log.Fatalf("Error: Not enough arguments provided to submit a job.")
	}

	// Use the new parser to parse the job configuration
	jobConfig, err := parseJobConfig(actualArgs)
	if err != nil {
		printJobSubmissionUsage()
		log.Fatalf("Error parsing job configuration: %v", err)
	}

	// Establish gRPC connection to the leader
	conn, err := grpc.Dial(*leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to leader: %v", err)
	}
	defer conn.Close()
	client := pb.NewLeaderServiceClient(conn)

	// Submit the job
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.SubmitJob(ctx, jobConfig)
	if err != nil {
		log.Fatalf("Failed to submit job to leader: %v", err)
	}

	log.Printf("Job submitted successfully. Job ID: %s", resp.JobId)
}

func handleListTasks() {
	leaderAddr := flag.String("leader_addr", defaultLeaderAddress, "Address of the RainStorm leader")
	flag.CommandLine.SetOutput(os.Stderr)
	flag.Parse()

	// Establish gRPC connection to the leader
	conn, err := grpc.Dial(*leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to leader: %v", err)
	}
	defer conn.Close()
	client := pb.NewLeaderServiceClient(conn)

	// Get task status from leader
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &pb.GetTaskStatusRequest{}
	resp, err := client.GetTaskStatus(ctx, req)
	if err != nil {
		log.Fatalf("Failed to get task status: %v", err)
	}

	// Print task details
	fmt.Println("TASK_ID\tVM\tPID\tOP_EXE\tLOG_FILE\tSTATUS\tDOWNSTREAM_TASKS")
	for _, task := range resp.Tasks {
		status := task.Status.String()
		downstream := "-"
		if len(task.DownstreamTaskIds) > 0 {
			downstream = strings.Join(task.DownstreamTaskIds, ",")
		}
		fmt.Printf("%s\t%s\t%d\t%s\t%s\t%s\t%s\n",
			task.TaskId, task.WorkerId, task.Pid, task.OpExe, task.LogFile, status, downstream)
	}

	if len(resp.Tasks) == 0 {
		fmt.Println("No tasks found")
	} else {
		fmt.Printf("Found %d tasks\n", len(resp.Tasks))
	}
}

func handleKillTask(args []string) {
	leaderAddr := flag.String("leader_addr", defaultLeaderAddress, "Address of the RainStorm leader")
	flag.CommandLine.SetOutput(os.Stderr)
	flag.Parse()

	if len(args) != 1 {
		printKillTaskUsage()
		log.Fatalf("Error: kill_task requires exactly 1 argument: PID")
	}

	pid, err := strconv.Atoi(args[0])
	if err != nil {
		log.Fatalf("Invalid PID: %v", err)
	}

	// Establish gRPC connection to the leader
	conn, err := grpc.Dial(*leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to leader: %v", err)
	}
	defer conn.Close()
	client := pb.NewLeaderServiceClient(conn)

	// Kill task via leader
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &pb.KillTaskRequest{
		Pid: int32(pid),
	}

	resp, err := client.KillTask(ctx, req)
	if err != nil {
		log.Fatalf("Failed to kill task: %v", err)
	}

	if resp.Success {
		fmt.Printf("Successfully killed task with PID %d\n", pid)
		fmt.Printf("Message: %s\n", resp.Message)
	} else {
		fmt.Printf("Failed to kill task with PID %d\n", pid)
		fmt.Printf("Error: %s\n", resp.Message)
	}
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `RainStorm Command Line Interface

Usage:
  rainstorm [command] [flags] [arguments...]

Commands:
  submit [flags] <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <hydfs_src_directory> <hydfs_dest_filename> <exactly_once> <autoscale_enabled> <input_rate> <low_watermark> <high_watermark>
    Submit a new streaming job to RainStorm.
    
  list_tasks [flags]
    List all currently running tasks with their details.
    
  kill_task [flags] <PID>
    Kill a specific task process by PID.

Flags:
  -leader_addr string
        Address of the RainStorm leader (default "%s")

Examples:
  # Submit a job with 2 stages, 3 tasks per stage
  rainstorm submit 2 3 operators/pattern_filter "pattern=error,case_sensitive=false" operators/text_replacer "pattern=error,replacement=warning" /input/file /output/result true false 100 80 120
  
  # List all running tasks
  rainstorm list_tasks
  
  # Kill a specific task
  rainstorm kill_task 12345

`, defaultLeaderAddress)
}

func printJobSubmissionUsage() {
	fmt.Fprintf(os.Stderr, `Usage: rainstorm submit [flags] <Nstages> <Ntasks_per_stage> <op1_exe> [op1_args...] [-- <op2_exe> [op2_args...] ...] <hydfs_src_directory> <hydfs_dest_filename> <exactly_once> <autoscale_enabled> <input_rate> <low_watermark> <high_watermark>

Arguments:
  Nstages              Number of processing stages
  Ntasks_per_stage     Number of tasks per stage (fixed at 3 for demo)
  op_exe               Executable for the stage
  op_args              Arguments for the stage executable
  --                   Delimiter to separate stages (required for multi-stage jobs)
  hydfs_src_directory  Source data directory/file
  hydfs_dest_filename  Output file path
  exactly_once         Enable exactly-once processing (true/false)
  autoscale_enabled    Enable autoscaling (true/false)
  input_rate           Input tuple rate (tuples/sec)
  low_watermark        Low watermark for autoscaling
  high_watermark       High watermark for autoscaling

Examples:
  # Single stage
  rainstorm submit 1 3 operators/pattern_filter --pattern=error /input/file /output/result true false 100 80 120

  # Multiple stages (use -- to separate)
  rainstorm submit 2 3 operators/pattern_filter --pattern=error -- operators/text_replacer --replacement=warning /input/file /output/result true false 100 80 120
`)
}

func printKillTaskUsage() {
	fmt.Fprintf(os.Stderr, `Usage: rainstorm kill_task [flags] <PID>

Arguments:
  PID   Process ID of the task to kill

Example:
  rainstorm kill_task 12345
`)
}
