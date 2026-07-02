package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"go.uber.org/zap"
	"mp4/internal/common/logging"
	"mp4/internal/pb"
	"mp4/internal/worker"
	"net"

	"google.golang.org/grpc"
)

func main() {
	port := flag.Int("port", 50051, "gRPC server port")
	leader := flag.String("leader", "fa25-cs425-3501.cs.illinois.edu:9090", "Leader server address")
	operatorPath := flag.String("operator_path", "/opt/rainstorm/operators", "Path to operator executables directory")
	flag.Parse()

	// Initialize logging
	if err := logging.InitFromFlags(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}
	defer logging.Sync()

	logger := logging.GetLogger()

	// Connect to leader
	conn, err := grpc.Dial(*leader, grpc.WithInsecure())
	if err != nil {
		logger.Fatal("Failed to connect to leader",
			zap.String("leader", *leader),
			zap.Error(err))
	}
	defer conn.Close()
	leaderClient := pb.NewLeaderServiceClient(conn)

	// Register with leader using actual hostname
	hostname, err := os.Hostname()
	if err != nil {
		logger.Fatal("Failed to get hostname", zap.Error(err))
	}
	workerAddr := fmt.Sprintf("%s:%d", hostname, *port)
	_, err = leaderClient.Register(context.Background(), &pb.RegisterRequest{WorkerAddress: workerAddr})
	if err != nil {
		logger.Fatal("Failed to register with leader",
			zap.String("leader", *leader),
			zap.Error(err))
	}
	logger.Info("Successfully registered with leader",
		zap.String("leader", *leader),
		zap.String("worker", workerAddr))

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		logger.Fatal("Failed to listen on port",
			zap.Int("port", *port),
			zap.Error(err))
	}

	workerNode := worker.NewWorkerWithOperatorPath(*operatorPath)

	// Set the leader client on the worker so it can report flow rates
	workerNode.SetLeaderClient(leaderClient)

	// Set the worker ID
	workerNode.SetWorkerID(workerAddr)

	rpcServer := grpc.NewServer()

	// register control plane and dataplane to worker grpc server
	pb.RegisterWorkerServiceServer(rpcServer, workerNode)
	pb.RegisterDataPlaneServer(rpcServer, workerNode)

	logger.Info("Worker daemon listening", zap.Int("port", *port))
	if err := rpcServer.Serve(listener); err != nil {
		logger.Fatal("Failed to serve", zap.Error(err))
	}
}
