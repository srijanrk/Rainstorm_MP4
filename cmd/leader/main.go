package main

import (
	"flag"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"log"
	"mp4/internal/common/logging"
	"mp4/internal/leader"
	"mp4/internal/pb"
	"mp4/internal/ui"
	"net"
)

func main() {
	// Parse command line flags
	flag.Parse()

	// Initialize logging
	if err := logging.InitFromFlags(); err != nil {
		log.Fatalf("Failed to initialize logger: %v", err)
	}
	defer logging.Sync()

	logger := logging.GetLogger()

	// Create leader node
	l, err := leader.NewLeader("")
	if err != nil {
		logger.Fatal("Failed to create leader", zap.Error(err))
	}

	grpcAddr := ":9090"
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Fatal("Failed to listen", zap.String("address", grpcAddr), zap.Error(err))
	}
	s := grpc.NewServer()
	pb.RegisterLeaderServiceServer(s, l)

	logger.Info("Starting gRPC server", zap.String("address", grpcAddr))
	go func() {
		if err := s.Serve(lis); err != nil {
			logger.Fatal("Failed to serve", zap.Error(err))
		}
	}()

	httpAddr := ":9091"
	logger.Info("Starting web dashboard", zap.String("address", httpAddr))

	// Create and start the UI server
	uiServer := ui.NewDashboardServer(l)
	uiServer.StartHttp(httpAddr)
}
