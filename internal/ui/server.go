package ui

import (
	"context"
	"log"
	"net/http"
	"sync"
)

// Server represents the complete UI server
type Server struct {
	dashboardServer *DashboardServer
	listenAddr      string
	server          *http.Server
	wg              sync.WaitGroup
}

// NewServer creates a new UI server
func NewServer(leaderService LeaderService, listenAddr string) *Server {
	dashboardServer := NewDashboardServer(leaderService)
	
	return &Server{
		dashboardServer: dashboardServer,
		listenAddr:      listenAddr,
	}
}

// Start starts the UI server in a goroutine
func (s *Server) Start() error {
	// Start the HTTP server in a goroutine
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.dashboardServer.StartHttp(s.listenAddr)
	}()
	
	// Give the server a moment to start
	log.Printf("UI server starting on %s", s.listenAddr)
	return nil
}

// Stop gracefully stops the UI server
func (s *Server) Stop() error {
	if s.server != nil {
		log.Printf("Stopping UI server...")
		return s.server.Shutdown(context.Background())
	}
	return nil
}

// Wait waits for the server to finish
func (s *Server) Wait() {
	s.wg.Wait()
}

// StartHttp is a convenience method that starts the server and waits for it
func (s *Server) StartHttp() {
	s.dashboardServer.StartHttp(s.listenAddr)
}

// GetListenAddr returns the address the server is listening on
func (s *Server) GetListenAddr() string {
	return s.listenAddr
}
