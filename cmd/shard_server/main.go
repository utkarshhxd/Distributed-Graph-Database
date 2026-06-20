package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"strings"

	"distributed-graph-db/internal/graph"
	"distributed-graph-db/internal/replication"
	"distributed-graph-db/internal/storage"
	pb "distributed-graph-db/pkg/graph_v1"
	internal_pb "distributed-graph-db/pkg/internal_v1"

	"google.golang.org/grpc"
)

func main() {
	port := flag.Int("port", 50051, "Port to listen on")
	dbPath := flag.String("db", "./data/shard1", "Path to BadgerDB directory")
	shardID := flag.String("shard", "shard1", "Shard ID")
	peers := flag.String("peers", "", "Comma-separated list of peer addresses (host:port)")
	role := flag.String("role", "LEADER", "Initial role: LEADER or FOLLOWER") // Simple override
	flag.Parse()

	// 1. Initialize Storage
	store, err := storage.NewStorage(*dbPath)
	if err != nil {
		log.Fatalf("Failed to open storage: %v", err)
	}
	defer store.Close()

	// 2. Initialize Replication
	peerList := []string{}
	if *peers != "" {
		peerList = strings.Split(*peers, ",")
	}
	replManager := replication.NewManager(*shardID, replication.Role(*role), peerList)
	replManager.Start()

	// 3. Initialize Service
	srv := graph.NewServer(store, replManager, *shardID)

	// 3. Start gRPC Server
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterGraphServiceServer(grpcServer, srv)
	internal_pb.RegisterInternalServiceServer(grpcServer, srv)

	// Graceful shutdown
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
		<-sigChan
		log.Println("Shutting down server...")
		grpcServer.GracefulStop()
	}()

	log.Printf("Shard Server %s listening on port %d with DB at %s", *shardID, *port, *dbPath)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
