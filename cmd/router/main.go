package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"distributed-graph-db/internal/config"
	"distributed-graph-db/internal/router"
	pb "distributed-graph-db/pkg/graph_v1"

	"google.golang.org/grpc"
)

func main() {
	port := flag.Int("port", 8080, "Port to listen on")
	shards := flag.String("shards", "localhost:50051,localhost:50052,localhost:50053", "Comma-separated list of shard addresses")
	flag.Parse()

	// 1. Initialize Config
	shardList := strings.Split(*shards, ",")
	cfg := config.NewShardConfig(shardList)

	// 2. Initialize Router Service
	svc := router.NewRouterService(cfg)

	// 3. Start gRPC Server
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterGraphServiceServer(grpcServer, svc)

	// Graceful shutdown
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
		<-sigChan
		log.Println("Shutting down router...")
		grpcServer.GracefulStop()
	}()

	log.Printf("Query Router listening on port %d, connected to shards: %v", *port, shardList)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
