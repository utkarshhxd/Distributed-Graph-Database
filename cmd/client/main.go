package main

import (
	"context"
	"flag"
	"log"
	"time"

	pb "distributed-graph-db/pkg/graph_v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	routerAddr := flag.String("router", "localhost:8080", "Router address")
	flag.Parse()

	conn, err := grpc.Dial(*routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to router: %v", err)
	}
	defer conn.Close()
	client := pb.NewGraphServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Create Graph: A --(1)--> B --(2)--> C --(1)--> D
	log.Println("Creating graph...")
	nodes := []string{"A", "B", "C", "D"}
	for _, id := range nodes {
		_, err := client.AddNode(ctx, &pb.AddNodeRequest{Node: &pb.Node{Id: id}})
		if err != nil {
			log.Printf("Failed to add node %s: %v", id, err)
		}
	}

	edges := []struct {
		u, v string
		w    float64
	}{
		{"A", "B", 1},
		{"B", "C", 2},
		{"C", "D", 1},
		{"A", "C", 10}, // Shortcut but expensive
	}
	for _, e := range edges {
		_, err := client.AddEdge(ctx, &pb.AddEdgeRequest{Edge: &pb.Edge{FromNodeId: e.u, ToNodeId: e.v, Weight: e.w}})
		if err != nil {
			log.Printf("Failed to add edge %s->%s: %v", e.u, e.v, err)
		}
	}

	// 2. Query BFS
	log.Println("Running BFS from A to D...")
	respBFS, err := client.ShortestPath(ctx, &pb.ShortestPathRequest{StartNodeId: "A", EndNodeId: "D", Algorithm: "BFS"})
	if err != nil {
		log.Fatalf("BFS failed: %v", err)
	}
	log.Printf("BFS Path: %v", respBFS.Path)

	// 3. Query Dijkstra
	log.Println("Running Dijkstra from A to D...")
	respDijk, err := client.ShortestPath(ctx, &pb.ShortestPathRequest{StartNodeId: "A", EndNodeId: "D", Algorithm: "Dijkstra"})
	if err != nil {
		log.Fatalf("Dijkstra failed: %v", err)
	}
	log.Printf("Dijkstra Path: %v, Distance: %f", respDijk.Path, respDijk.Distance)
}
