package algorithms

import (
	"container/heap"
	"context"
	"fmt"
	"log"
)

// NeighborFetcher is an interface to decouple from RouterService
type NeighborFetcher interface {
	GetShardNeighbors(ctx context.Context, nodeID string) ([]string, map[string]float64, error)
}

// DistributedBFS performs a BFS across the distributed graph.
func DistributedBFS(ctx context.Context, fetcher NeighborFetcher, startID, endID string) ([]string, float64, error) {
	// Queue for BFS
	queue := []string{startID}
	visited := make(map[string]bool)
	visited[startID] = true

	// Parent map to reconstruct path
	parent := make(map[string]string)

	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]

		if curr == endID {
			return reconstructPath(parent, startID, endID), 0, nil // BFS doesn't calculate weighted distance
		}

		neighbors, _, err := fetcher.GetShardNeighbors(ctx, curr)
		if err != nil {
			log.Printf("Error fetching neighbors for %s: %v", curr, err)
			continue
		}

		for _, neighbor := range neighbors {
			if !visited[neighbor] {
				visited[neighbor] = true
				parent[neighbor] = curr
				queue = append(queue, neighbor)
			}
		}
	}

	return nil, 0, fmt.Errorf("path not found")
}

// Priority Queue for Dijkstra
type Item struct {
	nodeID string
	dist   float64
	index  int
}

type PriorityQueue []*Item

func (pq PriorityQueue) Len() int           { return len(pq) }
func (pq PriorityQueue) Less(i, j int) bool { return pq[i].dist < pq[j].dist }
func (pq PriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}
func (pq *PriorityQueue) Push(x any) {
	n := len(*pq)
	item := x.(*Item)
	item.index = n
	*pq = append(*pq, item)
}
func (pq *PriorityQueue) Pop() any {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*pq = old[0 : n-1]
	return item
}

// DistributedDijkstra performs Dijkstra across the distributed graph.
func DistributedDijkstra(ctx context.Context, fetcher NeighborFetcher, startID, endID string) ([]string, float64, error) {
	pq := make(PriorityQueue, 0)
	heap.Init(&pq)

	dist := make(map[string]float64)
	parent := make(map[string]string)

	// Init start node
	dist[startID] = 0
	heap.Push(&pq, &Item{nodeID: startID, dist: 0})

	for pq.Len() > 0 {
		uOpt := heap.Pop(&pq).(*Item)
		u := uOpt.nodeID

		if u == endID {
			return reconstructPath(parent, startID, endID), dist[endID], nil
		}

		if d, ok := dist[u]; ok && d < uOpt.dist {
			continue
		}

		neighbors, weights, err := fetcher.GetShardNeighbors(ctx, u)
		if err != nil {
			log.Printf("Error fetching neighbors for %s: %v", u, err)
			continue
		}

		for _, v := range neighbors {
			weight := weights[v]
			if weight == 0 {
				weight = 1 // Default to 1 if not weighted
			}

			alt := dist[u] + weight
			if d, ok := dist[v]; !ok || alt < d {
				dist[v] = alt
				parent[v] = u
				heap.Push(&pq, &Item{nodeID: v, dist: alt})
			}
		}
	}

	return nil, 0, fmt.Errorf("path not found")
}

func reconstructPath(parent map[string]string, start, end string) []string {
	path := []string{end}
	for curr := end; curr != start; {
		curr = parent[curr]
		path = append([]string{curr}, path...)
	}
	return path
}
