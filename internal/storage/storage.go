package storage

import (
	"fmt"

	pb "distributed-graph-db/pkg/graph_v1"

	"github.com/dgraph-io/badger/v4"
	"google.golang.org/protobuf/proto"
)

type GraphStorage struct {
	db *badger.DB
}

// NewStorage initializes a BadgerDB instance.
func NewStorage(dbPath string) (*GraphStorage, error) {
	opts := badger.DefaultOptions(dbPath)
	opts.Logger = nil // Disable default logger for cleaner output

	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("failed to open badger db: %w", err)
	}

	return &GraphStorage{db: db}, nil
}

func (s *GraphStorage) Close() error {
	return s.db.Close()
}

// Keys
func nodeKey(id string) []byte {
	return []byte(fmt.Sprintf("n:%s", id))
}

func edgeKey(from, to string) []byte {
	return []byte(fmt.Sprintf("e:%s:%s", from, to))
}

func adjacencyKey(from string) []byte {
	return []byte(fmt.Sprintf("adj:%s", from))
}

// SaveNode saves a node to the DB.
func (s *GraphStorage) SaveNode(node *pb.Node) error {
	data, err := proto.Marshal(node)
	if err != nil {
		return fmt.Errorf("failed to marshal node: %w", err)
	}

	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(nodeKey(node.Id), data)
	})
}

// GetNode retrieves a node by ID.
func (s *GraphStorage) GetNode(id string) (*pb.Node, error) {
	var node pb.Node
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(nodeKey(id))
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			return proto.Unmarshal(val, &node)
		})
	})
	if err != nil {
		if err == badger.ErrKeyNotFound {
			return nil, nil // Not found
		}
		return nil, err
	}
	return &node, nil
}

// SaveEdge saves an edge and updates the adjacency list.
func (s *GraphStorage) SaveEdge(edge *pb.Edge) error {
	edgeData, err := proto.Marshal(edge)
	if err != nil {
		return fmt.Errorf("failed to marshal edge: %w", err)
	}

	return s.db.Update(func(txn *badger.Txn) error {
		// 1. Save Edge Data
		if err := txn.Set(edgeKey(edge.FromNodeId, edge.ToNodeId), edgeData); err != nil {
			return err
		}

		// 2. Update Adjacency List
		// We store adjacency as a simple comma-separated string or another proto we have to define.
		// For simplicity/perf, let's just append to a list if we had one.
		// BUT Badger is KV. So we need to Read-Validate-Write the adjacency list.
		// A better way is using Badger's merge operator or just overwriting.
		// Let's implement Read-Modify-Write for now.

		adjKey := adjacencyKey(edge.FromNodeId)
		item, err := txn.Get(adjKey)

		if err == nil {
			// Found existing adjacency list
			// In a real system we'd use a more efficient encoding than just string split/join or repeated proto
			// Let's assume we store a protobuf AdjacencyList (we need to define it or use a simple hack)
			// Hack: We'll misuse Internal protos or just store a custom local struct serialized.
			// Let's use a helper struct here for now or just standard repetitive strings.
			// actually, let's definition a simple helper.

			// For this MVP, let's just store "to_id1,to_id2" as string.
			err = item.Value(func(val []byte) error {
				// We don't want to parse everything if we just append, but we need to check duplicates?
				// Graph DBs usually allow multi-edges or handle this. Let's assume unique edges for now.
				return nil
			})
		}

		// To avoid complexity of parsing/serializing lists in this snippet,
		// let's rely on a separate key per neighbor? No, that makes iteration hard.
		// Let's just use a hidden prefix scan for neighbors?
		// e.g. "adj:from:to" -> empty
		// Then GetNeighbors is a Prefix Scan on "adj:from:"
		// This is much better for scalability than a single huge value.

		return txn.Set(append(adjacencyKey(edge.FromNodeId), []byte(":"+edge.ToNodeId)...), []byte{})
	})
}

// GetNeighbors uses prefix scan to find all edges starting from nodeID
func (s *GraphStorage) GetNeighbors(nodeID string) ([]string, error) {
	var neighbors []string
	prefix := adjacencyKey(nodeID)
	// Append the separator so we don't match nodeID_suffix
	prefix = append(prefix, ':')

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false // Keys only
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			key := string(item.Key())
			// key is "adj:from:to"
			// Extract "to"
			// len(prefix) includes the colon? yes.
			toID := key[len(prefix):]
			neighbors = append(neighbors, toID)
		}
		return nil
	})
	return neighbors, err
}

// GetEdge retrieves a specific edge
func (s *GraphStorage) GetEdge(from, to string) (*pb.Edge, error) {
	var edge pb.Edge
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(edgeKey(from, to))
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			return proto.Unmarshal(val, &edge)
		})
	})
	if err != nil {
		if err == badger.ErrKeyNotFound {
			return nil, nil
		}
		return nil, err
	}
	return &edge, nil
}
