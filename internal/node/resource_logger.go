package node

import (
	"log"
	"time"
)

// ResourceSnapshot represents the resource utilization
// of a Serverledge node at a specific point in time.
type ResourceSnapshot struct {
	Timestamp string
	Node      string

	BusyMemoryMB     int64
	WarmMemoryMB     int64
	ReservedMemoryMB int64
	FreeMemoryMB     int64
	TotalMemoryMB    int64

	UsedCPUs  float64
	TotalCPUs float64
}

// Snapshot returns a consistent snapshot of the current
// resource utilization.
//
// RLock is used because this operation only reads resources.
func (n *Resources) Snapshot() ResourceSnapshot {

	n.RLock()
	defer n.RUnlock()

	busy := n.busyPoolUsedMem
	warm := n.warmPoolUsedMem
	total := n.totalMemory

	reserved := busy + warm

	return ResourceSnapshot{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Node:      LocalNode.String(),

		BusyMemoryMB:     busy,
		WarmMemoryMB:     warm,
		ReservedMemoryMB: reserved,
		FreeMemoryMB:     total - reserved,
		TotalMemoryMB:    total,

		UsedCPUs:  n.usedCPUs,
		TotalCPUs: n.totalCPUs,
	}
}

// logResourceSnapshot retrieves the current resource state
// and writes it to the Serverledge log.
func logResourceSnapshot() {

	// Acquire the snapshot under the resource lock.
	snapshot := LocalResources.Snapshot()

	// Logging happens after the lock has been released.
	log.Printf(
		"RESOURCE_SNAPSHOT timestamp=%s node=%s busy_mb=%d warm_mb=%d reserved_mb=%d free_mb=%d pool_limit_mb=%d used_cpus=%.2f total_cpus=%.2f",
		snapshot.Timestamp,
		snapshot.Node,
		snapshot.BusyMemoryMB,
		snapshot.WarmMemoryMB,
		snapshot.ReservedMemoryMB,
		snapshot.FreeMemoryMB,
		snapshot.TotalMemoryMB,
		snapshot.UsedCPUs,
		snapshot.TotalCPUs,
	)
}

// StartResourceLogger periodically logs the resource utilization
// of the local Serverledge node.
func StartResourceLogger(interval time.Duration) {

	if interval <= 0 {
		log.Printf("Invalid resource logger interval: %v", interval)
		return
	}

	go func() {

		// Log the initial resource state.
		logResourceSnapshot()

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for range ticker.C {
			logResourceSnapshot()
		}

	}()

}
