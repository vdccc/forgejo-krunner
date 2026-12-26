// Package core defines the provider-independent scheduling and execution model.
package core

import "time"

// Job.Handle identifies one attempt. ID is for ordering and display only.
// Keep even non-waiting jobs in the inventory as evidence of presence.
type Job struct {
	Handle              string
	ID, Attempt, RepoID int64
	Labels              []string
	State               string
}

// Pool remains in the inventory when ineligible for new assignments.
type Pool struct {
	Name, UID, Label, Builder string
	Generation                int64
	Limit                     int32
	Eligible                  bool
	Draining                  bool // paused or deleting; retire unlaunched reservations
}

type BuilderAssignment struct {
	Pool  string
	Shard int32
}

// Capacity describes Slots per shard. Absent shards are not ready.
type Capacity struct {
	Pool          string
	Shards, Slots int32
	Ready         map[int32]bool
	Used          map[int32]int32
}

type Assignment struct {
	Job           Job
	Pool, PoolUID string
	Generation    int64              // pool generation pinned at reservation
	Builder       *BuilderAssignment // nil for jobs without a builder
}

// Execution phases are persisted verbatim across restarts.
const (
	Reserved = "Reserved"
	Bound    = "Bound"
	Starting = "Starting"
	Running  = "Running"
	Stopping = "Stopping"
	Terminal = "Terminal"
)

// Execution.UID identifies the reservation, never a workload started from it.
type Execution struct {
	Assignment
	Key, UID, RegistrationID, Phase, Name, Marker string
	Since                                         time.Time
}

// Registration carries a one-time credential from Register to Bind only.
type Registration struct {
	ID, UUID, Token string
}

type RemoteRunner struct {
	ID, Name, Marker string
	Ephemeral        bool
}

type Reservation struct {
	Execution
}

// Snapshot is immutable, including nested slices and maps. QueueGeneration
// distinguishes fresh observations from repeated processing of the same poll.
// When QueueKnown is false, neither dispatch nor absence can be inferred.
type Snapshot struct {
	QueueGeneration uint64
	Jobs            []Job
	Pools           []Pool
	Builders        map[string]Capacity
	Executions      []Execution
	QueueKnown      bool
}

// Plan counts active and waiting attempts by pool name.
type Plan struct {
	Start           []Assignment
	Active, Waiting map[string]int32
}
