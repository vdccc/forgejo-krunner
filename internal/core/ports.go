package core

import (
	"context"
	"errors"
)

var (
	ErrConflict     = errors.New("resource identity or version conflict")
	ErrAmbiguous    = errors.New("operation outcome unknown")
	ErrUnauthorized = errors.New("authentication failed")
	ErrForbidden    = errors.New("insufficient permissions")
	ErrUnavailable  = errors.New("service unavailable")
	ErrPending      = errors.New("waiting for confirmation")
)

// JobSource returns a complete queue or an error, never a partial success.
type JobSource interface {
	ListJobs(context.Context) ([]Job, error)
}

// RunnerRegistry operates within one scope. Register takes the exact name and
// marker; an ambiguous result requires inventory recovery, not another create.
type RunnerRegistry interface {
	Register(context.Context, string, string) (Registration, error)
	Unregister(context.Context, string) error
	ListRunners(context.Context) ([]RemoteRunner, error)
}

// Executor guards mutations by reservation identity.
type Executor interface {
	// CanReap verifies live ownership and absence of local work before orphan removal.
	CanReap(context.Context, RemoteRunner) (bool, error)
	// List includes terminating reservations and untracked work occupying capacity.
	List(context.Context) ([]Execution, error)
	// Reserve returns created=false for existing work; only the creator may register.
	Reserve(context.Context, Assignment) (Reservation, bool, error)
	// Bind and Start re-read by key and UID. Bind never replaces a credential.
	Bind(context.Context, Reservation, Registration) error
	Start(context.Context, Reservation) error
	// Stop returns ErrPending until all matching workloads are confirmed gone.
	Stop(context.Context, Execution) error
	// Release follows confirmed local and remote cleanup.
	Release(context.Context, Execution) error
}

// BuilderAllocator selects a shard without modifying the supplied capacity.
type BuilderAllocator interface {
	Allocate(Job, Capacity) (BuilderAssignment, bool)
}
