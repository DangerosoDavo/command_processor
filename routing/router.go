package routing

import (
	"context"

	"commandcore/command"
	"commandcore/processor"
)

// Router resolves processor instances for a session.
type Router interface {
	Route(sessionID string) processor.Processor
	RegisterSession(ctx context.Context, sessionID string, proc processor.Processor) error
	ShutdownSession(ctx context.Context, sessionID string) error
	ListSessions() []string
}

// Dispatcher sends commands through the routing layer.
type Dispatcher interface {
	Dispatch(ctx context.Context, req command.Request) error
}
