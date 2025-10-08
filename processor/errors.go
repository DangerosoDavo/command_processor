package processor

import "errors"

var (
	// ErrInvalidSpec indicates the provided command spec failed validation.
	ErrInvalidSpec = errors.New("invalid command spec")
	// ErrDuplicateCommand indicates a command type/version is already registered.
	ErrDuplicateCommand = errors.New("command already registered")
	// ErrQueueFull indicates the per-user queue reached capacity.
	ErrQueueFull = errors.New("command queue full")
	// ErrNotStarted indicates Submit was called before Start.
	ErrNotStarted = errors.New("processor not started")
	// ErrUnknownCommand indicates no spec was found for the request.
	ErrUnknownCommand = errors.New("unknown command")
	// ErrSchemaValidation indicates schema validation failure.
	ErrSchemaValidation = errors.New("payload schema validation failed")
	// ErrSchemaResolution indicates schema provisioning failed.
	ErrSchemaResolution = errors.New("payload schema resolution failed")
	// ErrDecodePayload indicates payload could not be decoded.
	ErrDecodePayload = errors.New("payload decode failed")
	// ErrInvalidRequest indicates the incoming request was malformed.
	ErrInvalidRequest = errors.New("invalid command request")
	// ErrNoRunner indicates the command provided no runnable handler.
	ErrNoRunner = errors.New("command missing runner")
)
