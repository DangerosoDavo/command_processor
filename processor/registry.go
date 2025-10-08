package processor

import (
	"fmt"
	"sync"

	"commandcore/command"
)

// Registry stores registered command specs.
type Registry struct {
	mu    sync.RWMutex
	specs map[string]command.Spec
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		specs: make(map[string]command.Spec),
	}
}

// Register adds a new command spec after validation.
func (r *Registry) Register(spec command.Spec) error {
	if err := validateSpec(spec); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	key := specKey(spec.Type, spec.Version)

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.specs[key]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateCommand, key)
	}

	r.specs[key] = spec
	return nil
}

// Get fetches the spec for a command type/version.
func (r *Registry) Get(commandType string, version int) (command.Spec, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	spec, ok := r.specs[specKey(commandType, version)]
	return spec, ok
}

func specKey(commandType string, version int) string {
	return fmt.Sprintf("%s:%d", commandType, version)
}

func validateSpec(spec command.Spec) error {
	if spec.Type == "" {
		return fmt.Errorf("type is required")
	}
	if spec.Version <= 0 {
		return fmt.Errorf("version must be > 0")
	}
	if spec.Verifier == nil {
		return fmt.Errorf("verifier is required")
	}
	if spec.SyncRunner == nil && spec.AsyncRunner == nil {
		return fmt.Errorf("at least one runner (sync or async) is required")
	}
	if spec.NewPayload == nil {
		return fmt.Errorf("newPayload is required")
	}
	return nil
}
