package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"commandcore/command"
)

// VerificationPipeline handles decoding, schema validation, and verifier execution.
type VerificationPipeline struct {
	cfg        Config
	registry   *Registry
	serializer Serializer
	schemas    *schemaResolver
	logger     Logger
}

// NewVerificationPipeline constructs a pipeline with defaults.
func NewVerificationPipeline(cfg Config, deps Dependencies, registry *Registry) *VerificationPipeline {
	serializer := deps.Serializer
	if serializer == nil {
		serializer = jsonSerializer{}
	}

	return &VerificationPipeline{
		cfg:        cfg,
		registry:   registry,
		serializer: serializer,
		schemas:    newSchemaResolver(deps.SchemaFactory),
		logger:     deps.Logger,
	}
}

// Verify performs schema validation, decoding, and invokes the command verifier.
func (p *VerificationPipeline) Verify(ctx context.Context, req command.Request) (*command.ValidatedCommand, command.VerificationResult, error) {
	if p.registry == nil {
		return nil, command.VerificationResult{}, errors.New("registry not configured")
	}

	timeout := p.cfg.VerificationTimeout
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	spec, ok := p.registry.Get(req.CommandType, req.Version)
	if !ok {
		return nil, command.VerificationResult{}, ErrUnknownCommand
	}

	schema, err := p.schemas.Resolve(spec)
	if err != nil {
		return nil, command.VerificationResult{}, fmt.Errorf("%w: %v", ErrSchemaResolution, err)
	}

	if schema != nil {
		if err := schema.Validate(req.Payload); err != nil {
			return nil, command.VerificationResult{}, fmt.Errorf("%w: %v", ErrSchemaValidation, err)
		}
	}

	payload := spec.NewPayload()
	if payload == nil {
		return nil, command.VerificationResult{}, fmt.Errorf("%w: newPayload returned nil", ErrDecodePayload)
	}

	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage("{}")
	}

	if err := p.serializer.Decode(req.Payload, payload); err != nil {
		return nil, command.VerificationResult{}, fmt.Errorf("%w: %v", ErrDecodePayload, err)
	}

	validated := &command.ValidatedCommand{
		Spec:       &spec,
		Request:    req,
		Payload:    payload,
		ReceivedAt: time.Now(),
	}

	result, err := spec.Verifier.Verify(ctx, validated)
	if err != nil {
		return nil, command.VerificationResult{}, err
	}

	if result.Cooldown <= 0 && spec.DefaultCooldown > 0 {
		result.Cooldown = spec.DefaultCooldown
	}

	if result.RateLimitPolicy == nil && !isZeroRatePolicy(spec.RateLimit) {
		policy := spec.RateLimit
		result.RateLimitPolicy = &policy
	}

	if result.Rejected {
		if result.RejectReason == nil {
			result.RejectReason = command.ErrRejected
		}
		return nil, result, command.ErrRejected
	}

	return validated, result, nil
}

type schemaResolver struct {
	factory SchemaFactory
	mu      sync.RWMutex
	cache   map[string]command.PayloadSchema
}

func newSchemaResolver(factory SchemaFactory) *schemaResolver {
	if factory == nil {
		return &schemaResolver{factory: nil}
	}
	return &schemaResolver{
		factory: factory,
		cache:   make(map[string]command.PayloadSchema),
	}
}

func (sr *schemaResolver) Resolve(spec command.Spec) (command.PayloadSchema, error) {
	if spec.Schema != nil {
		return spec.Schema, nil
	}
	if sr == nil || sr.factory == nil {
		return nil, nil
	}

	key := specKey(spec.Type, spec.Version)

	sr.mu.RLock()
	if schema, ok := sr.cache[key]; ok {
		sr.mu.RUnlock()
		return schema, nil
	}
	sr.mu.RUnlock()

	sr.mu.Lock()
	defer sr.mu.Unlock()

	if schema, ok := sr.cache[key]; ok {
		return schema, nil
	}

	schema, err := sr.factory.NewSchema(spec)
	if err != nil {
		return nil, err
	}

	sr.cache[key] = schema
	return schema, nil
}

type jsonSerializer struct{}

func (jsonSerializer) Decode(raw []byte, into any) error {
	if into == nil {
		return fmt.Errorf("decode target is nil")
	}
	return json.Unmarshal(raw, into)
}

func isZeroRatePolicy(policy command.RateLimitPolicy) bool {
	return policy.Burst == 0 && policy.RatePerSec == 0 && policy.Scope == "" && policy.ExpiresIn == 0 && policy.Description == ""
}
