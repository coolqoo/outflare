package plugins

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/outflareai/outflare/engine/internal/connectors"
)

type Operation struct {
	ID      string          `json:"id"`
	Summary string          `json:"summary"`
	Input   json.RawMessage `json:"input_schema"`
	Output  json.RawMessage `json:"output_schema"`
}

type noSchemaLoader struct{}

func (noSchemaLoader) Load(string) (any, error) {
	return nil, errors.New("external schemas are not supported")
}

func schema(raw json.RawMessage) (*jsonschema.Schema, error) {
	if len(raw) > 16<<10 {
		return nil, invalid("operation schema is too large")
	}
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil || doc["type"] != "object" {
		return nil, invalid("operation schemas must describe an object")
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(noSchemaLoader{})
	const resource = "https://outflare.invalid/plugin/schema"
	if c.AddResource(resource, doc) != nil {
		return nil, invalid("invalid operation schema")
	}
	s, err := c.Compile(resource)
	if err != nil {
		return nil, invalid("invalid operation schema")
	}
	return s, nil
}

func ValidateOperationData(spec, raw json.RawMessage) error {
	if len(raw) > 64<<10 {
		return invalid("operation data is too large")
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return invalid("expected JSON operation data")
	}
	s, err := schema(spec)
	if err != nil {
		return err
	}
	if s.Validate(v) != nil {
		return invalid("operation data does not match its schema")
	}
	return nil
}

func (w *wasmConnector) PluginOperations() []Operation { return w.p.Operations }

type Operator interface {
	PluginVersion() string
	PluginOperations() []Operation
	RunPluginOperation(context.Context, connectors.Creds, Operation, json.RawMessage) (json.RawMessage, error)
}

func (w *wasmConnector) RunPluginOperation(ctx context.Context, creds connectors.Creds, op Operation, in json.RawMessage) (json.RawMessage, error) {
	if err := ValidateOperationData(op.Input, in); err != nil {
		return nil, err
	}
	var out json.RawMessage
	if err := w.PluginInvoke(ctx, "Operation."+op.ID, []any{creds, in}, nil, []any{&out}); err != nil {
		return nil, err
	}
	if containsCredential(out, creds) {
		return nil, connectors.Errf(connectors.ErrInvalid, "the plugin returned credentials in operation data")
	}
	if err := ValidateOperationData(op.Output, out); err != nil {
		return nil, connectors.Errf(connectors.ErrUnavailable, "the plugin returned invalid operation data")
	}
	return out, nil
}
