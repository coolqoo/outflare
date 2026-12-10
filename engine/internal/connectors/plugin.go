package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"

	"github.com/outflareai/outflare/engine/internal/track"
	"github.com/outflareai/outflare/sdk/connectorplugin"
)

// PluginSource resolves connectors installed in a single workspace.
type PluginSource interface {
	Resolve(ctx context.Context, q Querier, workspace, id string) (Connector, error)
	Definitions(ctx context.Context, q Querier, workspace string) ([]Definition, error)
}

// PluginInvoker is the engine side of the connector method protocol.
type PluginInvoker interface {
	Connector
	PluginSupports(string) bool
	PluginInvoke(context.Context, string, []any, map[string]any, []any) error
}

// As exposes exactly the interfaces a connector implements. An individual
// plugin can declare several interfaces even when some methods share names.
func As[T any](v any) (T, bool) {
	p, ok := v.(PluginInvoker)
	if !ok {
		if w, wrapped := v.(interface{ plugin() PluginInvoker }); wrapped {
			p, ok = w.plugin(), true
		}
	}
	if !ok {
		value, native := v.(T)
		return value, native
	}
	if v, base := any(p).(T); base {
		return v, true
	}
	if c := pluginInterface(p, reflect.TypeFor[T]()); c != nil {
		return c.(T), true
	}
	var zero T
	return zero, false
}

type pluginAdapter struct{ PluginInvoker }

func (a pluginAdapter) plugin() PluginInvoker { return a.PluginInvoker }

type pluginRequest struct {
	Method string      `json:"method"`
	URL    string      `json:"url"`
	Header http.Header `json:"headers"`
}

func pluginHTTPRequest(r *http.Request) pluginRequest {
	return pluginRequest{r.Method, r.URL.String(), r.Header}
}

func pluginAdDraft(d AdDraft) any {
	return struct {
		AdDraft
		CampaignID string `json:"campaign_id,omitempty"`
		AdGroupID  string `json:"ad_group_id,omitempty"`
	}{d, d.CampaignID, d.AdGroupID}
}

func pluginMediaRequest(r MediaRequest) any {
	files := make([]connectorplugin.MediaFile, 0, len(r.Files))
	for _, f := range r.Files {
		files = append(files, connectorplugin.MediaFile{As: f.As, Name: f.Name, ContentType: f.ContentType, Size: len(f.Data)})
	}
	return struct {
		MediaRequest
		Files []connectorplugin.MediaFile `json:"files,omitempty"`
	}{r, files}
}

func pluginMediaFileReader(files []MediaFile) func(int, int, int) ([]byte, error) {
	return func(index, offset, length int) ([]byte, error) {
		if index < 0 || index >= len(files) || offset < 0 || length < 1 || length > connectorplugin.MediaChunkMax {
			return nil, errors.New("invalid media file read")
		}
		data := files[index].Data
		if offset > len(data) || length > len(data)-offset {
			return nil, errors.New("media file read exceeds the file size")
		}
		return data[offset : offset+length], nil
	}
}

func pluginTextCallback(onText func(string)) func(string) {
	if onText == nil {
		return func(string) {}
	}
	return onText
}

type pluginVerification struct {
	Verification
	NotCatchAll bool    `json:"not_catch_all,omitempty"`
	CostMicros  float64 `json:"cost_micros,omitempty"`
}

// MarshalPluginCallbackResult includes verifier metadata that is private to
// connectors and deliberately excluded from the public API representation.
func MarshalPluginCallbackResult(value any) ([]byte, error) {
	if v, ok := value.(Verification); ok {
		return json.Marshal(pluginVerification{Verification: v, NotCatchAll: v.NotCatchAll, CostMicros: v.CostMicros})
	}
	return json.Marshal(value)
}

// DecodePluginResult decodes each value into a distinct typed destination.
func DecodePluginResult(raw []json.RawMessage, dst []any) error {
	if len(raw) != len(dst) {
		return Errf(ErrUnavailable, "the plugin returned an unexpected number of results")
	}
	for i, value := range raw {
		if err := unmarshalPluginValue(value, dst[i]); err != nil {
			return Errf(ErrUnavailable, "the plugin returned an invalid result")
		}
	}
	return nil
}

func unmarshalPluginValue(raw json.RawMessage, dst any) error {
	switch out := dst.(type) {
	case *[]RemoteHook:
		// The signing secret is used by the host and never in REST JSON.
		var hooks []struct{ ID, Secret string }
		if err := json.Unmarshal(raw, &hooks); err != nil {
			return err
		}
		for _, h := range hooks {
			*out = append(*out, RemoteHook{ID: h.ID, Secret: h.Secret})
		}
		return nil
	case *Verification:
		var v pluginVerification
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		*out = v.Verification
		out.NotCatchAll, out.CostMicros = v.NotCatchAll, v.CostMicros
		return nil
	case *AdTargeting:
		var v struct {
			AdTargeting
			ResourceName string `json:"resource_name"`
		}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		*out = v.AdTargeting
		out.ResourceName = v.ResourceName
		return nil
	}
	return json.Unmarshal(raw, dst)
}

// ErrPluginPaused reports that an installed connector cannot accept new work.
// ErrPluginNotDispatched is attached by the host only when a paid media
// start has not entered guest code. A generic provider error cannot prove it.
var ErrPluginNotDispatched = errors.New("plugin start not dispatched")
var ErrPluginPaused = errors.New("connector plugin is paused or changed version")

func (s *Store) Resolve(ctx context.Context, q Querier, ws, id string) (Connector, error) {
	if s.Registry != nil {
		if c, ok := s.Registry.Get(id); ok {
			return c, nil
		}
	}
	if s.Plugins != nil && strings.HasPrefix(id, "plugin_") {
		if q == nil {
			q = s.Pool
		}
		return s.Plugins.Resolve(ctx, q, ws, id)
	}
	return nil, nil
}

func (s *Store) DefinitionsIn(ctx context.Context, q Querier, ws string) ([]Definition, error) {
	var out []Definition
	if s.Registry != nil {
		out = s.Registry.All()
	}
	if s.Plugins != nil {
		if q == nil {
			q = s.Pool
		}
		defs, err := s.Plugins.Definitions(ctx, q, ws)
		if err != nil {
			return nil, err
		}
		out = append(out, defs...)
	}
	return out, nil
}

func (s *Store) DefinitionIn(ctx context.Context, q Querier, ws, id string) (Definition, bool, error) {
	if s.Registry != nil {
		if d, ok := s.Registry.Definition(id); ok {
			return d, true, nil
		}
	}
	if s.Plugins == nil || !strings.HasPrefix(id, "plugin_") {
		return Definition{}, false, nil
	}
	if q == nil {
		q = s.Pool
	}
	defs, err := s.Plugins.Definitions(ctx, q, ws)
	if err != nil {
		return Definition{}, false, err
	}
	for _, d := range defs {
		if d.ID == id {
			return d, true, nil
		}
	}
	return Definition{}, false, nil
}

// ConnectorIn resolves a connector when the caller only needs to inspect
// available capabilities. Use Resolve for calls that must propagate errors.
func (s *Store) ConnectorIn(ctx context.Context, ws, id string) (Connector, bool) {
	c, err := s.Resolve(ctx, nil, ws, id)
	if err != nil && !errors.Is(err, ErrPluginPaused) {
		pluginResolutionFailed(ctx, ws, err)
	}
	return c, c != nil && err == nil
}

// ConnectorDefinitionIn looks up metadata for a connector in a workspace.
func (s *Store) ConnectorDefinitionIn(ctx context.Context, ws, id string) (Definition, bool) {
	d, ok, err := s.DefinitionIn(ctx, nil, ws, id)
	if err != nil {
		pluginResolutionFailed(ctx, ws, err)
	}
	return d, ok
}

func pluginResolutionFailed(ctx context.Context, ws string, err error) {
	track.Fail(ctx, nil, track.Event{Name: "connector_plugin.lookup_failed", WorkspaceID: ws}, "internal", err)
}

type pluginPaused struct{ id string }

func (e pluginPaused) PausedConnector() string { return e.id }
func (e pluginPaused) Error() string           { return ErrPluginPaused.Error() }
func (e pluginPaused) Unwrap() error           { return ErrPluginPaused }

func PluginPaused(id string) error { return pluginPaused{id: id} }

type pluginVersionPaused struct {
	pluginPaused
	digest string
}

func (e pluginVersionPaused) PausedConnectorDigest() string { return e.digest }

func PluginVersionPaused(id, digest string) error {
	return pluginVersionPaused{pluginPaused: pluginPaused{id: id}, digest: digest}
}

// Require is the capability equivalent of a single-result type assertion.
// Use it only after the same connector has passed an As check.
func Require[T any](v any) T {
	out, ok := As[T](v)
	if !ok {
		panic("connector lacks required capability " + reflect.TypeFor[T]().String())
	}
	return out
}

// WorkspaceDefinitions lists definitions when a feature can still use its
// built-in choices if its workspace catalog is temporarily unavailable.
func (s *Store) WorkspaceDefinitions(ctx context.Context, ws string) []Definition {
	defs, err := s.DefinitionsIn(ctx, nil, ws)
	if err != nil {
		pluginResolutionFailed(ctx, ws, err)
		if s.Registry != nil {
			return s.Registry.All()
		}
	}
	return defs
}
