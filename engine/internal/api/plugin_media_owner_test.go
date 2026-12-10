package api_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/outflareai/outflare/engine/internal/api"
	c "github.com/outflareai/outflare/engine/internal/connectors"
)

// Complete offline provider: count actual paid submissions and read-only polls.
type ownedMediaFixture struct {
	starts, polls int
	mode          string
}

func (f *ownedMediaFixture) Definition() c.Definition {
	return c.Definition{ID: "plugin_test__media", Name: "Offline media", Category: "media", Auth: c.AuthAPIKey, Status: c.Available, BrandKind: c.KindBrand, Fields: []c.Field{{Name: "api_key", Secret: true}}, Capabilities: []string{"media.image"}}
}
func (f *ownedMediaFixture) Test(_ context.Context, _ *c.Client, creds c.Creds) (c.Account, error) {
	acct := "A"
	if strings.Contains(creds["api_key"], "unidentified") {
		acct = ""
	} else if strings.HasSuffix(creds["api_key"], "_b") {
		acct = "B"
	}
	return c.Account{ID: acct}, nil
}
func (f *ownedMediaFixture) Resolve(context.Context, c.Querier, string, string) (c.Connector, error) {
	return f, nil
}
func (f *ownedMediaFixture) Definitions(context.Context, c.Querier, string) ([]c.Definition, error) {
	return []c.Definition{f.Definition()}, nil
}
func (f *ownedMediaFixture) MediaKinds() []string { return []string{"image"} }
func (f *ownedMediaFixture) StartMedia(_ context.Context, _ *c.Client, _ c.Creds, _ c.MediaRequest) (c.MediaRun, error) {
	if f.mode == "paused" {
		return c.MediaRun{}, errors.Join(c.ErrPluginNotDispatched, c.PluginPaused(f.Definition().ID))
	}
	f.starts++
	if f.mode == "ambiguous" {
		return c.MediaRun{}, c.Errf(c.ErrUnavailable, "response unavailable")
	}
	return c.MediaRun{RunID: "offline-paid-run"}, nil
}
func (f *ownedMediaFixture) FetchMedia(_ context.Context, _ *c.Client, _ c.Creds, _ c.MediaRequest, id string) (c.MediaRun, error) {
	f.polls++
	if id != "offline-paid-run" {
		return c.MediaRun{}, errors.New("wrong run ID")
	}
	if f.mode == "poll-retry" {
		return c.MediaRun{}, c.Errf(c.ErrUnavailable, "try reading again")
	}
	return c.MediaRun{Failure: "fixture job finished without a file"}, nil
}

func TestPluginMediaPaidStartAndProviderOwnership(t *testing.T) {
	f := &ownedMediaFixture{}
	e := freshEnvWith(t, func(o *api.Options) { o.Files = &memBlobs{m: map[string][]byte{}}; o.Integrations.Plugins = f })
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(200, "GET", base+"/brands", nil)["data"].([]any)[0].(map[string]any)["id"].(string)
	id := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": f.Definition().ID, "credentials": map[string]string{"api_key": "test_original_a"}})["id"].(string)
	path := "/v1/brands/" + brand + "/generations"
	newJob := func() string {
		return owner.must(201, "POST", path, map[string]any{"kind": "image", "provider": f.Definition().ID, "model": "fixture", "prompt": "Example picture"})["id"].(string)
	}
	gen := func(id string) map[string]any { return owner.must(200, "GET", path+"/"+id, nil) }
	run := func(id string) {
		t.Helper()
		if err := e.srv.RunGeneration(t.Context(), ws, id); err != nil {
			t.Fatal(err)
		}
	}
	rotate := func(key string) {
		owner.must(200, "PATCH", base+"/integrations/"+id, map[string]any{"credentials": map[string]string{"api_key": key}})
	}
	terminal := func(id, code string) {
		t.Helper()
		v := gen(id)
		if v["status"] != "failed" || v["error_code"] != code || v["asset_id"] != nil {
			t.Fatalf("unexpected terminal generation: %v", v)
		}
	}
	j := newJob()
	f.mode = "ambiguous"
	run(j)
	run(j)
	terminal(j, "generation_interrupted")
	if f.starts != 1 || !strings.Contains(gen(j)["error"].(string), "history") {
		t.Fatal("ambiguous paid request was not stopped with reconciliation instructions")
	}
	j = newJob()
	f.mode = "paused"
	if err := e.srv.RunGeneration(t.Context(), ws, j); !errors.Is(err, c.ErrPluginPaused) || gen(j)["status"] != "queued" || f.starts != 1 {
		t.Fatal("pre-dispatch pause consumed the request")
	}
	f.mode = ""
	run(j)
	f.mode = "poll-retry"
	if err := e.srv.RunGeneration(t.Context(), ws, j); err == nil {
		t.Fatal("temporary poll failure was not retried")
	}
	rotate("test_rotated_a")
	f.mode = ""
	run(j)
	if f.starts != 2 || f.polls != 2 {
		t.Fatalf("same-account poll resubmitted: starts=%d polls=%d", f.starts, f.polls)
	}
	j = newJob()
	rotate("test_new_b")
	rotate("test_original_a")
	run(j)
	terminal(j, "connector_needed")
	if f.starts != 2 {
		t.Fatal("A-B-A accepted an old generation")
	}
	rotate("test_unidentified_1")
	j = newJob()
	run(j)
	rotate("test_unidentified_2")
	run(j)
	terminal(j, "connector_needed")
	if f.starts != 3 || f.polls != 2 {
		t.Fatal("old run polled with unknown account")
	}
	j = newJob()
	if _, err := e.pool.Exec(t.Context(), `UPDATE brand_generations SET provider_generation=NULL WHERE id=$1`, j); err != nil {
		t.Fatal(err)
	}
	run(j)
	terminal(j, "connector_needed")
	if f.starts != 3 {
		t.Fatal("legacy account inferred")
	}
}
