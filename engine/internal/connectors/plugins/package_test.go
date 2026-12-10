package plugins

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/sdk/connectorplugin"
)

func TestPackageRejectsUnexpectedZIPEntries(t *testing.T) {
	for _, name := range []string{"../connector.wasm", "/connector.wasm", "dir/connector.wasm", "other.json"} {
		t.Run(name, func(t *testing.T) {
			var b bytes.Buffer
			z := zip.NewWriter(&b)
			f, err := z.Create(name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(f, "ignored"); err != nil {
				t.Fatal(err)
			}
			if err := z.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := Validate(b.Bytes()); !errors.Is(err, ErrInvalid) {
				t.Fatalf("result: %v", err)
			}
		})
	}
}

func TestDeclarativeAccountRejectsEchoedKey(t *testing.T) {
	catalog, err := Catalog()
	if err != nil {
		t.Fatal(err)
	}
	var p *Package
	for _, item := range catalog {
		if item.ID == "reoon" {
			p, err = Validate(item.Artifact())
		}
	}
	if err != nil || p == nil {
		t.Fatalf("load declarative package: %v", err)
	}
	creds := connectors.Creds{"api_key": "test_not_a_real_key"}
	for _, status := range []string{"active", creds["api_key"]} {
		rt := &Runtime{http: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			body := `{"status":"success","api_status":"` + status + `"}`
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}}
		c, err := rt.connector(p, func(context.Context) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		account, err := c.Test(t.Context(), nil, creds)
		if status == "active" {
			if err != nil || account.Details["api_status"] != status {
				t.Fatalf("public account status missing: %v", err)
			}
		} else if connectors.KindOf(err) != connectors.ErrInvalid || account.Details != nil || strings.Contains(err.Error(), creds["api_key"]) {
			t.Fatal("account metadata containing the test credential was not safely rejected")
		}
	}
}

func TestSignInAccountChecksAppAndIssuedCredentials(t *testing.T) {
	fields := []connectors.Field{{Name: "region"}, {Name: "app_secret", Secret: true}}
	app := connectors.Creds{"region": "north", "app_secret": "test_example_app_secret"}
	issued := connectors.Creds{"access_token": "test_example_access_token"}
	for _, name := range []string{app["app_secret"], issued["access_token"]} {
		account, err := CheckedAccount(connectors.Account{Name: name}, fields, app, issued)
		if connectors.KindOf(err) != connectors.ErrInvalid || account.Name != "" {
			t.Fatal("sign-in returned a credential in the account name")
		}
	}
	if _, err := CheckedAccount(connectors.Account{Name: "north"}, fields, app, issued); err != nil {
		t.Fatalf("public region was rejected: %v", err)
	}
}

func TestUpgradeKeepsEmbeddedInterfaces(t *testing.T) {
	old := Metadata{Category: "custom", Interfaces: []string{"Hooked"}}
	next := Metadata{Category: "custom", Interfaces: []string{"HookRegistrar"}}
	if !compatible(old, next) {
		t.Fatal("an upgrade to HookRegistrar still implements Hooked")
	}
	if compatible(next, old) {
		t.Fatal("a release without HookRegistrar removes its registration methods")
	}
}

func TestDeclarativeErrorsDoNotExposeProviderBodies(t *testing.T) {
	items, err := Catalog()
	if err != nil {
		t.Fatal(err)
	}
	const key = "test_not_a_real_key"
	for _, item := range items {
		if item.ID != "reoon" {
			continue
		}
		p, err := Validate(item.Artifact())
		if err != nil {
			t.Fatal(err)
		}
		rt := &Runtime{http: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			body := `{"status":"error","reason":"Invalid API key ` + key + `"}`
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}}
		c, err := rt.connector(p, func(context.Context) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Test(t.Context(), nil, connectors.Creds{"api_key": key}); connectors.KindOf(err) != connectors.ErrAuth || strings.Contains(err.Error(), key) {
			t.Fatal("declarative authentication error exposed the provider's response or lost its classification")
		}
		return
	}
	t.Fatal("Reoon fixture is missing")
}

type roundTrip func(*http.Request) (*http.Response, error)

func (fn roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestHostCannotCallUndeclaredDestinationOrWriteDuringTest(t *testing.T) {
	state := callState{
		packageInfo: &Package{Metadata: Metadata{Hosts: []string{"api.acme.example"}}},
		readOnly:    true,
		http: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host != "api.acme.example" || r.Method != "GET" {
				t.Fatalf("unapproved request: %s %s", r.Method, r.URL)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
		})},
	}
	for _, in := range []connectorplugin.HostRequest{
		{Method: "GET", URL: "https://other.example/"},
		{Method: "GET", URL: "https://127.0.0.1/"},
		{Method: "GET", URL: "https://api.acme.example:8443/"},
		{Method: "GET", URL: "https://api.acme.example/", Headers: map[string][]string{"Host": {"other.example"}}},
		{Method: "POST", URL: "https://api.acme.example/"},
	} {
		if r := state.request(context.Background(), in); r.Error != "invalid" {
			t.Fatalf("permitted: %+v", in)
		}
	}
	if r := state.request(context.Background(), connectorplugin.HostRequest{Method: "GET", URL: "https://api.acme.example/"}); r.Status != http.StatusOK {
		t.Fatalf("allowed read: %+v", r)
	}
}

func TestVisitorPayloadParserIsLocalOnly(t *testing.T) {
	if !localOnlyMethod("PersonRevealer.ParsePeople") || localOnlyMethod("CompanyRevealer.RevealCompany") {
		t.Fatal("visitor webhook parsing is local; an explicitly selected lookup is a provider call")
	}
}
