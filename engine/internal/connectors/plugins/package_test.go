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
