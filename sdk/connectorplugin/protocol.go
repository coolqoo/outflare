// Package connectorplugin defines the JSON messages for Outflare connector plugins.
package connectorplugin

import "encoding/json"

const Version = 1

// PaymentCursorExpired tells the host to rebuild a payment reader's cursor.
const PaymentCursorExpired = "payment_cursor_expired"

// Invocation names an interface method and gives its arguments in order.
// Context and HTTP client arguments are provided by the host.
type Invocation struct {
	Method string            `json:"method"`
	Args   []json.RawMessage `json:"args"`
}

// Result returns the method's non-error return values in order.
type Result struct {
	Values []json.RawMessage `json:"values,omitempty"`
	Error  string            `json:"error,omitempty"`
}

// MediaFile describes a reference available during StartMedia and FetchMedia.
type MediaFile struct {
	As          string `json:"as"`
	Name        string `json:"name"`
	ContentType string `json:"content_type"`
	Size        int    `json:"size"`
}

const (
	MediaFileCallback = "media_file"
	MediaChunkMax     = 4 << 20
)

// HostRequest performs one approved HTTP request or calls a typed callback.
type HostRequest struct {
	Method   string              `json:"method,omitempty"`
	URL      string              `json:"url,omitempty"`
	Headers  map[string][]string `json:"headers,omitempty"`
	Body     []byte              `json:"body,omitempty"`
	Callback string              `json:"callback,omitempty"`
	Args     []json.RawMessage   `json:"args,omitempty"`
}

type HostResponse struct {
	Status  int                 `json:"status,omitempty"`
	Headers map[string][]string `json:"headers,omitempty"`
	Body    []byte              `json:"body,omitempty"`
	Result
}
