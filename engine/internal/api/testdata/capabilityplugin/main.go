//go:build wasip1

package main

import (
	"bytes"
	"encoding/json"

	"github.com/outflareai/outflare/sdk/connectorplugin"
)

//go:wasmexport outflare_alloc
func alloc(size uint32) uint32 { return connectorplugin.Allocate(size) }

//go:wasmexport outflare_invoke
func invoke(ptr, size uint32) uint64 { return connectorplugin.Invoke(ptr, size, handle) }

func handle(in connectorplugin.Invocation) connectorplugin.Result {
	value := "{}"
	switch in.Method {
	case "Connector.Test":
		value = `{"id":"example-provider"}`
	case "ChatModelProvider.ListChatModels":
		value = `[{"id":"example-model"}]`
	case "ChatModelProvider.ChatModel":
	case "PaymentReader.PaymentList":
	case "PaymentReader.PaymentCustomer":
	case "PaymentReader.PaymentChanges":
		value = `{"Cursor":"example-cursor"}`
	case "MediaGenerator.MediaKinds":
		value = `["image"]`
	case "MediaGenerator.FetchMedia":
	case "MediaGenerator.StartMedia":
		var req struct {
			Files []connectorplugin.MediaFile `json:"files"`
		}
		if len(in.Args) != 2 || json.Unmarshal(in.Args[1], &req) != nil {
			return connectorplugin.Result{Error: "invalid"}
		}
		if len(req.Files) == 0 {
			break
		}
		f := req.Files[0]
		if f.As != "image_url" || f.Name != "reference.png" || f.ContentType != "image/png" || f.Size != connectorplugin.MediaChunkMax+3 {
			return connectorplugin.Result{Error: "invalid"}
		}
		data, err := connectorplugin.ReadMediaFile(0, connectorplugin.MediaChunkMax, 3)
		if err != nil || !bytes.Equal(data, []byte{1, 2, 3}) {
			return connectorplugin.Result{Error: "invalid"}
		}
		value = `{"RunID":"reference-read"}`
	default:
		return connectorplugin.Result{Error: "invalid"}
	}
	return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(value)}}
}

func main() {}
