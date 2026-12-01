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
		value = `{"Message":{"Role":"assistant","Text":"Example answer"},"Usage":{"model":"example-model","input_tokens":2000}}`
	case "PaymentReader.PaymentList", "PaymentReader.PaymentChanges":
		return paymentPage(in)
	case "PaymentReader.PaymentCustomer":
	case "MediaGenerator.MediaKinds":
		value = `["image"]`
	case "MediaGenerator.FetchMedia", "MediaGenerator.StartMedia":
		var req struct {
			Files []connectorplugin.MediaFile `json:"files"`
		}
		if len(in.Args) < 2 || json.Unmarshal(in.Args[1], &req) != nil {
			return connectorplugin.Result{Error: "invalid"}
		}
		if len(req.Files) == 0 {
			break
		}
		f := req.Files[0]
		if f.As != "image_url" || f.Name != "reference.png" || f.ContentType != "image/png" || f.Size < 1 {
			return connectorplugin.Result{Error: "invalid"}
		}
		offset, length := connectorplugin.MediaChunkMax, 3
		if f.Size <= offset {
			offset, length = 0, f.Size
		}
		data, err := connectorplugin.ReadMediaFile(0, offset, length)
		if err != nil || offset > 0 && !bytes.Equal(data, []byte{1, 2, 3}) {
			return connectorplugin.Result{Error: "invalid"}
		}
		if in.Method == "MediaGenerator.FetchMedia" && offset == 0 {
			out, _ := json.Marshal(map[string]any{"Done": true, "ContentType": "image/png", "Data": data})
			return connectorplugin.Result{Values: []json.RawMessage{out}}
		}
		value = `{"RunID":"reference-read"}`
	default:
		return connectorplugin.Result{Error: "invalid"}
	}
	return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(value)}}
}

func paymentPage(in connectorplugin.Invocation) connectorplugin.Result {
	if len(in.Args) < 2 {
		return connectorplugin.Result{Error: "invalid"}
	}
	var credential map[string]string
	var arg string
	_ = json.Unmarshal(in.Args[0], &credential)
	_ = json.Unmarshal(in.Args[1], &arg)
	account := map[string]string{"test_merchant_one": "one", "test_merchant_two": "two"}[credential["api_key"]]
	var value = "{}"
	switch {
	case in.Method == "PaymentReader.PaymentList" && account != "" && arg == "customers":
		value = `{"Customers":[{"ID":"123","Name":"Merchant ` + account + ` buyer","Email":"buyer-` + account + `@acme.example","Created":"2026-11-30T12:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentChanges" && arg == "expired":
		return connectorplugin.Result{Error: connectorplugin.PaymentCursorExpired}
	case in.Method == "PaymentReader.PaymentChanges" && account != "" && arg == "example-cursor":
		value = `{"Cursor":"example-cursor","Charges":[{"ID":"123","CustomerID":"123","AmountMinor":1200,"Currency":"USD","Created":"2026-11-30T12:00:00Z"}],"Refunds":[{"ID":"refund-123","CustomerID":"123","ChargeID":"123","AmountMinor":200,"Currency":"USD","Created":"2026-11-30T13:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentChanges":
		value = `{"Cursor":"example-cursor"}`
	}
	return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(value)}}
}

func main() {}
