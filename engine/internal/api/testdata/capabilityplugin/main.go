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
		if account := merchant(in); account != "" {
			value = `{"id":"example-merchant-` + account + `"}`
		}
	case "ChatModelProvider.ListChatModels":
		value = `[{"id":"example-model"}]`
	case "ChatModelProvider.ChatModel":
		if len(in.Args) == 3 && string(in.Args[2]) != "{}" {
			reply := connectorplugin.Host(connectorplugin.HostRequest{Callback: "5", Args: []json.RawMessage{json.RawMessage(`"Example answer"`)}})
			if reply.Error != "" {
				return connectorplugin.Result{Error: "invalid"}
			}
		}
		value = `{"Message":{"Role":"assistant","Text":"Example answer"},"Usage":{"model":"example-model","input_tokens":2000}}`
	case "Verifier.Verify", "FallbackVerifier.VerifyWith":
		if len(in.Args) != 2 {
			return connectorplugin.Result{Error: "invalid"}
		}
		if in.Method == "FallbackVerifier.VerifyWith" && string(in.Args[1]) != `"fixture@acme.example"` {
			reply := connectorplugin.Host(connectorplugin.HostRequest{Callback: "4", Args: in.Args[1:]})
			var verified struct {
				Status      string `json:"status"`
				NotCatchAll bool   `json:"not_catch_all"`
			}
			if reply.Error != "" || len(reply.Values) != 1 || json.Unmarshal(reply.Values[0], &verified) != nil ||
				verified.Status != "deliverable" || !verified.NotCatchAll {
				return connectorplugin.Result{Error: "invalid"}
			}
			return connectorplugin.Result{Values: reply.Values}
		}
		value = `{"status":"deliverable","not_catch_all":true}`
	case "PaymentReader.PaymentList", "PaymentReader.PaymentChanges":
		return paymentPage(in)
	case "PaymentReader.PaymentCustomer":
	case "CRMWriter.PushMeeting":
		value = `"example-meeting"`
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

func credential(in connectorplugin.Invocation) string {
	var creds map[string]string
	if len(in.Args) > 0 {
		_ = json.Unmarshal(in.Args[0], &creds)
	}
	return creds["api_key"]
}

func merchant(in connectorplugin.Invocation) string {
	switch credential(in) {
	case "test_merchant_one", "test_merchant_one_recovery":
		return "one"
	case "test_merchant_two":
		return "two"
	case "test_merchant_three":
		return "three"
	case "test_merchant_tax":
		return "tax"
	case "test_merchant_paid":
		return "paid"
	case "test_merchant_charge":
		return "charge"
	}
	return ""
}

func paymentPage(in connectorplugin.Invocation) connectorplugin.Result {
	if len(in.Args) < 2 {
		return connectorplugin.Result{Error: "invalid"}
	}
	var arg string
	_ = json.Unmarshal(in.Args[1], &arg)
	account := merchant(in)
	buyer := account
	if account == "tax" || account == "paid" || account == "charge" {
		buyer = "one"
	}
	var value = "{}"
	switch {
	case in.Method == "PaymentReader.PaymentList" && account != "" && arg == "customers":
		value = `{"Customers":[{"ID":"123","Name":"Merchant ` + account + ` buyer","Email":"buyer-` + buyer + `@acme.example","UserID":"example-buyer-` + buyer + `","Created":"2026-11-30T12:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentList" && account != "" && arg == "subscriptions":
		started := "2026-11-30T12:00:00Z"
		if account == "three" {
			started = "2026-12-01T12:00:00Z"
		}
		value = `{"Subscriptions":[{"ID":"123","CustomerID":"123","Status":"active","Plan":"Merchant ` + account + `","Currency":"USD","Interval":"month","MonthlyMinor":1200,"Created":"` + started + `"}]}`
	case in.Method == "PaymentReader.PaymentList" && credential(in) == "test_merchant_one_recovery" && arg == "charges":
		value = `{"Charges":[{"ID":"outage-payment","CustomerID":"123","AmountMinor":900,"Currency":"USD","Created":"2026-12-01T12:00:00Z"},{"ID":"historical-payment","CustomerID":"123","AmountMinor":800,"Currency":"USD","Created":"2026-01-01T12:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentChanges" && arg == "expired":
		return connectorplugin.Result{Error: connectorplugin.PaymentCursorExpired}
	case in.Method == "PaymentReader.PaymentChanges" && account == "three" && arg != "" && arg != "example-cursor-three":
		return connectorplugin.Result{Error: "invalid"}
	case in.Method == "PaymentReader.PaymentChanges" && account == "three" && arg == "":
		value = `{"Cursor":"example-cursor-three"}`
	case in.Method == "PaymentReader.PaymentChanges" && account == "tax" && arg == "example-cursor":
		value = `{"Cursor":"example-cursor","Charges":[{"ID":"123","CustomerID":"123","AmountMinor":10800,"Currency":"USD","Created":"2026-11-30T12:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentChanges" && account == "charge" && arg == "example-cursor":
		value = `{"Cursor":"example-cursor","Charges":[{"ID":"123","CustomerID":"123","AmountMinor":10000,"Currency":"USD","Created":"2026-11-30T12:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentChanges" && account == "paid" && arg == "example-cursor":
		value = `{"Cursor":"example-cursor","Charges":[{"ID":"123","CustomerID":"123","AmountMinor":10000,"Currency":"USD","Created":"2026-11-30T12:00:00Z"}],"Refunds":[{"ID":"refund-123","CustomerID":"123","ChargeID":"123","AmountMinor":2000,"Currency":"USD","Created":"2026-11-30T13:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentChanges" && account != "" && (arg == "example-cursor" || arg == "example-cursor-three"):
		value = `{"Cursor":"` + arg + `","Charges":[{"ID":"123","CustomerID":"123","AmountMinor":1200,"Currency":"USD","Created":"2026-11-30T12:00:00Z"}],"Refunds":[{"ID":"refund-123","CustomerID":"123","ChargeID":"123","AmountMinor":200,"Currency":"USD","Created":"2026-11-30T13:00:00Z"}]}`
	case in.Method == "PaymentReader.PaymentChanges":
		value = `{"Cursor":"example-cursor"}`
	}
	return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(value)}}
}

func main() {}
