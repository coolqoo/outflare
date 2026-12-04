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

func main() {}
