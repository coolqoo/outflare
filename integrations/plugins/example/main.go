//go:build wasip1

package main

import (
	"encoding/json"

	"github.com/outflareai/outflare/sdk/connectorplugin"
)

//go:wasmexport outflare_alloc
func alloc(size uint32) uint32 { return connectorplugin.Allocate(size) }

//go:wasmexport outflare_invoke
func invoke(ptr, size uint32) uint64 { return connectorplugin.Invoke(ptr, size, handle) }

func handle(in connectorplugin.Invocation) connectorplugin.Result {
	var key map[string]string
	if len(in.Args) == 0 || json.Unmarshal(in.Args[0], &key) != nil {
		return connectorplugin.Result{Error: "invalid"}
	}
	if key["api_key"] != "test_not_a_real_plugin_key" {
		return connectorplugin.Result{Error: "auth"}
	}
	switch in.Method {
	case "Connector.Test":
		return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(`{"id":"example","name":"Example verifier"}`)}}
	case "Operation.status":
		return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(`{"ready":true}`)}}
	case "Verifier.Verify":
		var email string
		if len(in.Args) != 2 || json.Unmarshal(in.Args[1], &email) != nil {
			return connectorplugin.Result{Error: "invalid"}
		}
		b, _ := json.Marshal(map[string]string{"email": email, "status": "unknown", "reason": "example fixture"})
		return connectorplugin.Result{Values: []json.RawMessage{b}}
	default:
		return connectorplugin.Result{Error: "invalid"}
	}
}

func main() {}
