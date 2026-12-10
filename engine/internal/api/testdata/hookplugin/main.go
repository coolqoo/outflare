//go:build wasip1

// Offline webhook provider used to exercise uninstall and worker retries.
package main

import (
	"encoding/json"
	"slices"

	"github.com/outflareai/outflare/sdk/connectorplugin"
)

//go:wasmexport outflare_alloc
func alloc(size uint32) uint32 { return connectorplugin.Allocate(size) }

//go:wasmexport outflare_invoke
func invoke(ptr, size uint32) uint64 { return connectorplugin.Invoke(ptr, size, handle) }

func handle(in connectorplugin.Invocation) connectorplugin.Result {
	var value string
	switch in.Method {
	case "Connector.Test":
		value = `{"id":"example-account"}`
		var key map[string]string
		if len(in.Args) > 0 && json.Unmarshal(in.Args[0], &key) == nil {
			switch key["api_key"] {
			case "test_replacement_account":
				value = `{"id":"replacement-account"}`
			case "test_blank_account_one", "test_blank_account_two":
				value = `{}`
			}
		}
	case "Hooked.HookSetup":
		value = `{"auto":true,"events":[]}`
	case "Hooked.ParseHook":
		value = "[]"
	case "Hooked.VerifyHook":
		return connectorplugin.Result{}
	case "HookRegistrar.RegisterHooks":
		value = `[{"id":"example-subscription"}]`
	case "HookRegistrar.DeleteHooks":
		var creds map[string]string
		var ids []string
		if len(in.Args) != 2 || json.Unmarshal(in.Args[0], &creds) != nil || json.Unmarshal(in.Args[1], &ids) != nil || !slices.Equal(ids, []string{"example-subscription"}) {
			return connectorplugin.Result{Error: "invalid"}
		}
		if creds["api_key"] != "test_cleanup_ready" {
			return connectorplugin.Result{Error: "auth"}
		}
		return connectorplugin.Result{}
	default:
		return connectorplugin.Result{Error: "invalid"}
	}
	return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(value)}}
}

func main() {}
