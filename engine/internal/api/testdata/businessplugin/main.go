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
	case "SocialMetrics.SocialAccounts":
		var key map[string]string
		if len(in.Args) > 0 && json.Unmarshal(in.Args[0], &key) == nil && key["api_key"] == "test_empty_social_snapshot" {
			value = "[]"
			break
		}
		value = `[{"Channel":"linkedin","ExternalID":"example-profile","Kind":"profile","Name":"Example profile"},
		             {"channel":"youtube","ExternalID":"example-profile","Kind":"page","Name":"Example channel"}]`
	case "SocialMetrics.SocialStats", "SocialMetrics.SocialPosts":
		var account struct {
			Channel string
		}
		if len(in.Args) < 2 || json.Unmarshal(in.Args[1], &account) != nil ||
			(account.Channel != "linkedin" && account.Channel != "youtube") {
			return connectorplugin.Result{Error: "invalid"}
		}
		value = `{"Followers":42}`
		if in.Method == "SocialMetrics.SocialPosts" {
			value = `[{"ExternalID":"example-post","PostedAt":"2026-12-01T12:00:00Z","Metrics":{"Likes":5}}]`
		}
	case "Observer.Observe":
		value = `{}`
	case "Blocklist.Block":
		return connectorplugin.Result{}
	case "BlocklistReader.ListBlocked":
		value = `[]`
	case "PersonRevealer.ParsePeople":
		var body []byte
		var people []map[string]any
		if len(in.Args) != 1 || json.Unmarshal(in.Args[0], &body) != nil || json.Unmarshal(body, &people) != nil {
			return connectorplugin.Result{Error: "invalid"}
		}
		value = string(body)
	case "PeopleSearcher.SearchFilters":
		value = `["titles"]`
	case "PeopleSearcher.SearchPeople":
		value = `{"People":[{"provider_id":"example-person","title":"Designer"}],"Total":1}`
	case "CompanyRevealer.RevealCompany", "AnalyticsReader.Report":
		value = `{}`
	case "AnalyticsReader.Reports", "AnalyticsReader.Sites", "BotLogReader.BotHits":
		value = `[]`
	case "AnswerReader.AnswerEngines":
		value = `[{"id":"chatgpt","name":"ChatGPT"}]`
	case "AnswerReader.EstimateAnswer":
		value = `{}`
	case "AnswerReader.Answer":
		value = `{"engine":"chatgpt","text":"Example answer"}`
	default:
		return connectorplugin.Result{Error: "invalid"}
	}
	return connectorplugin.Result{Values: []json.RawMessage{json.RawMessage(value)}}
}

func main() {}
