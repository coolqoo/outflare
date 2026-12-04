//go:build wasip1

// Offline ad provider for the plugin scheduler integration test.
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
	var value json.RawMessage
	switch in.Method {
	case "Connector.Test":
		value = json.RawMessage(`{"id":"example-ads"}`)
	case "AdsReader.AdAccounts":
		value = json.RawMessage(`[{"id":"example-ads","name":"Example ads","currency":"USD"}]`)
	case "AdsReader.AdCampaigns":
		value = json.RawMessage(`[{"id":"example-campaign","name":"Example campaign","status":"active"}]`)
	case "AdsReader.AdDays":
		var lastDay string
		if len(in.Args) != 4 || json.Unmarshal(in.Args[3], &lastDay) != nil {
			return connectorplugin.Result{Error: "invalid"}
		}
		value, _ = json.Marshal([]map[string]any{{"campaign_id": "example-campaign", "date": lastDay, "spend_micros": 1000000}})
	case "AdChangeReader.AdChangeEvents":
		value = json.RawMessage(`[{"id":"example-change","at":"2026-11-30T12:00:00Z","resource_type":"CAMPAIGN","operation":"UPDATE","campaign_id":"example-campaign"}]`)
	case "AdCreator.DraftKinds":
		value = json.RawMessage(`["ad","ad_group"]`)
	case "AdCreator.CheckDraft", "AdCreator.CreateAds":
		var draft struct {
			Kind       string `json:"kind"`
			Name       string `json:"name"`
			CampaignID string `json:"campaign_id"`
			AdGroupID  string `json:"ad_group_id"`
		}
		if len(in.Args) == 0 || json.Unmarshal(in.Args[len(in.Args)-1], &draft) != nil || draft.Name != "Example draft" {
			return connectorplugin.Result{Error: "invalid"}
		}
		if !((draft.Kind == "ad" && draft.AdGroupID == "example-ad-group") || (draft.Kind == "ad_group" && draft.CampaignID == "example-campaign")) {
			return connectorplugin.Result{Error: "invalid"}
		}
		if in.Method == "AdCreator.CheckDraft" {
			return connectorplugin.Result{}
		}
		value, _ = json.Marshal(map[string]string{"ad_id": "example-ad", "ad_group_id": draft.AdGroupID, "campaign_id": draft.CampaignID})
	case "AudienceSyncer.Audiences", "ConversionSender.SendConversions":
		value = json.RawMessage(`[]`)
	case "AudienceSyncer.SyncAudience":
		return connectorplugin.Result{}
	case "AudienceFeeder.IngestAudience":
		value = json.RawMessage(`"example-audience-request"`)
	case "AudienceCreator.CreateAudience":
		value = json.RawMessage(`"example-audience"`)
	case "ConversionSender.ConversionTargets":
		value = json.RawMessage(`[{"id":"example-pixel","name":"Example pixel","event_types":["Purchase"]}]`)
	case "MatchQualityReader.MatchQuality":
		value = json.RawMessage(`[{"Event":"Purchase","Score":8}]`)
	case "AdCreator.GoLive":
		return connectorplugin.Result{}
	default:
		return connectorplugin.Result{Error: "invalid"}
	}
	return connectorplugin.Result{Values: []json.RawMessage{value}}
}

func main() {}
