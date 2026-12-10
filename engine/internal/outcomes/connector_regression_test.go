package outcomes_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/outcomes"
	"github.com/outflareai/outflare/engine/internal/secrets"
)

func TestSyncedConnectorOutcomesAreScoped(t *testing.T) {
	ctx := t.Context()
	pool := testPool(t)
	f, outside := setup(t, pool), setup(t, pool)
	var otherBrand, otherLead string
	if err := pool.QueryRow(ctx, `INSERT INTO brands(workspace_id,name,handle) VALUES($1,'Other','other') RETURNING id`, f.ws).Scan(&otherBrand); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO leads(workspace_id,brand_id,email) VALUES($1,$2,'lee@other.example') RETURNING id`, f.ws, otherBrand).Scan(&otherLead); err != nil {
		t.Fatal(err)
	}
	var ids [2]string
	for i, connector := range []string{"plugin_example__crm", "plugin_example__crm_two"} {
		if err := pool.QueryRow(ctx, `INSERT INTO integrations(workspace_id,brand_id,brand_kind,connector,auth_method,name,credentials)
			VALUES($1,$2,'brand',$3,'api_key',$3,'\x00') RETURNING id`, f.ws, f.brand, connector).Scan(&ids[i]); err != nil {
			t.Fatal(err)
		}
	}
	tx(t, pool, func(tx pgx.Tx) {
		for _, lead := range []string{outside.lead, otherLead} {
			ok, err := outcomes.UpsertSynced(ctx, tx, f.ws, outcomes.SourceAPI, ids[0], outcomes.SyncedMeeting{ExternalID: "foreign", LeadID: &lead, StartsAt: f.at}, nil)
			if err != nil || ok {
				t.Fatalf("accepted out-of-scope lead: %t %v", ok, err)
			}
		}
		// A previous release stored this connection's provider ID directly.
		if _, err := tx.Exec(ctx, `INSERT INTO meetings(workspace_id,brand_id,source,integration_id,external_id,lead_id,starts_at,attribution)
			VALUES($1,$2,'api',$3,'123',$4,$5,'lead')`, f.ws, f.brand, ids[0], f.lead, f.at); err != nil {
			t.Fatal(err)
		}
		for i, id := range ids {
			meeting := outcomes.SyncedMeeting{ExternalID: "123", Title: id, LeadID: &f.lead, StartsAt: f.at}
			if ok, err := outcomes.UpsertSynced(ctx, tx, f.ws, outcomes.SourceAPI, id, meeting, nil); err != nil || !ok {
				t.Fatalf("sync meeting %d: %t %v", i, ok, err)
			}
			deal := outcomes.SyncedDeal{ExternalID: "123", ContactEmails: []string{"sam@acme.test"}, Name: id, OpenedAt: f.at, AmountCents: i64(int64(i + 1))}
			if ok, err := outcomes.UpsertSyncedDeal(ctx, tx, f.ws, outcomes.SourceAPI, id, deal); err != nil || !ok {
				t.Fatalf("sync deal %d: %t %v", i, ok, err)
			}
		}
	})
	meetings, err := outcomes.ListMeetings(ctx, pool, f.ws, outcomes.MeetingFilter{})
	if err != nil || len(meetings) != 2 {
		t.Fatalf("meetings should keep separate provider records: %d %v", len(meetings), err)
	}
	for _, m := range meetings {
		if m.ExternalID == nil || *m.ExternalID != "123" || m.IntegrationID == nil || *m.IntegrationID != m.Title || m.BrandID == nil || *m.BrandID != f.brand {
			t.Fatalf("meeting lost its provenance: %+v", m)
		}
	}
	deals, err := outcomes.ListDeals(ctx, pool, f.ws, outcomes.DealFilter{})
	if err != nil || len(deals) != 2 {
		t.Fatalf("deals should keep separate provider records: %d %v", len(deals), err)
	}
	for _, d := range deals {
		if d.ExternalID == nil || *d.ExternalID != "123" || d.IntegrationID == nil || *d.IntegrationID != d.Name {
			t.Fatalf("deal lost its provenance: %+v", d)
		}
	}
	tx(t, pool, func(tx pgx.Tx) {
		if _, err := tx.Exec(ctx, `UPDATE integrations SET brand_id=NULL WHERE workspace_id=$1 AND id=$2`, f.ws, ids[0]); err != nil {
			t.Fatal(err)
		}
		ok, err := outcomes.UpsertSynced(ctx, tx, f.ws, outcomes.SourceAPI, ids[0],
			outcomes.SyncedMeeting{ExternalID: "unassigned", LeadID: &f.lead, StartsAt: f.at}, nil)
		if err != nil || ok {
			t.Fatalf("brand connection without an owner adopted a lead: %t %v", ok, err)
		}
		if _, err := outcomes.UpdateDeal(ctx, tx, f.ws, deals[0].ID, outcomes.DealPatch{AmountCents: i64(999)}); err == nil {
			t.Fatal("could overwrite a deal managed by a plugin")
		}
	})
}

type recordingReplyConnector struct{ pushed int }

func (c *recordingReplyConnector) Definition() connectors.Definition {
	return connectors.Definition{ID: "fixture_crm", Name: "Example CRM", Capabilities: []string{outcomes.CapPushReplies}, Status: connectors.Available}
}

func (c *recordingReplyConnector) Test(context.Context, *connectors.Client, connectors.Creds) (connectors.Account, error) {
	return connectors.Account{}, nil
}

func (c *recordingReplyConnector) PushReply(context.Context, *connectors.Client, connectors.Creds, connectors.PushReply) (connectors.PushedReply, error) {
	c.pushed++
	return connectors.PushedReply{}, nil
}

func TestReplyPushChecksCurrentBrandAllocation(t *testing.T) {
	ctx := t.Context()
	pool := testPool(t)
	f := setup(t, pool)
	box, err := secrets.NewBox(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	provider := &recordingReplyConnector{}
	store := &connectors.Store{Box: box, Registry: connectors.NewRegistry([]connectors.Connector{provider}, nil), Client: &connectors.Client{}}
	var id, otherBrand, inbound string
	tx(t, pool, func(tx pgx.Tx) {
		i, err := store.Insert(ctx, tx, f.ws, provider.Definition().ID, connectors.AuthAPIKey, "Example CRM", nil, connectors.Account{}, "")
		if err != nil {
			t.Fatal(err)
		}
		id = i.ID
		if err := tx.QueryRow(ctx, `INSERT INTO brands(workspace_id,name,handle) VALUES($1,'Other','other') RETURNING id`, f.ws).Scan(&otherBrand); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `UPDATE integrations SET brand_id=$3,brand_kind='brand',config='{"push_replies":["interested"]}' WHERE workspace_id=$1 AND id=$2`, f.ws, id, f.brand); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRow(ctx, `UPDATE inbound_messages SET category='interested' WHERE workspace_id=$1 AND mailbox_id=$2 RETURNING id`, f.ws, f.mailbox).Scan(&inbound); err != nil {
			t.Fatal(err)
		}
	})
	expand := func(labels []string) []string { return labels }
	if err := outcomes.QueueReplyPush(ctx, pool, f.ws, inbound, "interested", expand); err != nil {
		t.Fatal(err)
	}
	run := &outcomes.Syncer{Pool: pool, Store: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	var payload json.RawMessage
	if err := pool.QueryRow(ctx, `SELECT payload FROM jobs WHERE workspace_id=$1 AND kind=$2`, f.ws, outcomes.JobPushReply).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM jobs WHERE workspace_id=$1 AND kind=$2`, f.ws, outcomes.JobPushReply); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []any{"brand", "split", nil} {
		if _, err := pool.Exec(ctx, `UPDATE integrations SET brand_id=NULL,brand_kind=$3 WHERE workspace_id=$1 AND id=$2`, f.ws, id, kind); err != nil {
			t.Fatal(err)
		}
		if err := run.HandlePushReply(ctx, jobs.Job{WorkspaceID: &f.ws, Payload: payload}); err != nil || provider.pushed != 0 {
			t.Fatalf("queued reply reached an unassigned %v connection: %d %v", kind, provider.pushed, err)
		}
		if err := outcomes.QueueReplyPush(ctx, pool, f.ws, inbound, "interested", expand); err != nil {
			t.Fatal(err)
		}
		var queued bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE workspace_id=$1 AND kind=$2)`, f.ws, outcomes.JobPushReply).Scan(&queued); err != nil || queued {
			t.Fatalf("queued a reply for an unassigned %v connection: %t %v", kind, queued, err)
		}
	}
}

type recordingMeetingConnector struct{ pushed []string }

func (c *recordingMeetingConnector) Definition() connectors.Definition {
	return connectors.Definition{ID: "plugin_example__calendar_writer", Name: "Example CRM", Capabilities: []string{outcomes.CapPushCRM}, Status: connectors.Available}
}

func (c *recordingMeetingConnector) Test(context.Context, *connectors.Client, connectors.Creds) (connectors.Account, error) {
	return connectors.Account{}, nil
}

func (c *recordingMeetingConnector) PushMeeting(_ context.Context, _ *connectors.Client, _ connectors.Creds, meeting connectors.PushMeeting) (string, error) {
	c.pushed = append(c.pushed, meeting.Title)
	return meeting.ID, nil
}

func TestPluginCRMPushSkipsOnlyItsOwnMeetings(t *testing.T) {
	ctx := t.Context()
	pool := testPool(t)
	f := setup(t, pool)
	box, err := secrets.NewBox(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	writer := &recordingMeetingConnector{}
	store := &connectors.Store{Box: box, Registry: connectors.NewRegistry([]connectors.Connector{writer}, nil), Client: &connectors.Client{}}
	var writerID string
	tx(t, pool, func(tx pgx.Tx) {
		i, err := store.Insert(ctx, tx, f.ws, writer.Definition().ID, connectors.AuthAPIKey, "Example CRM", nil, connectors.Account{}, "")
		if err != nil {
			t.Fatal(err)
		}
		writerID = i.ID
		if _, err := tx.Exec(ctx, `UPDATE integrations SET brand_id=$3,brand_kind='brand',config='{"push_meetings":true}' WHERE id=$1 AND workspace_id=$2`, writerID, f.ws, f.brand); err != nil {
			t.Fatal(err)
		}
		other, err := store.Insert(ctx, tx, f.ws, "plugin_example__calendar", connectors.AuthAPIKey, "Example calendar", nil, connectors.Account{}, "")
		if err != nil {
			t.Fatal(err)
		}
		for title, from := range map[string]*string{"Created by API": nil, "From another calendar": &other.ID, "Already in this CRM": &writerID} {
			if _, err := tx.Exec(ctx, `INSERT INTO meetings(workspace_id,brand_id,source,integration_id,lead_id,starts_at,title,attribution)
				VALUES($1,$2,'api',$3,$4,now(),$5,'lead')`, f.ws, f.brand, from, f.lead, title); err != nil {
				t.Fatal(err)
			}
		}
	})
	run := &outcomes.Syncer{Pool: pool, Store: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if _, err := run.SyncOnce(ctx, f.ws, writerID); err != nil {
		t.Fatal(err)
	}
	slices.Sort(writer.pushed)
	if !slices.Equal(writer.pushed, []string{"Created by API", "From another calendar"}) {
		t.Fatalf("pushed meetings %v", writer.pushed)
	}
	tx(t, pool, func(tx pgx.Tx) {
		var external string
		if err := tx.QueryRow(ctx, `SELECT k.external_id FROM outcome_links k JOIN meetings m ON m.id=k.local_id AND m.workspace_id=k.workspace_id
			WHERE k.workspace_id=$1 AND k.integration_id=$2 AND m.title='Created by API'`, f.ws, writerID).Scan(&external); err != nil {
			t.Fatal(err)
		}
		if _, err := outcomes.UpsertSynced(ctx, tx, f.ws, outcomes.SourceAPI, writerID, outcomes.SyncedMeeting{
			ExternalID: external, Title: "CRM copy", StartsAt: time.Now(), LeadID: &f.lead, Status: outcomes.MeetingHeld,
		}, nil); err != nil {
			t.Fatal(err)
		}
		var rows, held int
		if err := tx.QueryRow(ctx, `SELECT count(*),count(*) FILTER(WHERE title='Created by API' AND status='held')
			FROM meetings WHERE workspace_id=$1 AND brand_id=$2`, f.ws, f.brand).Scan(&rows, &held); err != nil || rows != 3 || held != 1 {
			t.Fatalf("reading the pushed meeting back produced %d meetings and %d held originals: %v", rows, held, err)
		}
	})
}
