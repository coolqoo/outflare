package api_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/adconv"
	"github.com/outflareai/outflare/engine/internal/connectors"
)

// A refund of a payment whose conversion went to Google lowers that
// conversion's value there (a restatement: the event sent again through
// the Data Manager API with its new value and the same transaction id),
// and a refund of what is left takes it away (a retraction, through the
// Ads API's conversion adjustments, found by the order id).
func TestAdConversionAdjustments(t *testing.T) {
	e := freshEnv(t)
	ctx := context.Background()
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	var integ string
	if err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		i, err := e.integrations.Insert(ctx, tx, ws, "google_ads", connectors.AuthOAuth2, "Google Ads", connectors.Creds{"access_token": "gt"}, connectors.Account{}, "")
		integ = i.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ads.SyncOnce(ctx, ws, integ); err != nil {
		t.Fatal(err)
	}
	acct := owner.must(200, "GET", base+"/ads/accounts?connector=google_ads", nil)["data"].([]any)[0].(map[string]any)["id"].(string)
	rule := owner.must(201, "POST", base+"/ads/conversion-rules", map[string]any{"account_id": acct, "event_name": "payment.succeeded",
		"target_id": "42", "value_property": "amount_minor", "value_unit": "minor"})["id"].(string)
	if _, err := e.pool.Exec(ctx, `UPDATE ad_conversion_rules SET created_at = now() - interval '1 hour' WHERE id = $1`, rule); err != nil {
		t.Fatal(err)
	}
	owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "identify", "userId": "u1", "traits": map[string]any{"email": "ana@acme.example"}})
	var ana string
	if err := e.pool.QueryRow(ctx, `SELECT record_id::text FROM record_identities WHERE workspace_id = $1 AND namespace = 'user_id' AND value = 'u1'`, ws).Scan(&ana); err != nil {
		t.Fatal(err)
	}
	owner.must(201, "POST", base+"/records/"+ana+"/consents", map[string]any{"channel": "ads", "purpose": "ad_user_data", "status": "granted"})
	tx := "/v1/brands/" + brand + "/transactions"
	owner.must(201, "POST", tx, map[string]any{"kind": "payment", "amount_minor": 5000, "currency": "USD", "source_id": "in_1", "user_id": "u1"})

	googleSuffix.Lock()
	googleSuffix.uploads = nil
	googleSuffix.Unlock()
	uploads := func() []string {
		googleSuffix.Lock()
		defer googleSuffix.Unlock()
		return append([]string(nil), googleSuffix.uploads...)
	}
	sender := &adconv.Sender{Pool: e.pool, Store: e.integrations, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if n, err := adconv.Match(ctx, e.pool, ws); err != nil || n != 1 {
		t.Fatalf("match: %d %v", n, err)
	}
	if res, err := sender.SendRule(ctx, ws, rule); err != nil || res.Sent != 1 {
		var reason string
		e.pool.QueryRow(ctx, `SELECT reason FROM ad_conversion_sends WHERE rule_id = $1`, rule).Scan(&reason)
		t.Fatalf("send: %+v %v %s", res, err, reason)
	}
	var orderID string
	if err := e.pool.QueryRow(ctx, `SELECT event_id FROM ad_conversion_sends WHERE rule_id = $1`, rule).Scan(&orderID); err != nil {
		t.Fatal(err)
	}

	// A partial refund: the conversion's value becomes what is left.
	owner.must(201, "POST", tx, map[string]any{"kind": "refund", "amount_minor": 2000, "currency": "USD", "source_id": "re_1", "refund_of": "in_1", "user_id": "u1"})
	if n, err := adconv.MatchAdjustments(ctx, e.pool, ws); err != nil || n != 1 {
		t.Fatalf("match adjustments: %d %v", n, err)
	}
	if n, _ := adconv.MatchAdjustments(ctx, e.pool, ws); n != 0 {
		t.Fatalf("a refund is queued once: %d", n)
	}
	if res, err := sender.AdjustRule(ctx, ws, rule); err != nil || res.Sent != 1 {
		t.Fatalf("adjust: %+v %v", res, err)
	}
	up := uploads()
	// A rule made by hand says nothing about the customer type.
	if !strings.HasPrefix(up[0], "/v1/events:ingest") || strings.Contains(up[0], "customerType") {
		t.Fatalf("the conversion should go through the Data Manager API: %s", up[0])
	}
	var transport string
	if err := e.pool.QueryRow(ctx, `SELECT transport FROM ad_conversion_sends WHERE rule_id = $1`, rule).Scan(&transport); err != nil || transport != "data_manager" {
		t.Fatalf("transport %s %v", transport, err)
	}
	last := up[len(up)-1]
	for _, want := range []string{"/v1/events:ingest", `"conversionValue":30`, `"transactionId":"` + orderID + `"`, `"lastUpdatedTimestamp"`,
		`"productDestinationId":"42"`} {
		if !strings.Contains(last, want) {
			t.Fatalf("restatement lacks %s: %s", want, last)
		}
	}

	// The rest refunded: the conversion is taken away.
	owner.must(201, "POST", tx, map[string]any{"kind": "refund", "amount_minor": 3000, "currency": "USD", "source_id": "re_2", "refund_of": "in_1", "user_id": "u1"})
	if n, err := adconv.MatchAdjustments(ctx, e.pool, ws); err != nil || n != 1 {
		t.Fatalf("second refund: %d %v", n, err)
	}
	if res, err := sender.AdjustRule(ctx, ws, rule); err != nil || res.Sent != 1 {
		t.Fatalf("retract: %+v %v", res, err)
	}
	up = uploads()
	if last = up[len(up)-1]; !strings.Contains(last, ":uploadConversionAdjustments") || !strings.Contains(last, `"adjustmentType":"RETRACTION"`) ||
		!strings.Contains(last, `"orderId":"`+orderID+`"`) || strings.Contains(last, "restatementValue") {
		t.Fatalf("retraction: %s", last)
	}
	var sent int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM ad_conversion_adjustments WHERE brand_id = $1 AND status = 'sent'`, brand).Scan(&sent); err != nil || sent != 2 {
		t.Fatalf("adjustments sent: %d %v", sent, err)
	}

	// The sent event can be an order linked to a Stripe charge or the
	// payment itself. Two plugin merchants can use the same raw charge ID.
	const plugin = "plugin_example__billing"
	const first = "1f0a8760-1e3d-4fb6-ae10-e595deec60c0"
	const second = "2e4e7b56-c281-4c6e-bb65-4045cf535c11"
	now := time.Now()
	// A backend refund supplies only the raw charge ID. Restate the value
	// using the same payment and transaction ID Google already received.
	const rawID = "example-charge"
	scoped := first + ":id:" + rawID
	if _, err := e.pool.Exec(ctx, `INSERT INTO transactions (workspace_id,brand_id,record_id,kind,amount_minor,currency,brand_currency,source,source_id,occurred_at)
		VALUES ($1,$2,$3,'payment',10000,'USD','USD',$4,$5,$6)`, ws, brand, ana, plugin, scoped, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	charge := plugin + ":charge:" + brand + ":" + scoped
	if _, err := e.pool.Exec(ctx, `INSERT INTO customer_events (workspace_id,brand_id,record_id,kind,name,source,properties,message_id,occurred_at)
		VALUES ($1,$2,$3,'track','payment.succeeded',$4,$5,$6,$7)`, ws, brand, ana, plugin,
		map[string]any{"payment_id": rawID, "payment_source_id": scoped, "amount_minor": 10000, "currency": "USD"}, charge, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if n, err := adconv.Match(ctx, e.pool, ws); err != nil || n != 1 {
		t.Fatalf("match plugin conversion: %d %v", n, err)
	}
	if res, err := sender.SendRule(ctx, ws, rule); err != nil || res.Sent != 1 {
		t.Fatalf("send plugin conversion: %+v %v", res, err)
	}
	up = uploads()
	if last = up[len(up)-1]; !strings.Contains(last, `"conversionValue":100`) {
		t.Fatalf("plugin conversion: %s", last)
	}
	owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "track", "userId": "u1", "event": "payment.refunded",
		"messageId": "example-backend-refund", "properties": map[string]any{"payment_id": rawID, "amount_minor": 2000, "currency": "USD"}})
	if n, err := adconv.MatchAdjustments(ctx, e.pool, ws); err != nil || n != 1 {
		t.Fatalf("match raw refund: %d %v", n, err)
	}
	if res, err := sender.AdjustRule(ctx, ws, rule); err != nil || res.Sent != 1 {
		t.Fatalf("send raw refund adjustment: %+v %v", res, err)
	}
	up = uploads()
	if last = up[len(up)-1]; !strings.Contains(last, `"conversionValue":80`) || !strings.Contains(last, `"transactionId":"`+charge+`"`) {
		t.Fatalf("plugin conversion restatement: %s", last)
	}

	want := map[string]int64{}
	for _, tc := range []struct {
		provider, sourceID, refundID string
		amount                       int64
		legacy                       bool
	}{
		{"stripe", "ch_example", "rf_example", 2000, false},
		{"stripe", "ch_card_example", "rf_card_example", 5000, false},
		{"stripe", "ch_null_example", "rf_null_example", 5000, false},
		{plugin, first + ":id:123", first + ":id:refund-123", 5000, true},
		{plugin, second + ":id:123", second + ":id:refund-123", 1000, false},
	} {
		if _, err := e.pool.Exec(ctx, `INSERT INTO transactions (workspace_id,brand_id,record_id,kind,amount_minor,currency,brand_currency,source,source_id,occurred_at)
			VALUES ($1,$2,$3,'payment',5000,'USD','USD',$4,$5,$6)`, ws, brand, ana, tc.provider, tc.sourceID, now); err != nil {
			t.Fatal(err)
		}
		charge := tc.provider + ":charge:" + brand + ":" + tc.sourceID
		refund := tc.provider + ":refund:" + brand + ":" + tc.refundID
		name, source, message := "payment.succeeded", tc.provider, charge
		refundProps := map[string]any{"amount_minor": tc.amount, "payment_id": "123"}
		chargeProps := map[string]any{"payment_id": "123"}
		switch {
		case tc.sourceID == "ch_example":
			name, source, message = "order_completed", "api", "example-order-with-different-id"
			chargeProps = map[string]any{"order_id": "example-order", "outflare_payment": charge}
			refundProps["payment_id"] = tc.sourceID
		case tc.provider == "stripe":
			name, source, message = "invoice_paid", "api", "example-invoice-"+tc.sourceID
			chargeProps = map[string]any{"payment_id": tc.sourceID, "payment_source_id": nil}
			if tc.sourceID == "ch_card_example" {
				chargeProps["payment_source_id"] = "card_example"
			}
			refundProps["payment_id"] = tc.sourceID
		case !tc.legacy:
			chargeProps["payment_source_id"] = tc.sourceID
			refundProps["payment_source_id"] = tc.sourceID
		}
		paymentBody, _ := json.Marshal(chargeProps)
		refundBody, _ := json.Marshal(refundProps)
		var row string
		if err := e.pool.QueryRow(ctx, `INSERT INTO customer_events (workspace_id,brand_id,record_id,kind,name,source,properties,message_id,occurred_at)
			VALUES ($1,$2,$3,'track',$4,$5,$6,$7,$8) RETURNING id`, ws, brand, ana, name, source, paymentBody, message, now).Scan(&row); err != nil {
			t.Fatal(err)
		}
		if _, err := e.pool.Exec(ctx, `INSERT INTO ad_conversion_sends (workspace_id,brand_id,rule_id,record_id,event_row_id,event_id,occurred_at,status,value_micros,currency)
			VALUES ($1,$2,$3,$4,$5,$6,$7,'sent',50000000,'USD')`, ws, brand, rule, ana, row, message, now); err != nil {
			t.Fatal(err)
		}
		if _, err := e.pool.Exec(ctx, `INSERT INTO customer_events (workspace_id,brand_id,record_id,kind,name,source,properties,message_id,occurred_at)
			VALUES ($1,$2,$3,'track','payment.refunded',$4,$5,$6,$7)`, ws, brand, ana, tc.provider, refundBody, refund, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		want[message] = (5000 - tc.amount) * 10000
	}
	if n, err := adconv.MatchAdjustments(ctx, e.pool, ws); err != nil || n != int64(len(want)) {
		t.Fatalf("match billing adjustments: %d %v", n, err)
	}
	for eventID, value := range want {
		var actual int64
		var kind string
		if err := e.pool.QueryRow(ctx, `SELECT COALESCE(a.value_micros,0),a.kind FROM ad_conversion_adjustments a JOIN ad_conversion_sends s
			ON s.workspace_id=a.workspace_id AND s.id=a.send_id WHERE a.workspace_id=$1 AND a.brand_id=$2 AND s.event_id=$3`, ws, brand, eventID).
			Scan(&actual, &kind); err != nil || actual != value || (kind == "retraction") != (value == 0) {
			t.Fatalf("adjustment for %s: got %s %d, want value %d, error %v", eventID, kind, actual, value, err)
		}
	}
}
