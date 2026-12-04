package api_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/outflareai/outflare/engine/internal/attribution"
)

func TestPaymentContractWorkspaceRefundFollowsBuyerBrand(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	ctx := t.Context()
	base := "/v1/workspaces/" + ws
	other := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Store B"})["id"].(string)
	buyer := owner.must(200, "POST", base+"/customer-events", map[string]any{
		"type": "identify", "brand_id": other, "userId": "buyer-b",
	})["results"].([]any)[0].(map[string]any)["record_id"]
	refund := map[string]any{"type": "refund", "customer_id": "buyer-b", "external_id": "R-B",
		"refund_of": "O-B", "payment_references": []string{"P-B"}, "amount_cents": 2000, "currency": "USD"}
	received := owner.must(200, "POST", base+"/partner-refunds", refund)
	var brand string
	var payment *string
	if err := e.pool.QueryRow(ctx, `SELECT brand_id::text,payment_id::text FROM transactions WHERE workspace_id=$1 AND source_id='R-B'`, ws).
		Scan(&brand, &payment); err != nil || brand != other || payment != nil {
		t.Fatalf("early refund brand and payment: %s %v (%v), buyer=%v, response=%v", brand, payment, err, buyer, received)
	}
	owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "track", "event": "payment.succeeded",
		"userId": "buyer-b", "messageId": "payment-b", "properties": map[string]any{"payment_id": "P-B", "amount_minor": 10000, "currency": "USD"}})
	var paid string
	if err := e.pool.QueryRow(ctx, `SELECT id::text FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND record_id=$3 AND source_id='P-B'`,
		ws, other, buyer).Scan(&paid); err != nil {
		t.Fatalf("workspace payment should use its buyer's brand: %v", err)
	}
	var refunds, defaultBrand int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE brand_id=$2 AND payment_id=$3),
		count(*) FILTER (WHERE brand_id=outflare_first_brand($1)) FROM transactions WHERE workspace_id=$1 AND kind='refund'`,
		ws, other, paid).Scan(&refunds, &defaultBrand); err != nil || refunds != 1 || defaultBrand != 0 {
		t.Fatalf("refunds linked in B = %d, placed in default brand = %d (%v)", refunds, defaultBrand, err)
	}
	delete(refund, "customer_id")
	refund["external_id"], refund["refund_of"], refund["payment_references"] = "R-unknown", "unknown-order", []string{}
	if v := owner.must(200, "POST", base+"/partner-refunds", refund); v["reason"] != "payment_review" {
		t.Fatalf("unscoped refund: %v", v)
	}
	held := owner.must(200, "GET", base+"/partner-refunds", nil)["data"].([]any)
	if len(held) != 1 || held[0].(map[string]any)["request"].(map[string]any)["external_id"] != "R-unknown" {
		t.Fatalf("refund report retained in log: %v", held)
	}
	var firstBrand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&firstBrand); err != nil {
		t.Fatal(err)
	}
	refund["external_id"], refund["refund_of"], refund["record_id"] = "R-conflict", "P-B", buyer
	if v := owner.must(200, "POST", "/v1/brands/"+firstBrand+"/partner-conversions", refund); v["reason"] != "payment_review" {
		t.Fatalf("explicit brand conflicts with the buyer: %v", v)
	}
}

func TestPaymentContractQualifiedAliasAppliesToAmountMatch(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	ctx := t.Context()
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	events := "/v1/workspaces/" + ws + "/customer-events"
	owner.must(200, "POST", events, map[string]any{"type": "identify", "userId": "buyer"})
	const a = "00000000-0000-4000-8000-000000000011:id:P-82"
	const b = "00000000-0000-4000-8000-000000000012:id:P-82"
	at := time.Now().Add(-time.Hour).Format(time.RFC3339)
	owner.must(201, "POST", "/v1/brands/"+brand+"/transactions", map[string]any{"kind": "payment", "source_id": a,
		"reference_ids": []string{"P-82"}, "amount_minor": 10000, "currency": "USD", "user_id": "buyer", "occurred_at": at})
	v := owner.must(200, "POST", events, map[string]any{"type": "track", "event": "Order Completed", "userId": "buyer",
		"messageId": "order-b", "timestamp": at, "properties": map[string]any{"order_id": "O-B", "payment_id": b, "revenue": 100, "currency": "USD"}})
	if v["accepted"] != float64(1) {
		t.Fatalf("merchant B order: %v", v)
	}
	var count, total int
	if err := e.pool.QueryRow(ctx, `SELECT count(*),sum(amount_minor) FROM transactions WHERE workspace_id=$1 AND brand_id=$2
		AND kind='payment' AND status='succeeded'`, ws, brand).Scan(&count, &total); err != nil || count != 2 || total != 20000 {
		t.Fatalf("merchant-qualified receipts: %d payments, %d total (%v)", count, total, err)
	}
}

func TestPaymentContractRefundsIdentifyMoneyInEitherOrder(t *testing.T) {
	for _, eventFirst := range []bool{true, false} {
		name := "formal first"
		if eventFirst {
			name = "message first"
		}
		t.Run(name, func(t *testing.T) {
			e := freshEnv(t)
			owner, ws := setupOwner(t, e.h)
			ctx := t.Context()
			var brand string
			if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
				t.Fatal(err)
			}
			base := "/v1/workspaces/" + ws
			path := "/v1/brands/" + brand + "/transactions"
			program := owner.must(201, "POST", base+"/partner-programs", map[string]any{"name": "Affiliates", "kind": "affiliate",
				"sales_source": "transactions", "auto_approve": true, "hold_days": 0})["id"].(string)
			partner := owner.must(201, "POST", base+"/partners", map[string]any{"program": program,
				"email": "partner@example.com", "code": "partner"})["id"].(string)
			owner.must(201, "POST", base+"/partner-conversions", map[string]any{"type": "signup", "program": program,
				"customer_id": "buyer", "ref": "partner"})
			payment := owner.must(201, "POST", path, map[string]any{"kind": "payment", "source_id": "O-41",
				"amount_minor": 10000, "currency": "USD", "user_id": "buyer"})["id"].(string)
			sendEvent := func(id string) {
				owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "track", "event": "Order Refunded",
					"userId": "buyer", "messageId": id, "properties": map[string]any{"order_id": "O-41", "amount": 20}})
			}
			sendRefund := func(id string, code int) {
				owner.must(code, "POST", path, map[string]any{"kind": "refund", "source_id": id, "refund_of": "O-41",
					"amount_minor": 2000, "currency": "USD", "user_id": "buyer"})
			}
			if eventFirst {
				sendEvent("message-one")
				sendRefund("R-1", 200)
			} else {
				sendRefund("R-1", 201)
				sendEvent("message-one")
			}
			sendRefund("R-1", 200)
			sendEvent("message-one")
			e.runCRMImports(t)
			check := func(wantRefunds, wantNet, wantCommission int) {
				t.Helper()
				assertPaymentContractTotals(t, e, ws, brand, payment, 1, wantRefunds, wantNet)
				var stats map[string]any
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					stats = owner.must(200, "GET", base+"/partners/"+partner, nil)["stats"].(map[string]any)
					if stats["approved_cents"] == float64(wantCommission) && stats["sales_cents"] == float64(wantNet) {
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
				t.Fatalf("commission after %d refunds = %v, want %d net commission and %d net sales", wantRefunds, stats, wantCommission, wantNet)
			}
			check(1, 8000, 1600)
			sendRefund("R-2", 201)
			check(2, 6000, 1200)
			sendEvent("ambiguous-message")
			check(2, 6000, 1200)
			setup := owner.must(200, "GET", "/v1/brands/"+brand+"/developer-setup", nil)
			reviews := setup["match_reviews"].([]any)
			if len(reviews) != 1 {
				t.Fatalf("review should retain the ambiguous report: %v", reviews)
			}
			review := reviews[0].(map[string]any)
			candidates := review["candidates"].([]any)
			if len(candidates) != 2 {
				t.Fatalf("refund candidates: %v", candidates)
			}
			owner.must(200, "POST", "/v1/brands/"+brand+"/developer-setup/merge-duplicates", map[string]any{
				"report_id": review["report"].(map[string]any)["id"], "candidate_id": candidates[0].(map[string]any)["id"],
			})
			check(2, 6000, 1200)
		})
	}
}

func TestPaymentContractDirectEventsWakeEarlyRefund(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	ctx := t.Context()
	base := "/v1/workspaces/" + ws
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	buyer := owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "identify", "userId": "buyer"})
	recordID := buyer["results"].([]any)[0].(map[string]any)["record_id"]
	now := time.Now().UTC()
	if _, err := e.pool.Exec(ctx, `INSERT INTO site_sessions (brand_id,workspace_id,record_id,anonymous_id,started_at,utm_source,utm_medium)
		VALUES ($1,$2,$3,'example-buyer',$4,'google','cpc')`, brand, ws, recordID, now.Add(-3*time.Hour)); err != nil {
		t.Fatal(err)
	}
	event := func(name, message string, amount int, at time.Time) map[string]any {
		return map[string]any{"type": "track", "event": name, "userId": "buyer", "messageId": message,
			"timestamp": at.Format(time.RFC3339), "properties": map[string]any{"payment_id": "P-82", "amount_minor": amount, "currency": "USD"}}
	}
	refund := event("payment.refunded", "refund-message", 2000, now.Add(-time.Hour))
	pay := event("payment.succeeded", "payment-message", 10000, now.Add(-2*time.Hour))
	owner.must(200, "POST", base+"/customer-events", refund)
	assertPaymentContractTotals(t, e, ws, brand, "", 0, 0, 0)
	owner.must(200, "POST", base+"/customer-events", pay)
	for _, message := range []map[string]any{refund, pay} {
		if r := owner.must(200, "POST", base+"/customer-events", message); r["duplicate"] != float64(1) {
			t.Fatalf("message replay: %v", r)
		}
	}
	assertPaymentContractTotals(t, e, ws, brand, "", 1, 1, 8000)
	runner := &attribution.Runner{Pool: e.pool, Log: slog.New(slog.DiscardHandler), Settle: time.Minute}
	if _, _, err := runner.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	var net, retained int
	if err := e.pool.QueryRow(ctx, `SELECT
		(SELECT COALESCE(sum(c.value_minor),0) FROM attribution_conversions c JOIN attribution_credits a ON a.event_id=c.event_id
			WHERE c.workspace_id=$1 AND c.brand_id=$2 AND a.model='last_non_direct' AND a.channel='paid_ads'),
		(SELECT count(*) FROM customer_events WHERE workspace_id=$1 AND brand_id=$2
			AND name IN ('payment.reported','payment.refund_reported'))`, ws, brand).Scan(&net, &retained); err != nil || net != 8000 || retained != 2 {
		t.Fatalf("channel revenue = %d, original reports = %d (%v)", net, retained, err)
	}
}

func TestPaymentContractStripeHistoryUsesUniqueAmountMatch(t *testing.T) {
	e := freshEnv(t)
	e.integrations.Client.BaseURLs["stripe"] = fakeStripe(t, 10000).URL
	owner, ws := setupOwner(t, e.h)
	ctx := t.Context()
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	base := "/v1/workspaces/" + ws
	owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "identify", "userId": "u_ann",
		"traits": map[string]any{"email": "ann@acme.example"}})
	payment := owner.must(201, "POST", "/v1/brands/"+brand+"/transactions", map[string]any{"kind": "payment",
		"source_id": "O-41", "user_id": "u_ann", "amount_minor": 10000, "currency": "USD",
		"occurred_at": time.Unix(1767225600, 0).UTC().Add(time.Minute).Format(time.RFC3339)})["id"].(string)
	connection := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "stripe", "credentials": map[string]string{"api_key": "rk_test_key"}})["id"].(string)
	if err := e.srv.SyncPayments(ctx, ws, connection); err != nil {
		t.Fatal(err)
	}
	var matched bool
	var paid, gross int
	if err := e.pool.QueryRow(ctx, `SELECT
		(SELECT reference_ids @> ARRAY['ch_1'] FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND id=$3::uuid),
		count(*),sum((properties->>'amount_minor')::int) FROM customer_events
		WHERE workspace_id=$1 AND brand_id=$2 AND name='payment.succeeded'
		AND (properties->>'payment_transaction_id'=$3::text OR properties->>'payment_id'='ch_1')`, ws, brand, payment).
		Scan(&matched, &paid, &gross); err != nil || !matched || paid != 1 || gross != 10000 {
		t.Fatalf("first Stripe import: alias %t, %d receipts, gross %d (%v)", matched, paid, gross, err)
	}
	runner := &attribution.Runner{Pool: e.pool, Log: slog.New(slog.DiscardHandler), Settle: time.Minute}
	if _, _, err := runner.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	var attributed int
	if err := e.pool.QueryRow(ctx, `SELECT COALESCE(sum(c.value_minor),0) FROM attribution_conversions c
		JOIN customer_events e ON e.id=c.event_id AND e.workspace_id=c.workspace_id
		WHERE c.workspace_id=$1 AND c.brand_id=$2 AND c.name='payment.succeeded'
		AND e.properties->>'payment_transaction_id'=$3`, ws, brand, payment).Scan(&attributed); err != nil || attributed != 10000 {
		t.Fatalf("first Stripe import attributed income = %d (%v)", attributed, err)
	}
}

func TestPaymentContractHistoricalAmbiguityWaitsForSelection(t *testing.T) {
	e := freshEnv(t)
	e.integrations.Client.BaseURLs["stripe"] = fakeStripe(t, 10000).URL
	owner, ws := setupOwner(t, e.h)
	ctx := t.Context()
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	base := "/v1/workspaces/" + ws
	path := "/v1/brands/" + brand
	owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "identify", "userId": "u_ann",
		"traits": map[string]any{"email": "ann@acme.example"}})
	for _, id := range []string{"O-41", "O-42"} {
		owner.must(201, "POST", path+"/transactions", map[string]any{"kind": "payment", "source_id": id, "user_id": "u_ann",
			"amount_minor": 10000, "currency": "USD", "occurred_at": time.Unix(1767225600, 0).UTC().Add(time.Minute).Format(time.RFC3339)})
	}
	connection := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "stripe",
		"credentials": map[string]string{"api_key": "rk_test_key"}})["id"].(string)
	if err := e.srv.SyncPayments(ctx, ws, connection); err != nil {
		t.Fatal(err)
	}
	reviews := owner.must(200, "GET", path+"/developer-setup", nil)["match_reviews"].([]any)
	if len(reviews) != 1 {
		t.Fatalf("ambiguous Stripe report: %v", reviews)
	}
	review := reviews[0].(map[string]any)
	report := review["report"].(map[string]any)
	candidates := review["candidates"].([]any)
	if report["source_id"] != "ch_1" || report["status"] != "pending" || len(candidates) != 2 {
		t.Fatalf("review: %v", review)
	}
	assertPaymentContractTotals(t, e, ws, brand, report["id"].(string), 0, 0, 0)
	selected := candidates[0].(map[string]any)
	owner.must(200, "POST", path+"/developer-setup/merge-duplicates", map[string]any{"report_id": report["id"], "candidate_id": selected["id"]})
	if v := owner.must(200, "POST", path+"/transactions", map[string]any{"kind": "payment", "source_id": "ch_1",
		"amount_minor": 10000, "currency": "USD", "user_id": "u_ann"}); v["id"] != selected["id"] {
		t.Fatalf("selected historical match: %v", v)
	}
	// The test provider also delivered a real $10 refund of ch_1. It
	// waited for the same choice and now reduces the selected payment.
	assertPaymentContractTotals(t, e, ws, brand, selected["id"].(string), 1, 1, 9000)
}

func TestPaymentContractRestoreKeepsFinancialLinks(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	ctx := t.Context()
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	base := "/v1/brands/" + brand
	program := owner.must(201, "POST", base+"/partner-programs", map[string]any{"name": "Affiliates", "kind": "affiliate"})["id"]
	owner.must(201, "POST", base+"/partners", map[string]any{"program": program, "email": "partner@example.com", "code": "partner"})
	owner.must(201, "POST", base+"/partner-conversions", map[string]any{"type": "signup", "program": program, "customer_id": "buyer", "ref": "partner"})
	sale := owner.must(201, "POST", base+"/partner-conversions", map[string]any{"type": "sale", "program": program, "customer_id": "buyer",
		"external_id": "P-82", "amount_cents": 10000, "currency": "USD"})["conversion"].(map[string]any)
	refund := owner.must(201, "POST", base+"/partner-conversions", map[string]any{"type": "refund", "program": program,
		"external_id": "R-1", "refund_of": "P-82", "amount_cents": 2000})["conversion"].(map[string]any)
	payment, returned := sale["payment_id"].(string), refund["refund_transaction_id"].(string)
	assertPaymentContractTotals(t, e, ws, brand, payment, 1, 1, 8000)
	deletion := owner.must(200, "POST", base+"/transactions/"+payment+"/delete", nil)["id"].(string)
	jobs := func() int {
		t.Helper()
		var n int
		if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workspace_id=$1 AND kind='partners.billing_conversion'`, ws).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	queued := jobs()
	owner.must(200, "POST", base+"/recently-deleted/"+deletion+"/restore", nil)
	if v := owner.must(200, "GET", base+"/transactions/"+returned, nil); v["payment_id"] != payment {
		t.Fatalf("restored refund link: %v", v)
	}
	if v := owner.must(200, "GET", base+"/developer-setup", nil); len(v["unmatched_refunds"].([]any)) != 0 {
		t.Fatalf("restored refund appears as unmatched: %v", v["unmatched_refunds"])
	}
	var conversions int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM partner_conversions WHERE workspace_id=$1 AND brand_id=$2 AND payment_id=$3`, ws, brand, payment).
		Scan(&conversions); err != nil || conversions != 2 || jobs() != queued {
		t.Fatalf("restored partner links = %d, queued %d -> %d (%v)", conversions, queued, jobs(), err)
	}
	assertPaymentContractTotals(t, e, ws, brand, payment, 1, 1, 8000)
}

func assertPaymentContractTotals(t *testing.T, e *env, ws, brand, pay string, wantPaid, wantRefunds, wantNet int) {
	t.Helper()
	var paid, refunds, net int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE name='payment.succeeded'),
		count(*) FILTER (WHERE name='payment.refunded'),COALESCE(sum(CASE WHEN name='payment.refunded' THEN -1 ELSE 1 END *
			(properties->>'amount_minor')::int),0)
		FROM customer_events WHERE workspace_id=$1 AND brand_id=$2 AND name IN ('payment.succeeded','payment.refunded')
		AND ($3='' OR properties->>'payment_transaction_id'=$3)`, ws, brand, pay).Scan(&paid, &refunds, &net); err != nil || paid != wantPaid || refunds != wantRefunds || net != wantNet {
		t.Fatalf("financial events = %d payments, %d refunds, net %d; want %d, %d, %d (%v)", paid, refunds, net, wantPaid, wantRefunds, wantNet, err)
	}
}
