package api_test

import (
	"context"
	"testing"
	"time"
)

func TestLedgerPaymentIdentity(t *testing.T) {
	for _, orderFirst := range []bool{true, false} {
		name := "API first without a buyer"
		if orderFirst {
			name = "order first"
		}
		t.Run(name, func(t *testing.T) {
			e := freshEnv(t)
			owner, ws := setupOwner(t, e.h)
			ctx := context.Background()
			var brand string
			if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
				t.Fatal(err)
			}
			base := "/v1/workspaces/" + ws
			ledger := "/v1/brands/" + brand + "/transactions"
			conversions := base + "/partner-conversions"
			program := owner.must(201, "POST", base+"/partner-programs", map[string]any{
				"name": "Affiliates", "kind": "affiliate", "landing_url": "https://store.example/",
				"sales_source": "transactions", "auto_approve": true, "hold_days": 0,
			})["id"].(string)
			partner := owner.must(201, "POST", base+"/partners", map[string]any{
				"program": "affiliates", "email": "partner@example.com", "code": "partner",
			})["id"].(string)
			owner.must(201, "POST", conversions, map[string]any{"type": "signup", "customer_id": "buyer", "ref": "partner"})

			// Both order and payment references survive an early refund.
			before := map[string]any{"kind": "refund", "source_id": "R-1", "refund_of": "O-41",
				"payment_references": []string{"P-82"}, "amount_minor": 1000, "currency": "USD"}
			order := map[string]any{"type": "track", "event": "Order Completed", "userId": "buyer", "messageId": "order-message",
				"timestamp":  time.Now().Add(-time.Hour).UTC().Format(time.RFC3339),
				"properties": map[string]any{"order_id": "O-41", "payment_id": "P-82", "revenue": 100, "currency": "USD"}}
			pay := map[string]any{"kind": "payment", "source_id": "P-82", "amount_minor": 10000, "currency": "USD"}
			if orderFirst {
				if v := owner.must(201, "POST", ledger, before); v["payment_id"] != nil {
					t.Fatalf("refund matched a payment before it arrived: %v", v)
				}
				owner.must(200, "POST", base+"/customer-events", order)
				pay["amount_minor"] = 10800
				v := owner.must(200, "POST", ledger, pay)
				if v["source_id"] != "O-41" || v["amount_minor"] != float64(10000) {
					t.Fatalf("the native order's ID and amount should be first: %v", v)
				}
			} else {
				pendingBuyer := owner.must(201, "POST", ledger, pay)
				if v := owner.must(201, "POST", ledger, before); v["payment_id"] != pendingBuyer["id"] || v["record_id"] != nil {
					t.Fatalf("refund should link to the payment before its buyer is known: %v", v)
				}
				order["properties"].(map[string]any)["revenue"] = 108
				owner.must(200, "POST", base+"/customer-events", order)
			}
			payment := owner.must(200, "POST", ledger, map[string]any{"kind": "payment", "source_id": "O-41",
				"amount_minor": 10800, "currency": "USD", "user_id": "buyer"})
			if payment["amount_minor"] != float64(10000) || payment["record_id"] == nil {
				t.Fatalf("payment amount or payer: %v", payment)
			}

			report := map[string]any{"type": "sale", "customer_id": "buyer", "external_id": "reported-sale",
				"program": program, "payment_references": []string{"P-82"}, "amount_cents": 10800, "currency": "USD"}
			sale := owner.must(201, "POST", conversions, report)["conversion"].(map[string]any)
			if sale["external_id"] != "reported-sale" || sale["payment_id"] != payment["id"] || sale["amount_cents"] != float64(10000) {
				t.Fatalf("partner sale: %v", sale)
			}
			if dup := owner.must(200, "POST", conversions, report); dup["duplicate"] != true {
				t.Fatalf("sale replay: %v", dup)
			}
			after := map[string]any{"type": "track", "event": "Order Refunded", "userId": "buyer", "messageId": "refund-message",
				"properties": map[string]any{"payment_id": "P-82", "refund_id": "R-2", "amount": 10, "currency": "USD"}}
			if !orderFirst {
				after["event"] = "payment.refunded"
				after["properties"] = map[string]any{"payment_id": "P-82", "refund_id": "R-2", "amount_minor": 1000, "currency": "USD"}
			}
			owner.must(200, "POST", base+"/customer-events", after)
			owner.must(200, "POST", ledger, map[string]any{"kind": "refund", "source_id": "R-2", "refund_of": "O-41",
				"amount_minor": 1000, "currency": "USD", "user_id": "buyer"})
			e.runCRMImports(t)

			var payments, refunds, sales, reversals, net int
			if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE name='payment.succeeded'),
				count(*) FILTER (WHERE name='payment.refunded'),
				COALESCE(sum((properties->>'amount_minor')::int * CASE WHEN name='payment.refunded' THEN -1 ELSE 1 END),0)
				FROM customer_events WHERE workspace_id=$1 AND brand_id=$2 AND properties->>'payment_transaction_id'=$3`,
				ws, brand, payment["id"]).Scan(&payments, &refunds, &net); err != nil || payments != 1 || refunds != 2 || net != 8000 {
				t.Fatalf("revenue: %d payments, %d refunds, net %d (%v)", payments, refunds, net, err)
			}
			var ledgerRows int
			if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM transactions WHERE workspace_id=$1 AND brand_id=$2`, ws, brand).
				Scan(&ledgerRows); err != nil || ledgerRows != 3 {
				t.Fatalf("ledger rows = %d (%v)", ledgerRows, err)
			}
			for range 250 {
				if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE type='sale'),
					count(*) FILTER (WHERE type='refund' AND refund_transaction_id IS NOT NULL)
					FROM partner_conversions WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3 AND payment_id=$4`,
					ws, brand, program, payment["id"]).Scan(&sales, &reversals); err != nil {
					t.Fatal(err)
				}
				if sales == 1 && reversals == 2 {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			stats := owner.must(200, "GET", base+"/partners/"+partner, nil)["stats"].(map[string]any)
			if sales != 1 || reversals != 2 || stats["approved_cents"] != float64(1600) || stats["sales_cents"] != float64(8000) {
				t.Fatalf("commission: %d sales and %d reversals, stats: %v", sales, reversals, stats)
			}
		})
	}
}

func TestLedgerPaymentReferenceConflict(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	ctx := context.Background()
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	ledger := "/v1/brands/" + brand + "/transactions"
	pay := map[string]any{"kind": "payment", "source_id": "O-41", "amount_minor": 10000, "currency": "USD"}
	owner.must(201, "POST", ledger, pay)
	pay["source_id"] = "P-82"
	owner.must(201, "POST", ledger, pay)
	pay["source_id"], pay["reference_ids"] = "backend-report", []string{"O-41", "P-82"}
	owner.must(400, "POST", ledger, pay)
	var conflicts, payments int
	if err := e.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM audit_events WHERE workspace_id=$1 AND action='transaction.reference_conflict' AND target_id=$2),
		(SELECT count(*) FROM transactions WHERE workspace_id=$1 AND brand_id=$2::uuid AND kind='payment')`, ws, brand).
		Scan(&conflicts, &payments); err != nil || conflicts != 1 || payments != 2 {
		t.Fatalf("conflicts = %d, payments = %d (%v)", conflicts, payments, err)
	}
}

func TestLedgerPaymentUsesExistingIdentityOnFirstStripeSync(t *testing.T) {
	e := freshEnv(t)
	e.integrations.Client.BaseURLs["stripe"] = fakeStripe(t).URL
	owner, ws := setupOwner(t, e.h)
	ctx := t.Context()
	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	base := "/v1/workspaces/" + ws
	owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "identify", "userId": "u_ann",
		"traits": map[string]any{"email": "ann@acme.example"}})
	payment := owner.must(201, "POST", "/v1/brands/"+brand+"/transactions", map[string]any{
		"kind": "payment", "source_id": "O-41", "reference_ids": []string{"ch_2"}, "user_id": "u_ann",
		"amount_minor": 4900, "currency": "USD",
	})
	i := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "stripe", "credentials": map[string]string{"api_key": "rk_test_key"}})
	if err := e.srv.SyncPayments(ctx, ws, i["id"].(string)); err != nil {
		t.Fatal(err)
	}
	var payments, refunds, net int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE name='payment.succeeded'),
		count(*) FILTER (WHERE name='payment.refunded'),
		COALESCE(sum((properties->>'amount_minor')::int * CASE WHEN name='payment.refunded' THEN -1 ELSE 1 END),0)
		FROM customer_events WHERE workspace_id=$1 AND brand_id=$2 AND properties->>'payment_transaction_id'=$3`,
		ws, brand, payment["id"]).Scan(&payments, &refunds, &net); err != nil || payments != 1 || refunds != 1 || net != 0 {
		t.Fatalf("first Stripe sync: %d payments, %d refunds, net %d (%v)", payments, refunds, net, err)
	}
}
