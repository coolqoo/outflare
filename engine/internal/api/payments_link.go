package api

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/customers"
	"github.com/outflareai/outflare/engine/internal/fxrates"
)

// One payment counts once, whichever way it arrives (docs/transactions.md,
// "One payment, counted once"): a billing connector's charge, a transaction
// sent to the API, or an Order Completed event with revenue. Each becomes
// one transaction and one payment.succeeded event, which is what revenue,
// attribution and the conversions sent to ad networks count.

const (
	// paymentWindow is how far apart the same person's payments of the
	// same amount and currency, from two different sources, can be and
	// still be taken as one payment when they share no id.
	paymentWindow = 15 * time.Minute
	// resentAfter is how far apart the same payment id can arrive again
	// from the same source and still be a retry, not another payment
	// sent under an id that was already used.
	resentAfter = 24 * time.Hour
	// paymentLink is the property an order event carries once it is
	// counted as a payment: that payment.succeeded event's message id.
	paymentLink = "outflare_payment"
	// orderSource is the transactions source of payments read from order
	// events.
	orderSource = "events"
)

// orderEvents are the event names (as stored) that are a completed order,
// and refundEvents those that give one back.
var (
	orderEvents  = map[string]bool{"order_completed": true}
	refundEvents = map[string]bool{"order_refunded": true}
)

// refundLink is the property an Order Refunded event carries once it is
// saved as a refund: that refund's transaction id.
const refundLink = "outflare_refund"

// The IDs on a stored order and the payment event keys it can point to.
const orderReferencesSQL = `e.properties->>'order_id',e.properties->>'orderId',e.properties->>'payment_id',e.properties->>'transaction_id'`
const orderPaymentLinksSQL = `'payment:' || t.brand_id::text || ':' || t.source_id,
	t.source || ':charge:' || t.source_id, t.source || ':charge:' || t.brand_id::text || ':' || t.source_id`

// paymentMessageID is the message id of the payment.succeeded (or, for a
// refund, payment.refunded) event of a transaction: a billing
// connector's own, as its sync records it, or one per brand and source id.
func paymentMessageID(brand, source, kind, sourceID string) string {
	refund := kind == "refund" || kind == "chargeback"
	if plugins.IsID(source) {
		if refund {
			return source + ":refund:" + brand + ":" + sourceID
		}
		return source + ":charge:" + brand + ":" + sourceID
	}
	if source != "api" && source != orderSource {
		if refund {
			return source + ":refund:" + sourceID
		}
		return source + ":charge:" + sourceID
	}
	if refund {
		return "refund:" + brand + ":" + sourceID
	}
	return "payment:" + brand + ":" + sourceID
}

// Billing event keys include the owning brand. Keep an existing key from
// before brand-scoped billing events when it already belongs to this brand.
func billingMessageID(ctx context.Context, tx pgx.Tx, ws, brand, source, slot, sourceID string) (string, error) {
	scoped := source + ":" + slot + ":" + brand + ":" + sourceID
	legacy := source + ":" + slot + ":" + sourceID
	if plugins.IsID(source) {
		if slot != "refund" || len(sourceID) <= 36 {
			return scoped, nil
		}
		merchant, localID := sourceID[:36], sourceID[36:]
		if raw, ok := strings.CutPrefix(localID, ":rf:"); ok {
			localID = ":id:" + raw
		} else if digest, ok := strings.CutPrefix(localID, ":rf256:"); ok {
			localID = ":sha256:" + digest
		} else {
			return scoped, nil
		}
		legacy = source + ":" + slot + ":" + brand + ":" + merchant + localID
	}
	var existing bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM customer_events WHERE workspace_id=$1 AND brand_id=$2 AND message_id=$3)`,
		ws, brand, legacy).Scan(&existing)
	if existing {
		return legacy, err
	}
	return scoped, err
}

// lockTransaction makes the saves of one payment or refund id take turns until tx ends.
func lockTransaction(ctx context.Context, tx pgx.Tx, brand, kind, sourceID string) error {
	if brand == "" || sourceID == "" {
		return nil
	}
	if kind == "chargeback" {
		kind = "refund"
	}
	if kind == "payment" {
		if form, charge, full := pluginChargeID(sourceID); full && form == "sha256" {
			sourceID = charge
		} else {
			if full {
				sourceID = charge
			}
			sourceID = fmt.Sprintf("%x", sha256.Sum256([]byte(sourceID)))
		}
	}
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('transaction:' || $1::uuid::text || ':' || $2 || ':' || $3, 0))`,
		brand, kind, sourceID)
	return err
}

// knownPayment is a brand's payment transaction that another source's
// payment turned out to be.
type knownPayment struct {
	id, source, sourceID, currency string
	status                         string
	recordID                       *string
	amountMinor                    int64
	occurredAt                     time.Time
	matchedByID                    bool
}

// pluginChargeID unpacks the two forms of a full plugin payment ID.
func pluginChargeID(id string) (kind, charge string, ok bool) {
	merchant, suffix, scoped := strings.Cut(id, ":")
	if !scoped || !validUUID(merchant) {
		return "", "", false
	}
	kind, charge, scoped = strings.Cut(suffix, ":")
	return kind, charge, scoped && charge != "" && (kind == "id" || kind == "sha256")
}

// checkPaymentReference returns true for an existing payment from this source.
// Only a cross-source match or a new report needs merchant disambiguation.
func checkPaymentReference(ctx context.Context, tx pgx.Tx, ws, brand, rec, currency, source, id string) (bool, error) {
	if id == "" {
		return false, nil
	}
	_, _, full := pluginChargeID(id)
	var exact, ambiguous bool
	err := tx.QueryRow(ctx, `SELECT exact, CASE WHEN exact OR $7 THEN false ELSE (
		SELECT count(*) > 1 FROM plugin_payment_namespaces($1,$2,NULLIF($3,'')::uuid,$4,$5)) END
		FROM (SELECT EXISTS (SELECT 1 FROM transactions WHERE workspace_id=$1 AND brand_id=$2
			AND kind='payment' AND source=$6 AND source_id=$5) AS exact) found`,
		ws, brand, rec, currency, id, source, full).Scan(&exact, &ambiguous)
	if err == nil && ambiguous {
		return false, errInvalid("use the full source_id because several merchants can use this payment reference")
	}
	return exact, err
}

// samePayment first matches shared IDs. A plugin aliases a raw ID only for
// the same buyer and currency and only within one merchant. The time and
// amount guess applies when no shared or conflicting merchant ID is present.
func samePayment(ctx context.Context, tx pgx.Tx, ws, brand, source, sourceID, rawID, recordID string, amountMinor int64, currency string, at time.Time, orderRefs ...string) (knownPayment, bool, error) {
	var k knownPayment
	if source == "api" || source == orderSource {
		if exact, err := checkPaymentReference(ctx, tx, ws, brand, recordID, currency, source, sourceID); err != nil || exact {
			return k, false, err
		}
	}
	_, _, scoped := pluginChargeID(sourceID)
	err := tx.QueryRow(ctx, `
		WITH matches AS (
			SELECT t.*, record_id=NULLIF($4,'')::uuid AND currency=$6 AS same_buyer_currency,
				$2<>'' AND EXISTS (SELECT 1 FROM unnest(copies) c
					WHERE starts_with(c,'plugin_') AND substring(c FROM strpos(c,':')+1)=$2) AS scoped_copy,
				$2<>'' AND ('events:' || $2=ANY(copies) OR EXISTS (SELECT 1 FROM customer_events e
					WHERE e.workspace_id=$10 AND e.brand_id=$1 AND e.name='order_completed' AND $2 IN (`+orderReferencesSQL+`)
					AND e.properties->>'outflare_payment' IN (`+orderPaymentLinksSQL+`))) AS order_copy
			FROM transactions t WHERE workspace_id=$10 AND brand_id=$1 AND kind='payment'
		), ranked AS (
			SELECT *,CASE
				WHEN $2<>'' AND source_id=$2 AND source<>$3 THEN 3
				WHEN scoped_copy AND (source<>$3 OR source_id<>$2) THEN 3
				WHEN $2<>'' AND source<>$3 AND $3 || ':' || $2=ANY(copies)
					AND NOT plugin_payment_reference(source,source_id,$2) THEN 3
				WHEN $3 IN ('api','events') AND same_buyer_currency AND order_copy THEN 2
				WHEN $3='events' AND NOT $11 AND same_buyer_currency AND source_id=ANY($12::text[]) THEN 2
				WHEN source<>$3 AND $3 IN ('api','events') AND same_buyer_currency
					AND plugin_payment_reference(source,source_id,$2) THEN 2
				WHEN $9<>'' AND source IN ('api','events') AND source_id=$9 AND same_buyer_currency
					AND NOT EXISTS (SELECT 1 FROM plugin_payment_namespaces($10,$1,record_id,$6,$9) AS m(namespace)
						WHERE m.namespace<>split_part($2,':',1))
					AND NOT EXISTS (SELECT 1 FROM unnest(copies) c WHERE starts_with(c,'plugin_')) THEN 2
				WHEN source<>$3 AND same_buyer_currency AND amount_minor=$5
					AND occurred_at BETWEEN $7::timestamptz-$8::interval AND $7::timestamptz+$8::interval
					AND NOT ($11 AND $3 IN ('api','events'))
					AND NOT ($11 AND (plugin_payment_namespace(source_id) IS NOT NULL
						OR EXISTS (SELECT 1 FROM unnest(copies) c WHERE starts_with(c,'plugin_'))))
					AND NOT plugin_payment_reference(source,source_id,$2)
					AND ($9='' OR source_id<>$9)
					AND NOT EXISTS (SELECT 1 FROM unnest(copies) c WHERE starts_with(c,$3 || ':')) THEN 1
			END AS priority FROM matches
		)
		SELECT id::text,source,source_id,record_id::text,amount_minor,currency,occurred_at,status,priority>=2 FROM ranked
		WHERE priority IS NOT NULL AND (priority<>2 OR (SELECT count(*) FROM ranked WHERE priority=2)=1)
		AND (priority<>1 OR NOT EXISTS (SELECT 1 FROM ranked WHERE priority>=2))
		ORDER BY priority DESC,abs(extract(epoch FROM occurred_at-$7::timestamptz)),id LIMIT 1`,
		brand, sourceID, source, recordID, amountMinor, currency, at, paymentWindow.String(), rawID, ws, scoped, orderRefs).
		Scan(&k.id, &k.source, &k.sourceID, &k.recordID, &k.amountMinor, &k.currency, &k.occurredAt, &k.status, &k.matchedByID)
	if errors.Is(err, pgx.ErrNoRows) {
		return k, false, nil
	}
	return k, err == nil, err
}

// paymentMerged records that a payment sent one way (source, sourceID)
// was kept as one already in (known) as transaction.merged, so Developer
// setup can show the ones joined by a guess instead of a shared id, and
// the ones whose two copies disagree on the amount (docs/developer-setup.md).
// The same id a day or more after the payment it names is recorded as
// transaction.resent instead (paymentResent).
func paymentMerged(ctx context.Context, tx pgx.Tx, p *principal, ws, brand, source, sourceID string, amountMinor int64, currency string, at time.Time, known knownPayment) error {
	if err := addCopy(ctx, tx, known.id, source, sourceID); err != nil {
		return err
	}
	matched := "id"
	if !known.matchedByID {
		matched = "guess"
	} else if at.Sub(known.occurredAt).Abs() >= resentAfter {
		return record(ctx, tx, p, ws, "transaction.resent", "transaction", known.id, map[string]any{"brand_id": brand, "kind": "payment",
			"source": source, "source_id": sourceID, "first_at": known.occurredAt, "sent_at": at})
	}
	return record(ctx, tx, p, ws, "transaction.merged", "transaction", known.id, map[string]any{"brand_id": brand, "kind": "payment",
		"matched_by": matched, "source": source, "source_id": sourceID, "amount_minor": amountMinor, "currency": currency,
		"kept_source": known.source, "kept_source_id": known.sourceID, "kept_amount_minor": known.amountMinor, "kept_currency": known.currency,
		"amounts_differ": amountMinor != known.amountMinor || currency != known.currency})
}

// addCopy records that the payment sent as source and sourceID is kept as
// transaction id.
func addCopy(ctx context.Context, tx pgx.Tx, id, source, sourceID string) error {
	_, err := tx.Exec(ctx, `UPDATE transactions SET copies = array_append(copies, $2 || ':' || $3)
		WHERE id = $1 AND NOT $2 || ':' || $3 = ANY(copies)`, id, source, sourceID)
	return err
}

// paymentResent records a payment id sent again from the same source at
// least resentAfter after the first, as transaction.resent: usually a
// subscription's id sent for each renewal instead of each charge's own,
// which keeps every renewal after the first out (docs/developer-setup.md).
func paymentResent(ctx context.Context, tx pgx.Tx, p *principal, ws string, v transactionView, at time.Time) error {
	if v.Kind != "payment" || at.Sub(v.OccurredAt).Abs() < resentAfter {
		return nil
	}
	return record(ctx, tx, p, ws, "transaction.resent", "transaction", v.ID, map[string]any{"brand_id": v.BrandID, "kind": v.Kind,
		"source": v.Source, "source_id": v.SourceID, "first_at": v.OccurredAt, "sent_at": at})
}

// countPayment records the payment.succeeded or payment.refunded event of a
// transaction saved from the API or an order event, once: a later call
// with the same transaction stores nothing. A transaction that hasn't
// succeeded, has no person or company, or is a credit counts nothing.
func countPayment(ctx context.Context, tx pgx.Tx, ws string, t transactionView) (string, error) {
	if err := notePaymentTrouble(ctx, tx, ws, t); err != nil {
		return "", err
	}
	if t.RecordID == nil || t.Status != "succeeded" || t.Kind == "credit" {
		return "", nil
	}
	refund := t.Kind == "refund" || t.Kind == "chargeback"
	if refund {
		// A refund counts once its payment is known, so it always comes
		// off a payment (and that conversion); until then it waits in
		// Developer setup's refunds to match.
		var known bool
		if t.RefundOf != nil {
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND kind='payment' AND source_id=$3)`,
				ws, t.BrandID, *t.RefundOf).Scan(&known); err != nil {
				return "", err
			}
		}
		if !known {
			return "", nil
		}
	}
	props := map[string]any{"amount_minor": t.AmountMinor, "currency": t.Currency, "transaction_id": t.ID, "source": t.Source}
	name := evPaymentSucceeded
	if t.Kind == "refund" || t.Kind == "chargeback" {
		name = evPaymentRefunded
		props["refund_id"] = t.SourceID
		if t.RefundOf != nil {
			props["payment_id"] = *t.RefundOf
		}
	} else {
		props["payment_id"] = t.SourceID
	}
	mid := paymentMessageID(t.BrandID, t.Source, t.Kind, t.SourceID)
	if t.Source != "api" && t.Source != orderSource {
		slot := "charge"
		if refund {
			slot = "refund"
		}
		var err error
		mid, err = billingMessageID(ctx, tx, ws, t.BrandID, t.Source, slot, t.SourceID)
		if err != nil {
			return "", err
		}
	}
	ev := customers.Event{RecordID: *t.RecordID, Name: name, Source: "transactions", OccurredAt: t.OccurredAt,
		MessageID: mid, RequestID: RequestID(ctx), Properties: props}
	if t.ProductID != nil {
		ev.ProductID = *t.ProductID
	}
	added, err := customers.Record(ctx, tx, ws, ev)
	if err != nil {
		return "", err
	}
	if added {
		if err := partnerSalesFromPayment(ctx, tx, ws, t); err != nil {
			return "", err
		}
	}
	if !refund {
		// Refunds that arrived before this payment count now.
		if err := countWaitingRefunds(ctx, tx, ws, t.BrandID, t.SourceID); err != nil {
			return "", err
		}
	}
	return mid, nil
}

// notePaymentTrouble records, once each, the events that say a payment went
// wrong for a known person: payment.failed for a payment whose status is
// failed, and payment.disputed for a chargeback. Neither is money: revenue,
// attribution and ad conversions never count them (a chargeback's money
// comes off as payment.refunded, as before). They are there for segments,
// journeys, alerts and reports, such as people whose card was declined.
func notePaymentTrouble(ctx context.Context, tx pgx.Tx, ws string, t transactionView) error {
	if t.RecordID == nil {
		return nil
	}
	var name, slot string
	switch {
	case t.Kind == "payment" && t.Status == "failed":
		name, slot = evPaymentFailed, "payment_failed"
	case t.Kind == "chargeback" && t.Status != "failed":
		name, slot = evPaymentDisputed, "payment_disputed"
	default:
		return nil
	}
	props := map[string]any{"amount_minor": t.AmountMinor, "currency": t.Currency, "transaction_id": t.ID, "source": t.Source}
	if name == evPaymentDisputed {
		props["dispute_id"] = t.SourceID
		if t.RefundOf != nil {
			props["payment_id"] = *t.RefundOf
		}
	} else {
		props["payment_id"] = t.SourceID
	}
	ev := customers.Event{RecordID: *t.RecordID, Name: name, Source: "transactions", OccurredAt: t.OccurredAt,
		MessageID: slot + ":" + t.BrandID + ":" + t.Source + ":" + t.SourceID, RequestID: RequestID(ctx), Properties: props}
	if t.ProductID != nil {
		ev.ProductID = *t.ProductID
	}
	_, err := customers.Record(ctx, tx, ws, ev)
	return err
}

// linkUnresolvedRefund resolves the stored reference on retry without
// changing a refund that already points to a ledger payment.
func linkUnresolvedRefund(ctx context.Context, tx pgx.Tx, p *principal, ws string, t *transactionView) error {
	if t.RefundOf == nil {
		return nil
	}
	ref := *t.RefundOf
	paid, found, err := findPayment(ctx, tx, ws, t.BrandID, ref, deref(t.RecordID))
	if err != nil || !found || paid.sourceID == ref {
		return err
	}
	err = tx.QueryRow(ctx, `UPDATE transactions t SET refund_of=$5,updated_at=now()
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.id=$3 AND t.refund_of=$4
		AND NOT EXISTS (SELECT 1 FROM transactions o WHERE o.workspace_id=t.workspace_id AND o.brand_id=t.brand_id
			AND o.kind='payment' AND o.source_id=t.refund_of)
		RETURNING t.updated_at`, ws, t.BrandID, t.ID, ref, paid.sourceID).Scan(&t.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	t.RefundOf = &paid.sourceID
	return record(ctx, tx, p, ws, "transaction.refund_linked", "transaction", t.ID,
		map[string]any{"brand_id": t.BrandID, "payment_id": paid.id, "refund_of": paid.sourceID, "from_refund_of": ref})
}

// countWaitingRefunds counts refunds waiting for the payment or its order
// references. Counting is idempotent.
func countWaitingRefunds(ctx context.Context, tx pgx.Tx, ws, brand, sourceID string, orderRefs ...string) error {
	rows, err := tx.Query(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind IN ('refund','chargeback') AND t.source IN ('api','events')
		  AND t.refund_of=ANY($3) AND t.status='succeeded' AND t.record_id IS NOT NULL`, ws, brand, append([]string{sourceID}, orderRefs...))
	if err != nil {
		return err
	}
	var waiting []transactionView
	for rows.Next() {
		v, err := scanTransaction(rows)
		if err != nil {
			rows.Close()
			return err
		}
		waiting = append(waiting, v)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, v := range waiting {
		if *v.RefundOf != sourceID {
			if err := linkUnresolvedRefund(ctx, tx, nil, ws, &v); err != nil {
				return err
			}
			if *v.RefundOf != sourceID {
				continue
			}
		}
		if _, err := countPayment(ctx, tx, ws, v); err != nil {
			return err
		}
	}
	return nil
}

// sameRefund finds the brand's refund that is the refund described, sent
// another way: the same refund id from another source, or else, from
// another source, a refund of the same payment of the same amount and
// currency within paymentWindow. It returns the transaction id, "" when none.
func sameRefund(ctx context.Context, tx pgx.Tx, ws, brand, source, sourceID, refundOf string, amountMinor int64, currency string, at time.Time) (string, error) {
	var id string
	err := tx.QueryRow(ctx, `
		SELECT id::text FROM transactions
		WHERE workspace_id=$9 AND brand_id = $1 AND kind IN ('refund', 'chargeback') AND source <> $3 AND (
			($2 <> '' AND source_id = $2)
			OR ($2 <> '' AND left(source,7)='plugin_' AND source_id=plugin_refund_key($2))
			OR ($4 <> '' AND refund_of = $4 AND plugin_payment_reference(source,source_id,$2))
			OR ($4 <> '' AND refund_of = $4 AND amount_minor = $5 AND currency = $6
				AND occurred_at BETWEEN $7::timestamptz - $8::interval AND $7::timestamptz + $8::interval))
		ORDER BY source_id = $2 DESC, plugin_payment_reference(source,source_id,$2) DESC,
			abs(extract(epoch FROM occurred_at - $7::timestamptz)), id LIMIT 1`,
		brand, sourceID, source, refundOf, amountMinor, currency, at, paymentWindow.String(), ws).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

// paidRef is the payment a refund gives back.
type paidRef struct {
	id, sourceID, currency string
	amountMinor            int64
}

// findPayment finds the brand's payment a refund names, by any id its
// sender has for it: the payment's source_id, Outflare's transaction id,
// an order or message ID, or a matched copy. ok is false when none matches.
func findPayment(ctx context.Context, tx pgx.Tx, ws, brand, ref, recordID string) (paidRef, bool, error) {
	var p paidRef
	ref = strings.TrimSpace(ref)
	if ref == "" || len(ref) > 200 {
		return p, false, nil
	}
	err := tx.QueryRow(ctx, `
		WITH matches AS (
		SELECT t.id,t.source_id,t.currency,t.amount_minor,t.created_at,t.record_id,CASE
			WHEN t.source_id=$3 OR t.id::text=$3 OR EXISTS (SELECT 1 FROM unnest(t.copies) c
				WHERE starts_with(c,'plugin_') AND substring(c FROM strpos(c,':')+1)=$3) THEN 3
			WHEN t.source_id=regexp_replace($3, '^(order|payment|purchase|ord)[-_:]', '', 'i')
			OR EXISTS (SELECT 1 FROM customer_events e WHERE e.workspace_id = $1 AND e.message_id IN ($3, 'browser:' || $3)
				AND e.brand_id = t.brand_id
				AND e.properties->>'outflare_payment' IN (`+orderPaymentLinksSQL+`)) THEN 2
			WHEN ($4='' OR t.record_id=NULLIF($4,'')::uuid OR t.record_id IS NULL) AND (
				plugin_payment_reference(t.source,t.source_id,$3) OR 'api:' || $3=ANY(t.copies) OR 'events:' || $3=ANY(t.copies)
				OR EXISTS (SELECT 1 FROM customer_events e
					WHERE e.workspace_id=$1 AND e.brand_id=t.brand_id AND e.name='order_completed'
					AND $3 IN (`+orderReferencesSQL+`)
					AND e.properties->>'outflare_payment' IN (`+orderPaymentLinksSQL+`))) THEN 1 END AS priority
		FROM transactions t WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind='payment'
		), ranked AS (SELECT *,count(*) FILTER (WHERE priority=1) OVER () AS raw_matches FROM matches WHERE priority IS NOT NULL)
		SELECT id::text,source_id,currency,amount_minor FROM ranked WHERE priority<>1 OR raw_matches=1
		ORDER BY (id::text=$3) DESC,(record_id=NULLIF($4,'')::uuid) DESC NULLS LAST,priority DESC,created_at,id LIMIT 1`, ws, brand, ref, recordID).
		Scan(&p.id, &p.sourceID, &p.currency, &p.amountMinor)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, false, nil
	}
	return p, err == nil, err
}

// orderAmount is an order event's money in minor units of its currency:
// Segment's revenue, then total, then value, in major units. ok is false
// when it has none above zero.
func orderAmount(props map[string]any, fallback string) (int64, string, bool) {
	return moneyIn(props, fallback, "revenue", "total", "value")
}

// moneyIn is the first of keys in props above zero, in major units, as
// minor units of the event's currency (else fallback).
func moneyIn(props map[string]any, fallback string, keys ...string) (int64, string, bool) {
	cur := fallback
	if c, ok := props["currency"].(string); ok && currencyCode.MatchString(strings.ToUpper(strings.TrimSpace(c))) {
		cur = strings.ToUpper(strings.TrimSpace(c))
	}
	for _, k := range keys {
		var f float64
		switch v := props[k].(type) {
		case float64:
			f = v
		case string:
			var err error
			if f, err = strconv.ParseFloat(strings.TrimSpace(v), 64); err != nil {
				continue
			}
		default:
			continue
		}
		if f > 0 && !math.IsInf(f, 0) && !math.IsNaN(f) {
			return int64(math.Round(f * float64(pow10(fxrates.MinorDigits(cur))))), cur, true
		}
	}
	return 0, "", false
}

func orderReferences(props map[string]any) []string {
	var refs []string
	for _, k := range []string{"payment_id", "order_id", "orderId", "transaction_id"} {
		var id string
		switch v := props[k].(type) {
		case string:
			if s := strings.TrimSpace(v); len(s) <= 200 {
				id = s
			}
		case float64:
			if v == math.Trunc(v) {
				id = strconv.FormatInt(int64(v), 10)
			}
		}
		if id != "" && !slices.Contains(refs, id) {
			refs = append(refs, id)
		}
	}
	return refs
}

// orderKey prefers a full merchant reference, otherwise the first order ID.
func orderKey(refs []string, messageID string) string {
	for _, id := range refs {
		if _, _, full := pluginChargeID(id); full {
			return id
		}
	}
	if len(refs) > 0 {
		return refs[0]
	}
	return messageID
}

// rememberOrderReferences keeps the order's other IDs on the same payment and
// links refunds that were waiting for one of those IDs.
func rememberOrderReferences(ctx context.Context, tx pgx.Tx, ws, brand, id, sourceID, status string, refs []string) error {
	var aliases []string
	for _, ref := range refs {
		if ref != sourceID {
			if err := addCopy(ctx, tx, id, orderSource, ref); err != nil {
				return err
			}
			aliases = append(aliases, ref)
		}
	}
	if status == "succeeded" && len(aliases) > 0 {
		return countWaitingRefunds(ctx, tx, ws, brand, sourceID, aliases...)
	}
	return nil
}

func countOrderPayment(ctx context.Context, tx pgx.Tx, ws string, t transactionView, refs []string) (string, error) {
	link, err := countPayment(ctx, tx, ws, t)
	if err != nil {
		return "", err
	}
	return link, rememberOrderReferences(ctx, tx, ws, t.BrandID, t.ID, t.SourceID, t.Status, refs)
}

// orderPayment counts a completed order (a server event with revenue, from
// a known person) as a payment of brand, unless it is one already: the
// same order id, or the same person, amount and currency within
// paymentWindow, from the API or a billing connector. product is the
// product the order names (its id), or nil: the payment is about that
// product too, so its payment.succeeded moves lifecycle stages, and a
// matching payment that names none learns it. It returns the message id of
// the payment.succeeded event the order is counted as, or "" when the
// order holds no payment.
func orderPayment(ctx context.Context, tx pgx.Tx, ws, brand, rec string, product *string, props map[string]any, messageID string, at time.Time) (string, error) {
	var brandCurrency string
	if err := tx.QueryRow(ctx, `SELECT currency FROM brands WHERE id = $1 AND workspace_id = $2`, brand, ws).Scan(&brandCurrency); err != nil {
		return "", err
	}
	amount, cur, ok := orderAmount(props, brandCurrency)
	if !ok {
		return "", nil
	}
	refs := orderReferences(props)
	key := orderKey(refs, messageID)
	locks := slices.Clone(refs)
	if len(locks) == 0 {
		locks = []string{key}
	}
	slices.Sort(locks)
	for _, ref := range locks {
		if err := lockTransaction(ctx, tx, brand, "payment", ref); err != nil {
			return "", err
		}
	}
	known, found, err := samePayment(ctx, tx, ws, brand, orderSource, key, "", rec, amount, cur, at, refs...)
	if err != nil {
		return "", err
	}
	if found {
		if err := paymentMerged(ctx, tx, nil, ws, brand, orderSource, key, amount, cur, at, known); err != nil {
			return "", err
		}
		// A payment that names no product learns it from the order.
		if product != nil {
			if _, err := tx.Exec(ctx, `UPDATE transactions SET product_id = $2, updated_at = now() WHERE id = $1 AND workspace_id = $3 AND brand_id = $4 AND product_id IS NULL`, known.id, *product, ws, brand); err != nil {
				return "", err
			}
		}
		if known.recordID != nil {
			if err := rememberOrderReferences(ctx, tx, ws, brand, known.id, known.sourceID, known.status, refs); err != nil {
				return "", err
			}
			if known.source != "api" && known.source != orderSource {
				return billingMessageID(ctx, tx, ws, brand, known.source, "charge", known.sourceID)
			}
			return paymentMessageID(brand, known.source, "payment", known.sourceID), nil
		}
		// One sent to the API without its person learns it from the order,
		// and counts from then on.
		if _, err := tx.Exec(ctx, `UPDATE transactions SET record_id = $2, updated_at = now() WHERE id = $1`, known.id, rec); err != nil {
			return "", err
		}
		t, err := scanTransaction(tx.QueryRow(ctx, `SELECT `+transactionColumns+` FROM transactions t WHERE t.id = $1`, known.id))
		if err != nil {
			return "", err
		}
		return countOrderPayment(ctx, tx, ws, t, refs)
	}
	if key == "" {
		if err := tx.QueryRow(ctx, `SELECT 'event:' || gen_random_uuid()::text`).Scan(&key); err != nil {
			return "", err
		}
	}
	productID := ""
	if product != nil {
		productID = *product
	}
	t, created, err := saveTransaction(ctx, tx, nil, ws, brand, newTransaction{RecordID: rec, Kind: "payment", Status: "succeeded", AmountMinor: amount,
		Currency: cur, ProductID: productID, Source: orderSource, SourceID: key, Description: "Order Completed", OccurredAt: at})
	if errors.Is(err, errTransactionDeleted) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !created {
		if err := paymentResent(ctx, tx, nil, ws, t, at); err != nil {
			return "", err
		}
	}
	return countOrderPayment(ctx, tx, ws, t, refs)
}

// orderRefund saves an Order Refunded event (a server event from a known
// person) as a refund of brand: its payment is found by the reference
// orderKey reads and findPayment resolves. Its
// amount is amount (or revenue, total, value) and is the whole payment when
// none is given, and its own id is refund_id, else its messageId. It counts
// as payment.refunded once its payment is known. It returns the refund's
// transaction id.
func orderRefund(ctx context.Context, tx pgx.Tx, ws, brand, rec string, props map[string]any, messageID string, at time.Time) (string, error) {
	var brandCurrency string
	if err := tx.QueryRow(ctx, `SELECT currency FROM brands WHERE id = $1 AND workspace_id = $2`, brand, ws).Scan(&brandCurrency); err != nil {
		return "", err
	}
	ref := orderKey(orderReferences(props), "")
	paid, found, err := findPayment(ctx, tx, ws, brand, ref, rec)
	if err != nil {
		return "", err
	}
	fallback := brandCurrency
	if found {
		fallback = paid.currency
	}
	amount, cur, ok := moneyIn(props, fallback, "amount", "revenue", "total", "value")
	if !ok {
		amount, cur = 0, fallback
		if found {
			amount = paid.amountMinor
		}
	}
	refundOf := ref
	if found {
		refundOf = paid.sourceID
	}
	key := ""
	if v, ok := props["refund_id"].(string); ok && len(strings.TrimSpace(v)) <= 200 {
		key = strings.TrimSpace(v)
	}
	if key == "" {
		key = messageID
	}
	if err := lockTransaction(ctx, tx, brand, "refund", key); err != nil {
		return "", err
	}
	if key == "" {
		if err := tx.QueryRow(ctx, `SELECT 'event:' || gen_random_uuid()::text`).Scan(&key); err != nil {
			return "", err
		}
	}
	// The same refund already sent as a transaction is that one.
	if known, err := sameRefund(ctx, tx, ws, brand, orderSource, key, refundOf, amount, cur, at); err != nil || known != "" {
		return known, err
	}
	t, created, err := saveTransaction(ctx, tx, nil, ws, brand, newTransaction{RecordID: rec, Kind: "refund", Status: "succeeded", AmountMinor: amount,
		Currency: cur, Source: orderSource, SourceID: key, RefundOf: refundOf, Description: "Order Refunded", OccurredAt: at})
	if errors.Is(err, errTransactionDeleted) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !created && t.RefundOf != nil && *t.RefundOf != refundOf {
		if err := linkUnresolvedRefund(ctx, tx, nil, ws, &t); err != nil {
			return "", err
		}
	}
	if _, err := countPayment(ctx, tx, ws, t); err != nil {
		return "", err
	}
	return t.ID, nil
}
