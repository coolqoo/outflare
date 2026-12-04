package api

import (
	"context"
	"errors"
	"maps"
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
	return countPaymentWithProperties(ctx, tx, ws, t, nil)
}

func countPaymentWithProperties(ctx context.Context, tx pgx.Tx, ws string, t transactionView, supplied map[string]any) (string, error) {
	if err := notePaymentTrouble(ctx, tx, ws, t); err != nil {
		return "", err
	}
	if t.RecordID == nil || t.Status != "succeeded" || t.Kind == "credit" {
		return "", nil
	}
	refund := t.Kind == "refund" || t.Kind == "chargeback"
	paymentID := t.ID
	if refund {
		if t.PaymentID == nil {
			return "", nil
		}
		var settled bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM transactions WHERE workspace_id=$1 AND brand_id=$2
			AND kind='payment' AND id=$3 AND status='succeeded' AND record_id IS NOT NULL)`, ws, t.BrandID, t.PaymentID).Scan(&settled); err != nil {
			return "", err
		}
		if !settled {
			return "", nil
		}
		paymentID = *t.PaymentID
	}
	props := map[string]any{"amount_minor": t.AmountMinor, "currency": t.Currency, "transaction_id": t.ID,
		"payment_transaction_id": paymentID, "source": t.Source}
	name := evPaymentSucceeded
	if refund {
		name = evPaymentRefunded
		props["refund_id"] = t.SourceID
		props["payment_id"] = deref(t.RefundOf)
		props["payment_source_id"] = deref(t.RefundOf)
	} else {
		props["payment_id"] = t.SourceID
		props["payment_source_id"] = t.SourceID
	}
	maps.Copy(props, supplied)
	props["payment_transaction_id"], props["transaction_id"] = paymentID, t.ID
	props["amount_minor"], props["currency"], props["source"] = t.AmountMinor, t.Currency, t.Source
	mid := paymentMessageID(t.BrandID, t.Source, t.Kind, t.SourceID)
	source := "transactions"
	if t.Source != "api" && t.Source != orderSource {
		source = t.Source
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
	ev := customers.Event{RecordID: *t.RecordID, Name: name, Source: source, OccurredAt: t.OccurredAt,
		MessageID: mid, RequestID: RequestID(ctx), Properties: props, ProductID: deref(t.ProductID)}
	added, err := customers.Record(ctx, tx, ws, ev)
	if err != nil {
		return "", err
	}
	if added {
		if err := partnerSalesFromPayment(ctx, tx, ws, t); err != nil {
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

// paidRef is the payment a refund gives back.
type paidRef struct {
	id, sourceID, currency string
	amountMinor            int64
}

// findPayment is the Developer setup lookup. Ledger writers use the same
// resolver and can supply more than one reference.
func findPayment(ctx context.Context, tx pgx.Tx, ws, brand, ref, recordID string) (paidRef, bool, error) {
	payment, err := resolveLedgerPayment(ctx, tx, ws, brand, recordID, references(ref, nil), nil)
	if errors.Is(err, errPaymentReferencesConflict) {
		return paidRef{}, false, nil
	}
	return paidRef{payment.ID, payment.SourceID, payment.Currency, payment.AmountMinor}, payment.ID != "", err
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
	for _, k := range []string{"order_id", "orderId", "transaction_id", "payment_id"} {
		id := orderReference(props[k])
		if id != "" && !slices.Contains(refs, id) {
			refs = append(refs, id)
		}
	}
	return refs
}

func orderReference(raw any) string {
	switch v := raw.(type) {
	case string:
		if id := strings.TrimSpace(v); len(id) <= 200 {
			return id
		}
	case float64:
		if v == math.Trunc(v) {
			return strconv.FormatInt(int64(v), 10)
		}
	}
	return ""
}

// orderKey keeps the native order ID preference. All IDs still reach the ledger.
func orderKey(refs []string, messageID string) string {
	if len(refs) > 0 {
		return refs[0]
	}
	return messageID
}

func orderPayment(ctx context.Context, tx pgx.Tx, ws, brand, rec string, product *string, props map[string]any, messageID string, at time.Time) (string, error) {
	var currency string
	if err := tx.QueryRow(ctx, `SELECT currency FROM brands WHERE workspace_id=$1 AND id=$2`, ws, brand).Scan(&currency); err != nil {
		return "", err
	}
	amount, currency, ok := orderAmount(props, currency)
	if !ok {
		return "", nil
	}
	refs := orderReferences(props)
	key := orderKey(refs, messageID)
	if key == "" {
		if err := tx.QueryRow(ctx, `SELECT 'event:' || gen_random_uuid()::text`).Scan(&key); err != nil {
			return "", err
		}
	}
	t, _, _, err := addTransaction(ctx, tx, nil, ws, brand, newTransaction{Kind: "payment", Source: orderSource, SourceID: key,
		RecordID: rec, ProductID: deref(product), AmountMinor: amount, Currency: currency, OccurredAt: at,
		Status: "succeeded", Description: "Order Completed", ReferenceIDs: references(messageID, refs), MerchantReference: orderReference(props["payment_id"])})
	if errors.Is(err, errTransactionDeleted) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return ledgerPaymentMessageID(ctx, tx, ws, t)
}

func ledgerPaymentMessageID(ctx context.Context, tx pgx.Tx, ws string, t transactionView) (string, error) {
	if t.Source == "api" || t.Source == orderSource {
		return paymentMessageID(t.BrandID, t.Source, "payment", t.SourceID), nil
	}
	return billingMessageID(ctx, tx, ws, t.BrandID, t.Source, "charge", t.SourceID)
}

func orderRefund(ctx context.Context, tx pgx.Tx, ws, brand, rec string, props map[string]any, messageID string, at time.Time) (string, error) {
	if err := lockPaymentLedger(ctx, tx, brand); err != nil {
		return "", err
	}
	var currency string
	if err := tx.QueryRow(ctx, `SELECT currency FROM brands WHERE workspace_id=$1 AND id=$2`, ws, brand).Scan(&currency); err != nil {
		return "", err
	}
	refs := orderReferences(props)
	payment, err := resolveLedgerPayment(ctx, tx, ws, brand, rec, refs, nil)
	if err != nil && !errors.Is(err, errPaymentReferencesConflict) {
		return "", err
	}
	if payment.ID != "" {
		currency = payment.Currency
	}
	amount, cur, ok := moneyIn(props, currency, "amount", "revenue", "total", "value")
	if !ok {
		amount, cur = payment.AmountMinor, currency
	}
	formal := orderReference(props["refund_id"])
	key := orderKey(references(formal, nil), messageID)
	if key == "" {
		if err := tx.QueryRow(ctx, `SELECT 'event:' || gen_random_uuid()::text`).Scan(&key); err != nil {
			return "", err
		}
	}
	t, _, _, err := addTransaction(ctx, tx, nil, ws, brand, newTransaction{Kind: "refund", Source: orderSource, SourceID: key,
		Status: "succeeded", RecordID: rec, AmountMinor: amount, Currency: cur, OccurredAt: at, Description: "Order Refunded",
		RefundOf: orderKey(refs, ""), PaymentReferences: refs, RefundIDs: references(formal, nil)})
	if errors.Is(err, errTransactionDeleted) {
		return "", nil
	}
	return t.ID, err
}

// Server reports using the billing event name also book a ledger refund.
// Keep legacy, timeline-only payments on their original reporting path.
func reportedPaymentRefund(ctx context.Context, tx pgx.Tx, ws, brand, rec string, props map[string]any, messageID string, at time.Time) (string, error) {
	id := orderReference(props["refund_id"])
	ids := references(id, []string{messageID})
	refs := paymentEventReferences(props)
	amount, _ := props["amount_minor"].(float64)
	if len(ids) == 0 || len(refs) == 0 || amount <= 0 || amount >= math.MaxInt64 || math.Trunc(amount) != amount {
		return "", nil
	}
	if err := lockPaymentLedger(ctx, tx, brand); err != nil {
		return "", err
	}
	paid, err := resolveLedgerPayment(ctx, tx, ws, brand, rec, refs, nil)
	if err != nil && !errors.Is(err, errPaymentReferencesConflict) {
		return "", err
	}
	currency, _ := props["currency"].(string)
	currency = strings.ToUpper(strings.TrimSpace(currency))
	if paid.ID == "" && err == nil {
		var historical bool
		if err := tx.QueryRow(ctx, `SELECT count(DISTINCT billing_event_payment_key(e))=1 FROM customer_events e
			WHERE e.workspace_id=$1 AND e.brand_id=$2 AND e.record_id=$3 AND e.name='payment.succeeded'
			AND EXISTS (SELECT 1 FROM unnest($4::text[]) r WHERE
				(billing_event_payment_key(e)=r AND (NOT $5 OR plugin_payment_namespace(r) IS NOT NULL))
				OR (NOT $5 AND e.properties->>'payment_id'=r))`,
			ws, brand, rec, refs, hasMerchantReference(refs)).Scan(&historical); err != nil || historical {
			return "", err
		}
	}
	if !currencyCode.MatchString(currency) {
		currency = paid.Currency
		if currency == "" {
			if err := tx.QueryRow(ctx, `SELECT currency FROM brands WHERE workspace_id=$1 AND id=$2`, ws, brand).Scan(&currency); err != nil {
				return "", err
			}
		}
	}
	v, _, _, err := addTransaction(ctx, tx, nil, ws, brand, newTransaction{Kind: "refund", Status: "succeeded", Source: orderSource,
		SourceID: ids[0], ReferenceIDs: ids, RecordID: rec, Currency: currency, AmountMinor: int64(amount), OccurredAt: at,
		RefundOf: refs[0], PaymentID: paid.ID, PaymentReferences: refs, RefundIDs: references(id, nil), Description: "Payment refunded"})
	return v.ID, err
}

func paymentEventReferences(props map[string]any) []string {
	return references(orderReference(props["payment_source_id"]), orderReferences(props))
}

// A server that sends financial events directly can supply the same payment
// identity as an order or transaction. The original delivery stays in the
// timeline, and the ledger owns the event that affects revenue.
func reportedPayment(ctx context.Context, tx pgx.Tx, ws, brand, rec string, product *string, props map[string]any, messageID string, at time.Time) (string, error) {
	refs := paymentEventReferences(props)
	amount, _ := props["amount_minor"].(float64)
	if len(refs) == 0 || amount <= 0 || amount >= math.MaxInt64 || math.Trunc(amount) != amount {
		return "", nil
	}
	currency, _ := props["currency"].(string)
	currency = strings.ToUpper(strings.TrimSpace(currency))
	if !currencyCode.MatchString(currency) {
		if err := tx.QueryRow(ctx, `SELECT currency FROM brands WHERE workspace_id=$1 AND id=$2`, ws, brand).Scan(&currency); err != nil {
			return "", err
		}
	}
	t, _, _, err := addTransaction(ctx, tx, nil, ws, brand, newTransaction{Kind: "payment", Source: orderSource,
		SourceID: refs[0], RecordID: rec, ProductID: deref(product), AmountMinor: int64(amount), Currency: currency, OccurredAt: at,
		Status: "succeeded", Description: "Payment succeeded", ReferenceIDs: references(messageID, refs),
		MerchantReference: orderReference(props["payment_id"]), BillingProperties: props})
	if errors.Is(err, errTransactionDeleted) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return ledgerPaymentMessageID(ctx, tx, ws, t)
}
