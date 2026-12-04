package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/track"
)

// Partners and billing connections, both optional:
//
//   - A program whose sales_source is a payment connector (stripe) also
//     takes that account's synced payments and refunds as partner sales,
//     beside what the workspace's backend reports. A brand's program whose
//     sales_source is "transactions" takes the brand's payments and
//     refunds as they are counted (docs/transactions.md): transactions
//     sent to the API and Order Completed events, once each. The payment sync queues
//     a job per payment; the job credits it like a reported conversion, so
//     a referral already bound, or the customer's own visits, decide the
//     partner.
//   - A promo code can also be made in the workspace's billing account,
//     for a coupon it already has, by a job with the workspace's own key.

const (
	jobPartnerBillingConversion = "partners.billing_conversion"
	jobPartnerPromoCode         = "partners.promo_code"
)

// salesFromTransactions is the sales_source of a program that takes its
// brand's counted payments, from the API or order events, as sales.
const salesFromTransactions = "transactions"

type partnerBillingConversion struct {
	Provider string `json:"provider"`
	// Brand limits a counted payment to its brand's programs.
	Brand               string    `json:"brand,omitempty"`
	Type                string    `json:"type"` // sale or refund
	RecordID            string    `json:"record_id"`
	ExternalID          string    `json:"external_id"` // the payment's or refund's id
	RefundOf            string    `json:"refund_of"`   // a refund's payment
	LinkedPaymentID     string    `json:"linked_payment_id,omitempty"`
	PaymentID           string    `json:"payment_id,omitempty"`
	RefundTransactionID string    `json:"refund_transaction_id,omitempty"`
	Program             string    `json:"program,omitempty"`
	AmountMinor         int64     `json:"amount_minor"`
	Currency            string    `json:"currency"`
	At                  time.Time `json:"at"`
}

// billingSalesOn reports whether a program takes sales from the provider.
// A plugin payment with a brand can only credit programs in that brand.
func billingSalesOn(ctx context.Context, tx pgx.Tx, ws, provider, brand string) (bool, error) {
	var on bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM partner_programs WHERE workspace_id=$1 AND sales_source=$2 AND status='active'
		AND ($3='' OR brand_id=NULLIF($3,'')::uuid))`, ws, provider, brand).Scan(&on)
	return on, err
}

func enqueueBillingConversion(ctx context.Context, tx pgx.Tx, ws string, c partnerBillingConversion) error {
	_, err := jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: jobPartnerBillingConversion, WorkspaceID: &ws, Payload: c, MaxAttempts: 5,
		IdempotencyKey: billingConversionKey(c)})
	return err
}

func billingConversionKey(c partnerBillingConversion) string {
	if c.RefundTransactionID != "" {
		return "partner-ledger-refund:" + c.RefundTransactionID + ":" + c.Program
	}
	if c.PaymentID != "" && c.Type == "sale" {
		return "partner-ledger-sale:" + c.Provider + ":" + c.PaymentID
	}
	if c.Brand != "" {
		return "partner-billing:" + c.Provider + ":" + c.Brand + ":" + c.Type + ":" + c.ExternalID
	}
	return "partner-billing:" + c.Provider + ":" + c.Type + ":" + c.ExternalID
}

// partnerSalesFromPayment queues a counted payment or refund as a partner
// sale for the brand's programs that take their sales from transactions.
// The payment.succeeded event is already recorded, so the conversion adds
// none (source billing): it counts once.
func partnerSalesFromPayment(ctx context.Context, tx pgx.Tx, ws string, t transactionView) error {
	if t.BrandID == "" || t.RecordID == nil || t.SourceID == "" {
		return nil
	}
	if t.Kind == "refund" || t.Kind == "chargeback" {
		if t.PaymentID != nil {
			return queueLedgerRefund(ctx, tx, ws, t, "")
		}
		return nil
	}
	if t.Source == "api" || t.Source == orderSource {
		return queueProviderPayment(ctx, tx, ws, salesFromTransactions, t)
	}
	return nil
}

func queueProviderPayment(ctx context.Context, tx pgx.Tx, ws, provider string, t transactionView) error {
	if t.RecordID == nil || t.Status != "succeeded" || t.Kind != "payment" {
		return nil
	}
	on, err := billingSalesOn(ctx, tx, ws, provider, t.BrandID)
	if err != nil || !on {
		return err
	}
	return enqueueBillingConversion(ctx, tx, ws, partnerBillingConversion{
		Provider: provider, Brand: t.BrandID, Type: "sale", RecordID: *t.RecordID, ExternalID: t.SourceID,
		PaymentID: t.ID, AmountMinor: t.AmountMinor, Currency: t.Currency, At: t.OccurredAt})
}

// A payment can arrive without its buyer. When the buyer is identified,
// the canonical source and its recorded copies tell us which programs to credit.
func queuePaymentProviders(ctx context.Context, tx pgx.Tx, ws string, t transactionView) error {
	rows, err := tx.Query(ctx, `SELECT DISTINCT p.sales_source FROM transactions t
		JOIN partner_programs p ON p.workspace_id=t.workspace_id AND p.brand_id=t.brand_id AND p.status='active'
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.id=$3
		AND p.sales_source NOT IN ('api','events','manual','transactions')
		AND (p.sales_source=t.source OR EXISTS (SELECT 1 FROM unnest(t.copies) c WHERE starts_with(c,p.sales_source || ':')))`, ws, t.BrandID, t.ID)
	if err != nil {
		return err
	}
	providers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, provider := range providers {
		if err := queueProviderPayment(ctx, tx, ws, provider, t); err != nil {
			return err
		}
	}
	return nil
}

func queueLedgerRefund(ctx context.Context, tx pgx.Tx, ws string, t transactionView, program string) error {
	if t.RecordID == nil || t.PaymentID == nil {
		return nil
	}
	return enqueueBillingConversion(ctx, tx, ws, partnerBillingConversion{
		Brand: t.BrandID, Type: "refund", RecordID: *t.RecordID, ExternalID: t.SourceID, RefundOf: deref(t.RefundOf),
		PaymentID: *t.PaymentID, RefundTransactionID: t.ID, Program: program, AmountMinor: t.AmountMinor, Currency: t.Currency, At: t.OccurredAt})
}

// A sale can be credited after its refunds have already reached the ledger.
func queueRecordedRefunds(ctx context.Context, tx pgx.Tx, ws, paymentID, program string) error {
	rows, err := tx.Query(ctx, `SELECT `+transactionColumns+` FROM transactions t JOIN partner_programs p
		ON p.workspace_id=t.workspace_id AND p.brand_id=t.brand_id AND p.id=$3
		WHERE t.workspace_id=$1 AND t.payment_id=$2 AND t.kind IN ('refund','chargeback') AND t.status='succeeded'`,
		ws, paymentID, program)
	if err != nil {
		return err
	}
	refunds, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (transactionView, error) { return scanTransaction(row) })
	if err != nil {
		return err
	}
	for _, t := range refunds {
		if err := queueLedgerRefund(ctx, tx, ws, t, program); err != nil {
			return err
		}
	}
	return nil
}

// referredPaymentLead is how long before a referral was made a payment of
// the customer's can be and still be credited to it: the payment can reach
// Outflare before the sign-up that links the referral.
const referredPaymentLead = time.Hour

// requeueReferredPayments queues the customer's payments again once a
// referral binds them, when the program takes its sales from transactions:
// a payment counted just before (it arrived before the sign-up) found no
// partner then. Each payment is still credited once (its external id).
func requeueReferredPayments(ctx context.Context, tx pgx.Tx, ws, program, rec, referral string, at time.Time) error {
	rows, err := tx.Query(ctx, `SELECT t.brand_id::text, t.id::text, t.source_id, t.amount_minor, t.currency, t.occurred_at FROM transactions t
		JOIN partner_programs p ON p.id = $2 AND p.brand_id = t.brand_id AND p.sales_source = $5 AND p.status = 'active'
		WHERE t.workspace_id = $1 AND t.record_id = $3 AND t.kind = 'payment' AND t.status = 'succeeded'
			AND (t.source IN ('api', 'events') OR EXISTS (SELECT 1 FROM unnest(t.copies) c WHERE split_part(c,':',1) IN ('api','events')))
			AND t.occurred_at >= $4::timestamptz - $6::interval
		ORDER BY t.occurred_at LIMIT 100`, ws, program, rec, at, salesFromTransactions, referredPaymentLead.String())
	if err != nil {
		return err
	}
	type payment struct {
		brand, paymentID, id, currency string
		amount                         int64
		at                             time.Time
	}
	paid, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (payment, error) {
		var p payment
		err := r.Scan(&p.brand, &p.paymentID, &p.id, &p.amount, &p.currency, &p.at)
		return p, err
	})
	if err != nil {
		return err
	}
	for _, p := range paid {
		c := partnerBillingConversion{Provider: salesFromTransactions, Brand: p.brand, Type: "sale", RecordID: rec, ExternalID: p.id,
			AmountMinor: p.amount, Currency: p.currency, At: p.at, PaymentID: p.paymentID}
		if _, err := jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: jobPartnerBillingConversion, WorkspaceID: &ws, Payload: c, MaxAttempts: 5,
			IdempotencyKey: billingConversionKey(c) + ":referral:" + referral}); err != nil {
			return err
		}
	}
	return nil
}

// partnerSaleDeleted takes back a partner sale whose transaction was
// deleted: it is queued as a refund of the whole payment, as a refund sent
// to the API would be.
func partnerSaleDeleted(ctx context.Context, tx pgx.Tx, ws string, t transactionView) error {
	if t.Kind != "payment" || t.Status != "succeeded" || (t.Source != "api" && t.Source != orderSource) {
		return nil
	}
	return enqueueBillingConversion(ctx, tx, ws, partnerBillingConversion{Provider: salesFromTransactions, Brand: t.BrandID,
		Type: "refund", RecordID: deref(t.RecordID), ExternalID: "deleted:" + t.SourceID, RefundOf: t.SourceID,
		AmountMinor: t.AmountMinor, Currency: t.Currency, At: time.Now().UTC()})
}

// partnerBillingConversionJob credits one synced payment or refund in
// every program that takes sales from its provider.
func (s *Server) partnerBillingConversionJob(ctx context.Context, job jobs.Job) error {
	var c partnerBillingConversion
	if err := json.Unmarshal(job.Payload, &c); err != nil || job.WorkspaceID == nil || !validUUID(c.RecordID) || c.ExternalID == "" {
		return fmt.Errorf("%w: bad payload", jobs.ErrPermanent)
	}
	ws := *job.WorkspaceID
	// Jobs queued before the ledger ID was included use the same resolver.
	if c.PaymentID == "" && c.Brand != "" && c.Type == "sale" {
		if err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			payment, err := resolveLedgerPayment(ctx, tx, ws, c.Brand, c.RecordID, []string{c.ExternalID}, nil)
			if errors.Is(err, errPaymentReferencesConflict) {
				return nil
			}
			if err == nil && payment.ID != "" {
				c.PaymentID, c.AmountMinor, c.Currency = payment.ID, payment.AmountMinor, payment.Currency
			}
			return err
		}); err != nil {
			return err
		}
	}
	var rows pgx.Rows
	var err error
	if c.RefundTransactionID != "" {
		rows, err = s.pool.Query(ctx, `SELECT DISTINCT v.program_id::text FROM partner_conversions v
			JOIN transactions r ON r.workspace_id=v.workspace_id AND r.brand_id=v.brand_id
				AND r.id=$4 AND r.payment_id=v.payment_id AND r.status='succeeded'
			WHERE v.workspace_id=$1 AND v.brand_id=$2 AND v.type='sale' AND v.payment_id=$3
			  AND ($5='' OR v.program_id=NULLIF($5,'')::uuid)`, ws, c.Brand, c.PaymentID, c.RefundTransactionID, c.Program)
	} else {
		rows, err = s.pool.Query(ctx, `SELECT id::text FROM partner_programs WHERE workspace_id=$1 AND sales_source=$2 AND status='active'
			AND ($3='' OR brand_id=NULLIF($3,'')::uuid)`, ws, c.Provider, c.Brand)
	}
	if err != nil {
		return err
	}
	programs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if c.Type == "refund" && c.RefundOf != "" && c.RefundTransactionID == "" {
		// The sale's job, queued by the same sync, may not have run yet:
		// a refund before its sale would find nothing to take back.
		var waiting bool
		err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE workspace_id=$1 AND kind=$2 AND idempotency_key=$3 AND status IN ('queued','running'))`,
			ws, jobPartnerBillingConversion, billingConversionKey(partnerBillingConversion{Provider: c.Provider, Brand: c.Brand, Type: "sale", ExternalID: c.RefundOf})).Scan(&waiting)
		if err != nil {
			return err
		}
		if waiting {
			return errors.New("partners: the refunded payment isn't credited yet")
		}
	}
	at := c.At.UTC().Format(time.RFC3339Nano)
	for _, p := range programs {
		amount := c.AmountMinor
		in := conversionInput{Type: c.Type, Program: p, RecordID: c.RecordID, ExternalID: c.ExternalID, RefundOf: c.RefundOf,
			AmountCents: &amount, Currency: c.Currency, OccurredAt: &at, linkedPaymentID: c.LinkedPaymentID,
			billingBrand: c.Brand, paymentID: c.PaymentID, refundTransactionID: c.RefundTransactionID}
		if plugins.IsID(c.Provider) {
			in.billingPlugin, in.billingBrand = c.Provider, c.Brand
		}
		if err := in.check(time.Now()); err != nil {
			// Too old or malformed for a conversion: nothing to retry.
			s.log.WarnContext(ctx, "partners: billing payment not taken", "workspace_id", ws, "program_id", p, "err", err)
			continue
		}
		if _, err := s.recordPartnerConversion(ctx, ws, nil, in, "billing"); errors.Is(err, errConflict) {
			_, err = s.recordPartnerConversion(ctx, ws, nil, in, "billing")
			if err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
	}
	return nil
}

// ---- Promo codes in the billing account ----

type partnerPromoJob struct {
	Force bool   `json:"force,omitempty"`
	ID    string `json:"id"`
}

// partnerPromoCodeJob makes a partner's promo code in the workspace's
// billing account and records how it went on the code.
func (s *Server) partnerPromoCodeJob(ctx context.Context, job jobs.Job) error {
	var p partnerPromoJob
	if err := json.Unmarshal(job.Payload, &p); err != nil || job.WorkspaceID == nil || !validUUID(p.ID) {
		return fmt.Errorf("%w: bad payload", jobs.ErrPermanent)
	}
	ws := *job.WorkspaceID

	var code, coupon, membership string
	var external *string
	var raw []byte
	var rules connectors.PromoCodeRules
	var integration *string
	err := s.pool.QueryRow(ctx, `SELECT code, coupon, integration_id::text, membership_id::text,external_id,rules FROM partner_promo_codes
		WHERE workspace_id = $1 AND id = $2 AND (sync_status = 'pending' OR $3)`, ws, p.ID, p.Force).Scan(&code, &coupon, &integration, &membership, &external, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	fail := func(code string, err error) error {
		track.Fail(ctx, s.log, track.Event{Name: "partner.promo_code_failed", WorkspaceID: ws, Surface: "job",
			Props: map[string]any{"partner_id": membership}}, code, err)
		_, uerr := s.pool.Exec(ctx, `UPDATE partner_promo_codes SET sync_status = 'failed', sync_error = $2 WHERE id = $1 AND workspace_id=$3 AND rules=$4::jsonb`, p.ID, cutUTF8(err.Error(), 500), ws, raw)
		return uerr
	}
	if integration == nil {
		return fail("connector_needed", errors.New("the billing connection was removed"))
	}
	o, err := s.integrations.Open(ctx, s.pool, ws, *integration)
	if errors.Is(err, connectors.ErrNotFound) {
		return fail("connector_needed", errors.New("the billing connection was removed"))
	}
	if err != nil {
		return err
	}
	writer, ok := connectors.As[connectors.PromoCodeWriter](o.Connector)
	if !ok || o.Status != connectors.StatusConnected {
		return fail("connector_needed", errors.New("the billing connection can't make promo codes, or isn't connected"))
	}

	_ = json.Unmarshal(raw, &rules)
	if rules.StartsAt != nil && rules.StartsAt.After(time.Now()) {
		return nil
	} // creation is queued at its start time
	var id string
	if _, ok := connectors.As[connectors.ManagedPromoCodeWriter](o.Connector); !ok && string(raw) != "{}" {
		return fail("connector_needed", errors.New("the billing connector does not support these coupon restrictions"))
	}
	if rich, ok := connectors.As[connectors.ManagedPromoCodeWriter](o.Connector); ok && string(raw) != "{}" {
		if external != nil && *external != "" {
			id = *external
			active := !rules.Disabled && (rules.EndsAt == nil || rules.EndsAt.After(time.Now()))
			err = rich.SetPromoCodeActive(ctx, s.integrations.Client, o.Creds, id, active)
		} else {
			id, err = rich.CreateManagedPromoCode(ctx, s.integrations.Client, o.Creds, code, coupon, rules, map[string]string{"outflare_partner": membership, "outflare_promo_code": p.ID})
			if err == nil {
				err = rich.SetPromoCodeActive(ctx, s.integrations.Client, o.Creds, id, !rules.Disabled && (rules.EndsAt == nil || rules.EndsAt.After(time.Now())))
			}
		}
	} else {
		id, err = writer.CreatePromoCode(ctx, s.integrations.Client, o.Creds, code, coupon, map[string]string{"outflare_partner": membership, "outflare_promo_code": p.ID})
	}

	if err != nil {
		if connectors.KindOf(err) == connectors.ErrUnavailable || connectors.KindOf(err) == connectors.ErrQuota {
			return err // tried again
		}
		return fail("connector_"+connectors.KindOf(err), err)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {

		var current bool
		if err := tx.QueryRow(ctx, `UPDATE partner_promo_codes SET sync_status=CASE WHEN rules=$3::jsonb THEN 'created' ELSE 'pending' END, external_id=$2,sync_error='' WHERE workspace_id=$4 AND id=$1 RETURNING rules=$3::jsonb`, p.ID, id, raw, ws).Scan(&current); err != nil {
			return err
		}
		if !current {
			if _, err := jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: jobPartnerPromoCode, WorkspaceID: &ws, Payload: partnerPromoJob{ID: p.ID, Force: true}, MaxAttempts: 5}); err != nil {
				return err
			}
		}

		return partnerRecord(ctx, tx, nil, ws, "partner.promo_code_created", "partner", membership,
			map[string]any{"promo_code_id": p.ID, "connector": o.Connector.Definition().ID})
	})
}
