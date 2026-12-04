package api

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
)

var errPaymentReferencesConflict = errors.New("payment references identify several payments. Use the full source_id")

type paymentReferenceConflict struct {
	brand  string
	report newTransaction
}

func (e *paymentReferenceConflict) Error() string { return errPaymentReferencesConflict.Error() }
func (e *paymentReferenceConflict) Unwrap() error { return errPaymentReferencesConflict }

func references(id string, more []string) []string {
	refs := make([]string, 0, 1+len(more))
	for _, ref := range append([]string{id}, more...) {
		if ref = strings.TrimSpace(ref); ref != "" && len(ref) <= 200 && !slices.Contains(refs, ref) {
			refs = append(refs, ref)
		}
	}
	return refs
}

func validPaymentReferences(refs []string) bool {
	if len(refs) > 20 {
		return false
	}
	for _, ref := range refs {
		if len(ref) > 200 || strings.TrimSpace(ref) == "" {
			return false
		}
	}
	return true
}

// A brand's ledger writes take turns while they resolve references, attach
// aliases, and record the money. The lock also covers previously unseen IDs.
func lockPaymentLedger(ctx context.Context, tx pgx.Tx, brand string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('payments:' || $1::uuid::text,0))`, brand)
	return err
}

// resolveLedgerPayment is the shared lookup. Only payment writers supply a
// guess, and only an absence of shared references permits the old heuristic.
func resolveLedgerPayment(ctx context.Context, tx pgx.Tx, ws, brand, buyer string, refs []string, guess *newTransaction) (transactionView, error) {
	var v transactionView
	if len(refs) > 0 {
		rows, err := tx.Query(ctx, `SELECT `+transactionColumns+` FROM payment_reference_hits($1,$2,$3,NULLIF($4,'')::uuid) hits(id)
			JOIN transactions t ON t.id=hits.id AND t.workspace_id=$1 AND t.brand_id=$2 LIMIT 2`, ws, brand, refs, buyer)
		if err != nil {
			return v, err
		}
		hits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (transactionView, error) { return scanTransaction(row) })
		if err != nil {
			return v, err
		}
		if len(hits) > 1 {
			return v, errPaymentReferencesConflict
		}
		if len(hits) == 1 {
			return hits[0], nil
		}
	}
	if guess == nil || buyer == "" {
		return v, nil
	}
	_, _, scoped := pluginChargeID(guess.SourceID)
	if scoped && !plugins.IsID(guess.Source) {
		return v, nil
	}
	v, err := scanTransaction(tx.QueryRow(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind='payment' AND t.record_id=$3
		AND t.source<>$4 AND t.amount_minor=$5 AND t.currency=$6
		AND t.occurred_at BETWEEN $7::timestamptz-$8::interval AND $7::timestamptz+$8::interval
		AND NOT EXISTS (SELECT 1 FROM unnest(t.copies) c WHERE starts_with(c,$4 || ':'))
		AND (NOT $9 OR NOT EXISTS (SELECT 1 FROM unnest(t.reference_ids || ARRAY[t.source_id]) r
			WHERE plugin_payment_namespace(r) IS NOT NULL))
		ORDER BY abs(extract(epoch FROM t.occurred_at-$7::timestamptz)),t.id LIMIT 1`,
		ws, brand, buyer, guess.Source, guess.AmountMinor, guess.Currency, guess.OccurredAt, paymentWindow.String(), scoped))
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return v, err
}

func ledgerConflict(ctx context.Context, tx pgx.Tx, p *principal, ws, brand string, n newTransaction) error {
	conflict := &paymentReferenceConflict{brand, n}
	if err := conflict.audit(ctx, tx, p, ws); err != nil {
		return err
	}
	return conflict
}

func (e *paymentReferenceConflict) audit(ctx context.Context, tx pgx.Tx, p *principal, ws string) error {
	n := e.report
	return record(ctx, tx, p, ws, "transaction.reference_conflict", "brand", e.brand,
		map[string]any{"brand_id": e.brand, "kind": n.Kind, "source": n.Source, "source_id": n.SourceID,
			"reference_ids": n.ReferenceIDs, "payment_references": n.PaymentReferences})
}

func addTransaction(ctx context.Context, tx pgx.Tx, p *principal, ws, brand string, n newTransaction) (v transactionView, created, merged bool, err error) {
	if err = lockPaymentLedger(ctx, tx, brand); err != nil {
		return
	}
	n.ReferenceIDs = references(n.SourceID, n.ReferenceIDs)
	n.PaymentReferences = references(n.RefundOf, n.PaymentReferences)

	switch n.Kind {
	case "payment":
		var namespace string
		for _, ref := range n.ReferenceIDs {
			if _, _, qualified := pluginChargeID(ref); !qualified {
				continue
			}
			merchant, _, _ := strings.Cut(ref, ":")
			if namespace != "" && namespace != merchant {
				err = ledgerConflict(ctx, tx, p, ws, brand, n)
				return
			}
			namespace = merchant
		}
		v, err = resolveLedgerPayment(ctx, tx, ws, brand, n.RecordID, n.ReferenceIDs, nil)
		if errors.Is(err, errPaymentReferencesConflict) {
			err = ledgerConflict(ctx, tx, p, ws, brand, n)
		}
		if err != nil {
			return
		}
		matched := v.ID != ""
		if !matched {
			// Keep merchant selection at the plugin boundary when a first-party
			// reporter supplies only a local charge number.
			if (n.Source == "api" || n.Source == orderSource && n.MerchantReference != "") && namespace == "" {
				raw := n.SourceID
				if n.Source == orderSource {
					raw = n.MerchantReference
				}
				var ambiguous bool
				err = tx.QueryRow(ctx, `SELECT count(*)>1 FROM plugin_payment_namespaces($1,$2,NULLIF($3,'')::uuid,$4,$5)`,
					ws, brand, n.RecordID, n.Currency, raw).Scan(&ambiguous)
				if err != nil {
					return
				}
				if ambiguous {
					err = errInvalid("use the full source_id because several merchants can use this payment reference")
					return
				}
			}
			v, err = resolveLedgerPayment(ctx, tx, ws, brand, n.RecordID, nil, &n)
			if err != nil {
				return
			}
		}
		if v.ID != "" {
			merged = v.Source != n.Source || v.SourceID != n.SourceID
			if merged {
				err = paymentMerged(ctx, tx, p, ws, brand, n.Source, n.SourceID, n.AmountMinor, n.Currency, n.OccurredAt,
					knownPayment{id: v.ID, source: v.Source, sourceID: v.SourceID, amountMinor: v.AmountMinor, currency: v.Currency,
						occurredAt: v.OccurredAt, matchedByID: matched})
				if err != nil {
					return
				}
			}
		}
	case "refund", "chargeback":
		v, err = resolveLedgerRefund(ctx, tx, p, ws, brand, &n)
		if err != nil {
			return
		}
		merged = v.ID != "" && (v.Source != n.Source || v.SourceID != n.SourceID)
	}
	if v.ID == "" {
		v, created, err = saveTransaction(ctx, tx, p, ws, brand, n)
		if err != nil {
			return
		}
		if !created {
			if err = paymentResent(ctx, tx, p, ws, v, n.OccurredAt); err != nil {
				return
			}
		}
	} else {
		var updated transactionView
		updated, err = updateLedgerTransaction(ctx, tx, p, ws, brand, v, n)
		if err != nil {
			return
		}
		v = updated
		if !merged {
			if err = paymentResent(ctx, tx, p, ws, v, n.OccurredAt); err != nil {
				return
			}
		}
	}
	var props map[string]any
	if v.Source == n.Source {
		props = n.BillingProperties
	}
	if _, err = countPaymentWithProperties(ctx, tx, ws, v, props); err != nil {
		return
	}
	if v.Kind == "payment" && v.Status == "succeeded" && v.RecordID != nil {
		if (n.Source == "api" || n.Source == orderSource) && v.Source != "api" && v.Source != orderSource {
			if err = queueProviderPayment(ctx, tx, ws, salesFromTransactions, v); err != nil {
				return
			}
		}
		if err = queuePaymentProviders(ctx, tx, ws, v); err != nil {
			return
		}
		err = countWaitingRefunds(ctx, tx, ws, v)
	}
	return
}

func updateLedgerTransaction(ctx context.Context, tx pgx.Tx, p *principal, ws, brand string, v transactionView, n newTransaction) (transactionView, error) {
	status := v.Status
	if v.Source == n.Source && v.SourceID == n.SourceID || n.Status == "succeeded" {
		status = n.Status
	}
	updated, err := scanTransaction(tx.QueryRow(ctx, `UPDATE transactions t SET
		reference_ids=ARRAY(SELECT DISTINCT r FROM unnest(t.reference_ids || $4::text[]) r),
		payment_references=ARRAY(SELECT DISTINCT r FROM unnest(t.payment_references || $5::text[]) r),
		record_id=COALESCE(t.record_id,NULLIF($6,'')::uuid), product_id=COALESCE(t.product_id,NULLIF($7,'')::uuid),
		payment_id=COALESCE(t.payment_id,NULLIF($8,'')::uuid),
		refund_of=CASE WHEN t.payment_id IS NULL AND $8<>'' THEN $9 ELSE t.refund_of END,
		status=$10,updated_at=CASE WHEN t.status<>$10 THEN now() ELSE t.updated_at END
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.id=$3 RETURNING `+transactionColumns,
		ws, brand, v.ID, n.ReferenceIDs, n.PaymentReferences, n.RecordID, n.ProductID, n.PaymentID, n.RefundOf, status))
	if err != nil {
		return updated, err
	}
	if updated.Status != v.Status {
		if err := record(ctx, tx, p, ws, "transaction.updated", "transaction", v.ID,
			map[string]any{"brand_id": brand, "kind": v.Kind, "source": v.Source, "source_id": v.SourceID,
				"status": updated.Status, "from_status": v.Status, "record_id": updated.RecordID,
				"amount_minor": v.AmountMinor, "currency": v.Currency}); err != nil {
			return updated, err
		}
	}
	if v.PaymentID == nil && updated.PaymentID != nil {
		err = record(ctx, tx, p, ws, "transaction.refund_linked", "transaction", v.ID,
			map[string]any{"brand_id": brand, "payment_id": *updated.PaymentID, "refund_of": updated.RefundOf, "from_refund_of": v.RefundOf})
	}
	return updated, err
}

func resolveLedgerRefund(ctx context.Context, tx pgx.Tx, p *principal, ws, brand string, n *newTransaction) (transactionView, error) {
	var v transactionView
	refs := n.PaymentReferences
	if n.PaymentID != "" {
		refs = []string{n.PaymentID}
	}
	paid, err := resolveLedgerPayment(ctx, tx, ws, brand, n.RecordID, refs, nil)
	if errors.Is(err, errPaymentReferencesConflict) {
		// The refund itself keeps every supplied payment reference while it waits.
		if err := ledgerConflict(ctx, tx, p, ws, brand, *n); !errors.Is(err, errPaymentReferencesConflict) {
			return v, err
		}
	} else if err != nil {
		return v, err
	}
	if paid.ID != "" {
		n.PaymentID, n.RefundOf = paid.ID, paid.SourceID
		if n.RecordID == "" {
			n.RecordID = deref(paid.RecordID)
		}
	} else {
		n.PaymentID = ""
	}
	v, err = scanTransaction(tx.QueryRow(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind IN ('refund','chargeback') AND (
			(t.source=$3 AND t.source_id=$4)
			OR (t.source<>$3 AND t.source_id=ANY($5) AND NOT starts_with(t.source,'plugin_')
				AND (t.payment_id=NULLIF($6,'')::uuid OR $6='' AND t.payment_references && $7))
			OR (t.source<>$3 AND t.payment_id=NULLIF($6,'')::uuid AND t.reference_ids && $5
				AND (NOT starts_with($3,'plugin_') OR NOT starts_with(t.source,'plugin_')))
			OR (t.source<>$3 AND $8 AND t.payment_id=NULLIF($6,'')::uuid AND t.amount_minor=$9 AND t.currency=$10
				AND t.occurred_at BETWEEN $11::timestamptz-$12::interval AND $11::timestamptz+$12::interval))
		ORDER BY (t.source=$3 AND t.source_id=$4) DESC,t.created_at,t.id LIMIT 1`,
		ws, brand, n.Source, n.SourceID, n.ReferenceIDs, n.PaymentID, n.PaymentReferences, n.GuessRefund, n.AmountMinor,
		n.Currency, n.OccurredAt, paymentWindow.String()))
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	if err == nil && v.PaymentID != nil && n.PaymentID != "" && *v.PaymentID != n.PaymentID {
		err = ledgerConflict(ctx, tx, p, ws, brand, *n)
	}
	return v, err
}

func countWaitingRefunds(ctx context.Context, tx pgx.Tx, ws string, paid transactionView) error {
	rows, err := tx.Query(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind IN ('refund','chargeback') AND t.status='succeeded'
		AND (t.payment_id=$3 OR t.payment_id IS NULL AND t.payment_references && $4)`,
		ws, paid.BrandID, paid.ID, references(paid.ID, references(paid.SourceID, paid.ReferenceIDs)))
	if err != nil {
		return err
	}
	refunds, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (transactionView, error) { return scanTransaction(row) })
	if err != nil {
		return err
	}
	for _, refund := range refunds {
		if refund.PaymentID == nil {
			resolved, err := resolveLedgerPayment(ctx, tx, ws, paid.BrandID, deref(refund.RecordID), refund.PaymentReferences, nil)
			if errors.Is(err, errPaymentReferencesConflict) || (err == nil && resolved.ID != paid.ID) {
				continue
			}
			if err != nil {
				return err
			}
		}
		if refund.PaymentID == nil || refund.RecordID == nil {
			var err error
			refund, err = updateLedgerTransaction(ctx, tx, nil, ws, paid.BrandID, refund, newTransaction{Source: refund.Source, SourceID: refund.SourceID,
				Status: refund.Status, RecordID: deref(paid.RecordID), PaymentID: paid.ID, RefundOf: paid.SourceID,
				ReferenceIDs: refund.ReferenceIDs, PaymentReferences: refund.PaymentReferences})
			if err != nil {
				return err
			}
		}
		if _, err := countPayment(ctx, tx, ws, refund); err != nil {
			return err
		}
	}
	return nil
}
