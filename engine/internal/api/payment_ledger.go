package api

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

var errPaymentReferencesConflict = errors.New("payment references identify several payments. Use the full source_id")
var errPaymentNeedsReview = errors.New("payment report is awaiting review")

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

type ledgerBuyer struct{ id, brand string }

// Reported money uses the buyer's verified user ID or existing record before
// choosing a workspace's default brand.
func ledgerReportBuyers(ctx context.Context, tx pgx.Tx, ws, preferred, recordID, userID, email string, allowed []string) ([]ledgerBuyer, error) {
	rows, err := tx.Query(ctx, `SELECT r.id::text,COALESCE(r.brand_id::text,'') FROM records r
		WHERE r.workspace_id=$1 AND r.merged_into IS NULL AND r.deleted_at IS NULL
		AND ($5::text[] IS NULL OR r.brand_id::text=ANY($5))
		AND (r.id=NULLIF($2,'')::uuid OR ($2='' AND EXISTS (
			SELECT 1 FROM record_identities i WHERE i.workspace_id=r.workspace_id AND i.record_id=r.id
			AND i.valid_to IS NULL AND ((i.namespace='user_id' AND i.verified AND i.value=$3) OR (i.namespace='email' AND i.value=$4)))))
		ORDER BY (r.brand_id::text=$6) DESC NULLS LAST,r.id LIMIT 2`,
		ws, recordID, userID, strings.ToLower(strings.TrimSpace(email)), allowed, preferred)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (ledgerBuyer, error) {
		var o ledgerBuyer
		return o, row.Scan(&o.id, &o.brand)
	})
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
	return guessLedgerPayment(ctx, tx, ws, brand, buyer, refs, *guess)
}

type ambiguousLedgerMatch struct{ candidates []string }

func (e *ambiguousLedgerMatch) Error() string { return "several transactions match this report" }

func guessLedgerPayment(ctx context.Context, tx pgx.Tx, ws, brand, buyer string, refs []string, guess newTransaction) (transactionView, error) {
	rows, err := tx.Query(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind='payment' AND t.record_id=$3
		AND t.source<>$4 AND t.amount_minor=$5 AND t.currency=$6 AND cardinality(t.match_candidates)=0
		AND t.occurred_at BETWEEN $7::timestamptz-$8::interval AND $7::timestamptz+$8::interval
		AND NOT EXISTS (SELECT 1 FROM unnest(t.copies) c WHERE starts_with(c,$4 || ':'))
		AND (NOT $9 OR NOT EXISTS (SELECT 1 FROM unnest(t.reference_ids || ARRAY[t.source_id]) r
			WHERE plugin_payment_namespace(r) IS NOT NULL))
		ORDER BY t.occurred_at,t.id LIMIT 50`,
		ws, brand, buyer, guess.Source, guess.AmountMinor, guess.Currency, guess.OccurredAt, paymentWindow.String(), hasMerchantReference(refs))
	if err != nil {
		return transactionView{}, err
	}
	return uniqueLedgerMatch(rows)
}

func hasMerchantReference(refs []string) bool {
	return slices.ContainsFunc(refs, func(ref string) bool {
		_, _, qualified := pluginChargeID(ref)
		return qualified
	})
}

func uniqueLedgerMatch(rows pgx.Rows) (transactionView, error) {
	matches, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (transactionView, error) { return scanTransaction(row) })
	if err != nil || len(matches) == 0 {
		return transactionView{}, err
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	ids := make([]string, len(matches))
	for i, match := range matches {
		ids[i] = match.ID
	}
	return transactionView{}, &ambiguousLedgerMatch{ids}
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
	v, err = scanTransaction(tx.QueryRow(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.source=$3 AND t.source_id=$4 AND cardinality(t.match_candidates)>0`,
		ws, brand, n.Source, n.SourceID))
	if !errors.Is(err, pgx.ErrNoRows) {
		return
	}
	err = nil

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
			if n.RecordID != "" {
				v, err = guessLedgerPayment(ctx, tx, ws, brand, n.RecordID, n.ReferenceIDs, n)
				if !holdAmbiguousReport(&n, err) && err != nil {
					return
				}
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
		if n.RefundIDs == nil {
			n.RefundIDs = n.ReferenceIDs
		}
		v, err = resolveLedgerRefund(ctx, tx, p, ws, brand, &n)
		if !holdAmbiguousReport(&n, err) && err != nil {
			return
		}
		merged = v.ID != "" && (v.Source != n.Source || v.SourceID != n.SourceID)
		if merged {
			if err = addCopy(ctx, tx, v.ID, n.Source, n.SourceID); err != nil {
				return
			}
		}
	}
	if v.ID == "" {
		v, created, err = saveTransaction(ctx, tx, p, ws, brand, n)
		if err != nil {
			return
		}
		if created && len(n.MatchCandidates) > 0 {
			if err = auditLedgerReview(ctx, tx, p, ws, brand, v.ID, n.MatchCandidates); err != nil {
				return
			}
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

func holdAmbiguousReport(n *newTransaction, err error) bool {
	var conflict *ambiguousLedgerMatch
	if !errors.As(err, &conflict) {
		return false
	}
	n.Status, n.MatchCandidates = "pending", conflict.candidates
	return true
}

func auditLedgerReview(ctx context.Context, tx pgx.Tx, p *principal, ws, brand, report string, candidates []string) error {
	return record(ctx, tx, p, ws, "transaction.reference_conflict", "transaction", report,
		map[string]any{"brand_id": brand, "reason": "ambiguous_match", "match_candidates": candidates})
}

func updateLedgerTransaction(ctx context.Context, tx pgx.Tx, p *principal, ws, brand string, v transactionView, n newTransaction) (transactionView, error) {
	status := v.Status
	if len(v.MatchCandidates) == 0 && (v.Source == n.Source && v.SourceID == n.SourceID || n.Status == "succeeded") {
		status = n.Status
	}
	updated, err := scanTransaction(tx.QueryRow(ctx, `UPDATE transactions t SET
		reference_ids=ARRAY(SELECT DISTINCT r FROM unnest(t.reference_ids || $4::text[]) r),
		payment_references=ARRAY(SELECT DISTINCT r FROM unnest(t.payment_references || $5::text[]) r),
		record_id=COALESCE(t.record_id,NULLIF($6,'')::uuid), product_id=COALESCE(t.product_id,NULLIF($7,'')::uuid),
		payment_id=COALESCE(t.payment_id,NULLIF($8,'')::uuid),
		refund_of=CASE WHEN t.payment_id IS NULL AND $8<>'' THEN $9 ELSE t.refund_of END,
		status=$10,refund_ids=ARRAY(SELECT DISTINCT r FROM unnest(t.refund_ids || $11::text[]) r),
		updated_at=CASE WHEN t.status<>$10 THEN now() ELSE t.updated_at END
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.id=$3 RETURNING `+transactionColumns,
		ws, brand, v.ID, n.ReferenceIDs, n.PaymentReferences, n.RecordID, n.ProductID, n.PaymentID, n.RefundOf, status, references("", n.RefundIDs)))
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
	// A delivery can replay the same source ID. Formal refund IDs can also be
	// shared across sources, but only for the same payment.
	v, err = scanTransaction(tx.QueryRow(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.source=$3 AND t.source_id=$4 AND t.kind=$5
		AND t.id::text<>$6`, ws, brand, n.Source, n.SourceID, n.Kind, n.SkipRefundID))
	if err == nil {
		if v.PaymentID != nil && n.PaymentID != "" && *v.PaymentID != n.PaymentID {
			return v, ledgerConflict(ctx, tx, p, ws, brand, *n)
		}
		return v, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return v, err
	}
	rows, err := tx.Query(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind=$3 AND t.id::text<>$4 AND cardinality(t.match_candidates)=0
		AND t.refund_ids && $5 AND (t.payment_id=NULLIF($6,'')::uuid OR
			(t.payment_id IS NULL AND t.payment_references && $7 AND NOT EXISTS (
				SELECT 1 FROM unnest(t.payment_references) a CROSS JOIN unnest($7::text[]) b
				WHERE plugin_payment_namespace(a)<>plugin_payment_namespace(b))))
		ORDER BY t.created_at,t.id LIMIT 50`, ws, brand, n.Kind, n.SkipRefundID, n.RefundIDs, n.PaymentID, n.PaymentReferences)
	if err != nil {
		return v, err
	}
	v, err = uniqueLedgerMatch(rows)
	if err != nil || v.ID != "" || n.PaymentID == "" {
		return v, err
	}
	rows, err = tx.Query(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind=$3 AND t.id::text<>$4 AND cardinality(t.match_candidates)=0
		AND t.payment_id=$5 AND (t.source<>$6 OR EXISTS (
			SELECT 1 FROM unnest(t.copies) c WHERE split_part(c,':',1)<>$6))
		AND (cardinality(t.refund_ids)=0 OR cardinality($7::text[])=0)
		AND t.amount_minor=$8 AND t.currency=$9
		AND t.occurred_at BETWEEN $10::timestamptz-$11::interval AND $10::timestamptz+$11::interval
		ORDER BY t.created_at,t.id LIMIT 50`, ws, brand, n.Kind, n.SkipRefundID,
		n.PaymentID, n.Source, n.RefundIDs, n.AmountMinor, n.Currency, n.OccurredAt, paymentWindow.String())
	if err != nil {
		return v, err
	}
	return uniqueLedgerMatch(rows)
}

func countWaitingRefunds(ctx context.Context, tx pgx.Tx, ws string, paid transactionView) error {
	rows, err := tx.Query(ctx, `SELECT `+transactionColumns+` FROM transactions t
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.kind IN ('refund','chargeback') AND t.status='succeeded'
		AND (t.payment_id=$3 OR t.payment_id IS NULL AND t.payment_references && $4)
		ORDER BY cardinality(t.refund_ids)>0 DESC,t.created_at,t.id`,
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
			report := newTransaction{Kind: refund.Kind, Status: refund.Status, Source: refund.Source, SourceID: refund.SourceID,
				RecordID: deref(refund.RecordID), PaymentID: paid.ID, RefundOf: paid.SourceID, AmountMinor: refund.AmountMinor,
				Currency: refund.Currency, OccurredAt: refund.OccurredAt, ReferenceIDs: refund.ReferenceIDs,
				PaymentReferences: refund.PaymentReferences, RefundIDs: refund.RefundIDs, SkipRefundID: refund.ID}
			match, err := resolveLedgerRefund(ctx, tx, nil, ws, paid.BrandID, &report)
			if holdAmbiguousReport(&report, err) {
				if _, err := tx.Exec(ctx, `UPDATE transactions SET status='pending',match_candidates=$4
					WHERE workspace_id=$1 AND brand_id=$2 AND id=$3`, ws, paid.BrandID, refund.ID, report.MatchCandidates); err != nil {
					return err
				}
				if err := auditLedgerReview(ctx, tx, nil, ws, paid.BrandID, refund.ID, report.MatchCandidates); err != nil {
					return err
				}
				continue
			}
			if err != nil {
				return err
			}
			if match.ID != "" && match.PaymentID != nil {
				if err := mergeLedgerReport(ctx, tx, nil, ws, paid.BrandID, refund, match); err != nil {
					return err
				}
				continue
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

// A saved report can become a duplicate when its parent arrives, or after a
// person selects one of the proposed matches. Keep its references on the
// original transaction, which has already accounted for the money.
func mergeLedgerReport(ctx context.Context, tx pgx.Tx, p *principal, ws, brand string, report, keeper transactionView) error {
	if report.Kind == "payment" {
		if err := paymentMerged(ctx, tx, p, ws, brand, report.Source, report.SourceID, report.AmountMinor, report.Currency, report.OccurredAt,
			knownPayment{id: keeper.ID, source: keeper.Source, sourceID: keeper.SourceID, amountMinor: keeper.AmountMinor,
				currency: keeper.Currency, occurredAt: keeper.OccurredAt}); err != nil {
			return err
		}
	} else if err := record(ctx, tx, p, ws, "transaction.merged", "transaction", keeper.ID,
		map[string]any{"brand_id": brand, "kind": report.Kind, "source": report.Source, "source_id": report.SourceID,
			"matched_by": "duplicate", "kept_source": keeper.Source, "kept_source_id": keeper.SourceID}); err != nil {
		return err
	}
	if report.Kind != "payment" {
		if err := addCopy(ctx, tx, keeper.ID, report.Source, report.SourceID); err != nil {
			return err
		}
	}
	if _, err := updateLedgerTransaction(ctx, tx, p, ws, brand, keeper, newTransaction{
		Source: keeper.Source, SourceID: keeper.SourceID, Status: keeper.Status, RecordID: deref(report.RecordID),
		ReferenceIDs: report.ReferenceIDs, PaymentReferences: report.PaymentReferences, RefundIDs: report.RefundIDs,
	}); err != nil {
		return err
	}
	if report.Kind != "payment" {
		if _, err := tx.Exec(ctx, `UPDATE customer_events SET properties=jsonb_set(properties,'{outflare_refund}',to_jsonb($4::text))
			WHERE workspace_id=$1 AND brand_id=$2 AND properties->>'outflare_refund'=$3`, ws, brand, report.ID, keeper.ID); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `DELETE FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND id=$3`, ws, brand, report.ID)
	return err
}
