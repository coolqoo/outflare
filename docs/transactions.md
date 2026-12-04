# Transactions

A brand's transactions are its payments, refunds, chargebacks and credits, one row each. They come from these sources:

- **Billing connectors** (Stripe and the others under Settings → Connections). Each charge and refund the sync reads after its first full read becomes a transaction of the payer's brand. Transactions start when the connection does: nothing from before is rebuilt.
- **The API**, for your own billing: `POST /v1/brands/{brand}/transactions` (MCP `record_transaction`).
- **Order Completed events** with revenue, sent from your servers ([product events](customers.md)).

However a payment arrives, it is kept once and counted once (see [One payment, counted once](#one-payment-counted-once)).

```http
POST /v1/brands/{brand}/transactions
{
  "kind": "payment",
  "amount_minor": 4900,
  "currency": "EUR",
  "source_id": "inv_1042",
  "record_id": "…",
  "product": "pro",
  "status": "succeeded"
}
```

- `kind` is `payment`, `refund`, `chargeback` or `credit`. `amount_minor` is in the currency's minor unit (cents) and never negative: the kind says which way the money went. A refund or chargeback names the payment it gives back with `refund_of` (see "Refunds, counted once").
- `source_id` is your id for it. Sending the same one again never adds it twice: the answer is the transaction already saved (200 instead of 201), with its `status` updated when it changed (`succeeded`, `pending`, `failed` or `reversed`).
- `record_id` is the person or company who paid. Without it, `user_id` is your own id for them (the `userId` your events send), and Outflare finds the person who has it. `product` is one of the brand's [products](product-lifecycle.md) by id or key. All three are optional, but a payment without a person counts for nothing beyond the brand's totals: send `record_id` or `user_id` so it reaches revenue by channel and your ad networks.
- `occurred_at` is when it happened, now by default.

## One payment, counted once

Revenue, [attribution](attribution.md) and the [conversions sent back to ad networks](paid-media.md#sending-conversions-back) count payments as `payment.succeeded` events, and refunds as `payment.refunded`. Every payment becomes exactly one of them, whichever way it arrives:

- **A transaction from the API.** A `succeeded` payment with a person (`record_id` or `user_id`) is a `payment.succeeded` event, and a refund or chargeback is a `payment.refunded` for the payment it names in `refund_of`. One that is `pending` counts when it is sent again as `succeeded`. Credits never count.
- **An Order Completed event.** A track event named `Order Completed` (stored as `order_completed`), sent from your servers for a known person, with `revenue` (or `total`, or `value`) above zero in major units (`49.00`) and a `currency` (the brand's when left out), is a payment. It is saved as a transaction (`source` `events`) and counted as a `payment.succeeded` event. An order uses `order_id`, `orderId`, `transaction_id`, `payment_id` or the message ID as its source ID, in that order. The ledger records every supplied reference against the same Outflare payment ID. When the order names one of the brand's [products](product-lifecycle.md) in `product`, the payment is about that product too, so it moves the company's lifecycle stage for it; a payment sent first without a product learns it from its order. Events from the website snippet never count as money, since anyone can send them.
- **A server report named `payment.succeeded`** uses a payment reference such as `payment_id` and a positive `amount_minor` for a known person. It books a ledger payment and releases any waiting refunds. The original delivery is kept as `payment.reported`.
- **A billing connector**, such as Stripe, looks up the payment on both the first import and later syncs. A match attaches the provider ID to the existing payment. The first import continues to put unmatched historical activity in the customer timeline. Historical charges that resolve a waiting ledger refund are booked with that refund.

**When the same payment arrives twice**, from two of these, it is kept once and counted once. Outflare takes them as the same payment when:

1. **They share an id.** An order's `order_id`, `transaction_id`, and `payment_id` can each identify the same payment. Use a reference that uniquely names the payment to report it again or to refund it, even if the refund arrives first.
2. **With no shared id**, the same buyer, amount and currency within 15 minutes can identify a payment when exactly one payment is waiting for a copy from that source.

Outflare determines the brand and merchant before matching. Send a workspace-level partner refund to `POST /v1/workspaces/{ws}/partner-refunds`. The buyer or an existing payment can identify the brand. A route or program that names a brand has to agree with this ownership. If ownership is ambiguous or conflicts, the response says `payment_review`. List workspace reports for review with `GET /v1/workspaces/{ws}/partner-refunds`. Once the brand is confirmed, resubmit the same refund ID to that brand's endpoint.

Payment plugins scope charge IDs to the merchant. A full merchant-qualified reference in any field constrains both ID matching and the 15-minute lookup. For the same brand, buyer and currency, a raw charge ID counts once if it uniquely identifies the merchant. The first report sets the amount for revenue and partner commissions. If an order reports 100 before the plugin reports 108 with tax, Outflare keeps 100. If the plugin arrives first, Outflare keeps 108.

When the raw ID could name more than one merchant, send the full merchant-qualified `source_id` shown in the transaction ledger. Use it as `source_id` in the transactions API, as the order's payment reference (for example, `payment_id`), or as `external_id` in a partner sale report. Each merchant's full ID identifies a separate payment, even if the buyer, amount and time are the same. To update the status of an existing API payment, resend its original `source_id`.

A partner sale keeps the first accepted `external_id` in its program. Once a ledger payment is linked, every accepted reference for that payment identifies the same sale and the program credits it once. A linked refund credits the reversal of that sale, using its own refund transaction ID.

Outflare resolves shared references, records any new aliases and books the payment in the same transaction. If different references point to different payments, the audit log records the conflicting submission for review. Use `reference_ids` to send additional transaction IDs through the API and `payment_references` to send additional references of a refund's original payment. The ledger keeps a refund's references while it waits for the original payment.

When the amount and time match several transactions, Outflare saves the original report and shows its candidates under **Developer setup → Payment and refund matches**. Select the transaction that already accounts for the money. Pending reports add zero revenue and zero refunds while they await review. The same operation is available through `mergeBrandDuplicatePayments` with the report and candidate IDs.

Keep a stable message ID on retries. Message IDs identify deliveries, while payment and refund IDs identify the money described by those deliveries. Webhooks can arrive more than once or out of order. [Stripe webhook delivery](https://docs.stripe.com/webhooks)

The one that arrives second is answered as the first: the API returns the transaction already saved (`200`), a billing sync skips the charge, and the order event gets the property `outflare_payment`, the message id of the `payment.succeeded` it is counted as. A transaction sent without a person learns it from its order event, and counts from then on.

So that each payment counts once in your reports and ad networks, count **`payment.succeeded`** (valued at `amount_minor`, in minor units) in [conversion definitions](conversions.md) and ad conversion rules, not `order_completed`. Attribution already leaves out an order that was counted as a payment whenever it counts `payment.succeeded`.

An Order Completed event, sent from your server to `POST /v1/brands/{brand}/events`:

```json
{"type": "track", "userId": "u_123", "event": "Order Completed", "messageId": "order-ch_1042",
 "properties": {"order_id": "ch_1042", "revenue": 49.00, "currency": "USD"}}
```

The same payment as a transaction, to `POST /v1/brands/{brand}/transactions`, counted once with the event above:

```json
{"kind": "payment", "amount_minor": 4900, "currency": "USD", "source_id": "ch_1042", "user_id": "u_123"}
```

Send every payment that brings money in: a top-up of a prepaid balance is a payment, but spending that balance on a plan is not, or the same money counts twice.

## Refunds, counted once

Refunds follow the same rule as payments: send them as a transaction, as an event, or both, and each counts once.

- **A refund transaction** has `kind` `refund` (or `chargeback`) and names its payment in `refund_of`. Use the payment's `source_id`, the original `order_id` or `messageId` from Order Completed, or Outflare's transaction ID. The refund stores the payment's `source_id`.
- **An Order Refunded event**, from your server for a known person, uses the same references in `order_id`, `transaction_id`, or `payment_id`. Its amount is `amount` (or `revenue`, `total`, `value`) in major units, and the whole payment when none is given. Its own id is `refund_id`, else its `messageId`, and its properties get `outflare_refund`, the refund's transaction id.
- **A server report named `payment.refunded`** uses `payment_id` or `payment_source_id`, and `amount_minor` in minor units. Send a stable `refund_id` (or `messageId`). The original report is stored as `payment.refund_reported` when the ledger handles the refund. The ledger emits the financial `payment.refunded` once.
- **Formal refund IDs** such as the transaction API's `source_id` and the event's `refund_id` identify individual refunds. A replay of the same refund ID counts once. Two different formal IDs can each refund the same payment for the same amount. [Stripe refund IDs](https://docs.stripe.com/api/refunds/object) · [Stripe partial refunds](https://docs.stripe.com/api/refunds/create)
- **Refund reports with only a message ID** can match across sources when the brand, payment, amount and currency agree within 15 minutes and there is exactly one compatible refund. When the formal ID arrives it is attached to the existing refund. With several candidates, the report waits for review.

A refund counts as `payment.refunded` once its payment is known. One that arrives before its payment waits and counts when the payment comes. One that names an id no payment has is listed on [Developer setup](developer-setup.md) under **Refunds to match**, to link to its payment by hand (`POST /v1/brands/{brand}/transactions/{transaction}/refund-of`). A counted refund comes off its payment's revenue and [lowers its conversion in ad networks](paid-media.md#refunds).

Restoring a transaction from **Recently deleted** within seven days restores its original UUID and relinks the surviving refunds and partner conversions that lost that reference. A link made after deletion takes precedence. Restoration creates no new payment event, refund event or commission.

```json
{"kind": "refund", "amount_minor": 4900, "currency": "USD", "source_id": "re_2001", "refund_of": "ch_1042", "user_id": "u_123"}
```

The same refund as an event, counted once with the transaction above:

```json
{"type": "track", "userId": "u_123", "event": "Order Refunded", "messageId": "refund-re_2001",
 "properties": {"order_id": "ch_1042", "refund_id": "re_2001", "amount": 49.00, "currency": "USD"}}
```

## Failed payments and disputes

Two more events say when a payment went wrong for a known person. Neither is money: revenue, attribution and ad conversions never count them.

- **`payment.failed`**: a payment transaction sent with `status` `failed` (a declined card, a bounced transfer). Its properties are `payment_id` (your `source_id`), `amount_minor`, `currency` and `transaction_id`. When the retry goes through, send the same `source_id` as `succeeded`: the payment then counts, and the failure stays in the person's history.
- **`payment.disputed`**: a transaction of `kind` `chargeback`. Its properties are `dispute_id` (your `source_id`), `payment_id` (the payment it disputes), `amount_minor`, `currency` and `transaction_id`. The money still comes off as a `payment.refunded`, as before.

Each is written once per `source_id`. Use them in segments, journeys, lifecycle moves and alerts, for example everyone whose payment failed in the last 7 days. They come from transactions sent to the API; a billing connector doesn't write them yet.

## Subscriptions from your own billing

A billing connector writes each customer's subscriptions as it reads them. When you bill with your own system, send them yourself: `POST /v1/brands/{brand}/billing-subscriptions` (MCP `save_billing_subscription`), once when a subscription starts and again whenever it changes.

```http
POST /v1/brands/{brand}/billing-subscriptions
{
  "source_id": "sub_1042",
  "user_id": "u_123",
  "status": "active",
  "plan": "Pro",
  "product": "pro",
  "price_id": "pro_monthly",
  "interval": "month",
  "amount_minor": 4900,
  "currency": "USD",
  "started_at": "2026-08-01T09:00:00Z"
}
```

- `source_id` is your id for the subscription. The same one sent again updates the subscription saved (200 instead of 201) and never adds a second.
- `record_id` or `user_id` says whose it is. A `user_id` must already be known: send an identify for them first.
- `status` is `trialing`, `active`, `past_due` or `canceled` (`active` by default). `canceled_at` is when it ended, now by default.
- `amount_minor` is what one `interval` (`day`, `week`, `month` or `year`) costs, in minor units. Monthly revenue counts a twelfth of a yearly amount.
- `plan`, `product` (one of the brand's [products](product-lifecycle.md)) and `price_id` are optional.

What changes is written on the person's timeline, the same events a billing connector writes: `subscription.started` once (at `started_at`), `subscription.changed` when the price or amount moves, and `subscription.canceled` once. Their `mrr`, `billing_status` and `billing_plan`, the brand's Revenue page and the [lifecycle stages](product-lifecycle.md) that move on subscription events all follow.

**History.** Send every existing subscription once, each with its real `started_at` (and `canceled_at` for the ones that ended). Sending one again later changes nothing unless it changed.

**Payments are separate.** A subscription says what someone is signed up to pay; each charge is still a payment, sent as a transaction or an Order Completed event as above.

`GET /v1/brands/{brand}/billing-subscriptions` lists them (MCP `list_billing_subscriptions`): `?record=` for one person or company, `?status=` for one status. Subscriptions from billing connectors are in the same list, with their `provider`.

## Currencies

Each amount is kept in its own currency and converted to the brand's (`currency` on the brand, USD by default; `PATCH /v1/workspaces/{ws}/brands/{brand}`) at that day's European Central Bank rate: `brand_amount_minor`. When the day's rate isn't known yet it is null, and filled in within the hour once it is.

## Reading them

- `GET /v1/brands/{brand}/transactions` lists them newest first: `?record=` for one person or company, `?kind=refund,chargeback` for some kinds (MCP `list_transactions`). `GET .../transactions/{transaction}` reads one.
- Query has them as `transactions`, for example revenue by month: `SELECT date_trunc('month', occurred_at), sum(brand_amount_minor) FILTER (WHERE kind = 'payment') FROM transactions GROUP BY 1`.
- Webhooks: `transaction.created` once per transaction, `transaction.updated` when its status changes.

## Deleting and restoring

A wrong or test transaction can be deleted: `POST /v1/brands/{brand}/transactions/{transaction}/delete` (MCP `delete_transaction`), with the `customers.manage` scope. It goes to Recently deleted, like everything in the [7-day recovery window](customers.md):

- While it is there, the list, Query and the record card leave it out.
- The same `source_id` sent again doesn't add it back: a billing sync skips it, and the API answers 409 `transaction_deleted`. Restore it instead.
- Restoring it (`POST .../recently-deleted/{deletion}/restore`) within 7 days puts it back as it was. `transaction.created` is not sent again; `deletion.restored` is. If its person or company was merged since, it comes back on the record kept.
- After 7 days it is purged for good, and the same `source_id` can be sent again.
- Webhook: `transaction.deleted`.

A transaction is the business's record of money: merging two records moves their transactions to the one kept, and erasing a person keeps their transactions, unlinked from them, including any waiting in Recently deleted.

Operators see what was saved, and amounts not converted, on the Grafana row "Transactions" ([monitoring](monitoring.md)).
