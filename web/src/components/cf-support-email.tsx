import { useEffect, useRef, useState, type FormEvent } from "react";
import { isHeld, type SupportMailbox } from "@outflare/sdk";
import { api, errorMessage } from "../api";
import { Button, confirmAction, ErrorText, field, toast } from "../ui";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "./ui/dialog";

// A 202 held/dry-run write did not queue any mail.
export function heldSupportNotice(value: unknown) {
  if (!isHeld(value)) return "Not queued. Check the approval before sending again.";
  if ("mission_action" in value) return value.dry_run ? "Dry run recorded. No email was queued." : `Not queued: check mission action ${value.mission_action.id} for approval.`;
  return `Not queued: check action ${value.action.id} for approval.`;
}

// A shared Worker may receive on many addresses, but can send only from
// a Support mailbox separately authorized for this brand.
export function CFSendGrant({ ws, mailbox, onChanged }: { ws: string; mailbox: SupportMailbox; onChanged: () => void }) {
  const [busy, setBusy] = useState(false);
  const enabled = !!mailbox.cf_send_enabled;
  async function change() {
    if (busy || !(await confirmAction(
      enabled ? `Turn off sending from ${mailbox.email}?` : `Allow Support to send from ${mailbox.email}?`,
      enabled ? "Support will stop sending new email from this address. Incoming mail and conversations stay here." : "This brand’s Support team can email a customer, reply in a thread, or follow up by email when a chat visitor leaves. This does not enable sales or cold outreach.",
      enabled ? "Turn off sending" : "Enable sending", enabled,
    ))) return;
    setBusy(true);
    try {
      const { data, error } = await api.PUT("/v1/workspaces/{ws}/mailboxes/{id}/cf-outbound", {
        params: { path: { ws, id: mailbox.id } }, body: { enabled: !enabled },
      });
      if (error) return toast(errorMessage(error), "error");
      if (!data || !("enabled" in data)) return toast("Sending settings were not confirmed. Refresh to check.", "error");
      toast(data.enabled ? "Sending enabled for this address" : "Sending turned off for this address");
      onChanged();
    } finally {
      setBusy(false);
    }
  }
  return <Button type="button" variant="ghost" disabled={busy || (!enabled && mailbox.status !== "active")} onClick={change}>
    {busy ? "Updating…" : enabled ? "Turn off sending" : "Enable sending"}
  </Button>;
}

// Keep the compose state inside the current brand. In particular, retrying
// a dropped response (including editing then restoring a draft) must not
// create a second conversation or send a second email.
export function CFSupportCompose({ brand, senders, onQueued }: { brand: string; senders: SupportMailbox[]; onQueued: (id: string) => void }) {
  const [open, setOpen] = useState(false);
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [subject, setSubject] = useState("");
  const [body, setBody] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const inFlight = useRef(false);
  const requests = useRef(new Map<string, string>());
  const active = useRef(true);
  useEffect(() => { active.current = true; return () => { active.current = false; }; }, []);
  const selected = from || senders[0]?.id || "";
  const eligible = senders.some(m => m.id === selected && m.brand_id === brand);
  if (!senders.length) return null;

  async function submit(e: FormEvent) {
    e.preventDefault();
    if (inFlight.current || !eligible || !to.trim() || !subject.trim() || !body.trim()) return;
    const payload = { mailbox_id: selected, to: to.trim().toLowerCase(), subject: subject.trim(), body: body.trim() };
    const key = JSON.stringify(payload);
    const requestId = requests.current.get(key) ?? crypto.randomUUID();
    requests.current.set(key, requestId);
    inFlight.current = true;
    setBusy(true);
    setError("");
    try {
      const { data, error, response } = await api.POST("/v1/brands/{brand}/support/email", {
        params: { path: { brand } }, body: { ...payload, request_id: requestId },
      });
      if (!active.current) return;
      if (error) return setError(errorMessage(error));
      if (response.status === 202) return setError(heldSupportNotice(data));
      if (!data || !("conversation_id" in data)) return setError("The request was not confirmed. Retry this draft without changing it.");
      requests.current.delete(key);
      setOpen(false);
      setFrom(""); setTo(""); setSubject(""); setBody("");
      toast("Support email queued");
      onQueued(data.conversation_id);
    } finally {
      inFlight.current = false;
      if (active.current) setBusy(false);
    }
  }

  return <>
    <Button type="button" variant="ghost" onClick={() => setOpen(true)}>New support email</Button>
    <Dialog open={open} onOpenChange={v => { if (!inFlight.current) setOpen(v); }}>
      <DialogContent showCloseButton={!busy}>
        <DialogHeader>
          <DialogTitle>New support email</DialogTitle>
          <DialogDescription>Email a first-party contact of this brand or a customer who has already contacted its Support team. Not for cold outreach.</DialogDescription>
        </DialogHeader>
        <form className="space-y-3" onSubmit={submit}>
          <fieldset className="space-y-3" disabled={busy}>
            <label className="block text-[13px]">From
              <select className={field + " mt-1 w-full"} value={selected} onChange={e => setFrom(e.target.value)} required>
                {!eligible && <option value={selected}>Choose an available sender</option>}
                {senders.map(m => <option key={m.id} value={m.id}>{m.email}</option>)}
              </select>
            </label>
            <label className="block text-[13px]">Customer email
              <input className={field + " mt-1 w-full"} type="email" autoComplete="off" required value={to} onChange={e => setTo(e.target.value)} />
            </label>
            <label className="block text-[13px]">Subject
              <input className={field + " mt-1 w-full"} required maxLength={255} value={subject} onChange={e => setSubject(e.target.value)} />
            </label>
            <label className="block text-[13px]">Message
              <textarea className={field + " mt-1 w-full"} rows={6} maxLength={20000} required value={body} onChange={e => setBody(e.target.value)} />
            </label>
          </fieldset>
          {error && <ErrorText>{error}</ErrorText>}
          <DialogFooter>
            <Button type="button" variant="ghost" disabled={busy} onClick={() => setOpen(false)}>Close</Button>
            <Button type="submit" disabled={busy || !eligible || !to.trim() || !subject.trim() || !body.trim()}>{busy ? "Queuing…" : "Send email"}</Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  </>;
}
