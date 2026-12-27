import { useState } from "react";
import { api, errorMessage } from "../api";
import { Button, ErrorText } from "../ui";

export function CFRecipientForm({ ws, id, brandID, brandName, purpose, onBound }: { ws: string; id: string; brandID: string; brandName: string; purpose: "outreach" | "support"; onBound?: () => void }) {
  const [recipient, setRecipient] = useState("");
  const [busy, setBusy] = useState(false);
  const [success, setSuccess] = useState(false);
  const [problem, setProblem] = useState("");
  return <section className="space-y-4">
    {!brandID ? <p>Choose an active brand to bind a recipient.</p> : <>
      <p>Import mail with this exact To address into <strong>{brandName || "this brand"}</strong>. {purpose === "support" ? "New conversations start receive-only. A workspace owner or admin can separately enable Support sending from this address in Support settings." : "Authorized Inbox users and agents can read and triage imported messages. This Inbox binding cannot send email or run cold outreach."} Previously unseen Worker mail may be imported. Display names and multiple recipients won’t match. To is sender-controlled, not proof of delivery.</p>
      <form className="flex flex-wrap items-end gap-3" onSubmit={async e => {
        e.preventDefault(); if (busy) return; setBusy(true); setProblem(""); setSuccess(false);
        try {
          const { error } = await api.POST("/v1/workspaces/{ws}/cf-temp-mail/{id}/mailboxes", { params: { path: { ws, id } }, body: { brand_id: brandID, recipient: recipient.trim(), purpose } });
          if (error) setProblem(errorMessage(error)); else { setSuccess(true); setRecipient(""); onBound?.(); }
        } catch { setProblem("The request could not be completed. Check Mailboxes before retrying."); }
        finally { setBusy(false); }
      }}>
        <label>Exact To address<input className="block rounded border p-2" type="email" required value={recipient} placeholder="inbox@example.com" onChange={e => setRecipient(e.target.value)} /></label>
        <Button disabled={busy || !recipient.trim()}>{busy ? "Connecting…" : purpose === "support" ? "Use recipient for support" : "Connect recipient"}</Button>
      </form>
      {problem && <ErrorText>{problem}</ErrorText>}
      {success && <p role="status">Connected. The first sync is queued. {purpose === "support" ? "Open this brand’s Support inbox." : "In this brand’s Inbox, choose Show → Other mail or Everything."} Manage syncing in Mailboxes.</p>}
    </>}
  </section>;
}
