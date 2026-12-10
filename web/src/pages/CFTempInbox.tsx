import { useState } from "react";
import { api, errorMessage } from "../api";
import { Button, ErrorText, PageHeader } from "../ui";

export function CFTempInbox({ ws, id, brandID, brandName, onBack }: { ws: string; id: string; brandID: string; brandName: string; onBack: () => void }) {
  const [recipient, setRecipient] = useState("");
  const [busy, setBusy] = useState(false);
  const [success, setSuccess] = useState(false);
  const [problem, setProblem] = useState("");
  return <section className="space-y-4">
    <PageHeader title="Add an inbox recipient" back={{ label: "Connectors", onClick: onBack }} />
    {!brandID ? <p>In Connectors, choose a single brand for this Worker first.</p> : <>
      <p>Import one exact envelope recipient into <strong>{brandName || "this brand"}</strong>. People and agents with access to its Inbox can read and triage the imported messages, including existing mail. Other addresses stay out. This Worker receives mail only.</p>
      <form className="flex flex-wrap items-end gap-3" onSubmit={async e => {
        e.preventDefault(); if (busy) return; setBusy(true); setProblem(""); setSuccess(false);
        try {
          const { error } = await api.POST("/v1/workspaces/{ws}/cf-temp-mail/{id}/mailboxes", { params: { path: { ws, id } }, body: { brand_id: brandID, recipient: recipient.trim() } });
          if (error) setProblem(errorMessage(error)); else { setSuccess(true); setRecipient(""); }
        } catch { setProblem("The request could not be completed. Check Mailboxes before retrying."); }
        finally { setBusy(false); }
      }}>
        <label>Envelope recipient<input className="block rounded border p-2" type="email" required value={recipient} placeholder="inbox@example.com" onChange={e => setRecipient(e.target.value)} /></label>
        <Button disabled={busy || !recipient.trim()}>{busy ? "Connecting…" : "Connect recipient"}</Button>
      </form>
      {problem && <ErrorText>{problem}</ErrorText>}
      {success && <p role="status">Connected. The first sync is queued. In this brand’s Inbox, choose Show → Other mail or Everything. Manage syncing in Mailboxes.</p>}
    </>}
  </section>;
}
