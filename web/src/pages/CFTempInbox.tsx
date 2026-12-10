import { useEffect, useState } from "react";
import type { components } from "@outflare/sdk";
import { api, errorMessage } from "../api";
import { Button, Empty, ErrorText, Loading, PageHeader } from "../ui";
import { stamp } from "../format";

type Message = components["schemas"]["CFTempMailSummary"];
type Detail = components["schemas"]["CFTempMailDetail"];

export function CFTempInbox({ ws, id, onBack }: { ws: string; id: string; onBack: () => void }) {
  const [page, setPage] = useState(1);
  const [reload, refresh] = useState(0);
  const [selected, select] = useState("");
  const [rows, setRows] = useState<{ items: Message[]; totalPages: number } | null>(null);
  const [detail, setDetail] = useState<Detail | null>(null);
  const [problem, setProblem] = useState("");
  useEffect(() => {
    const abort = new AbortController();
    setProblem(""); setRows(null); setDetail(null);
    void (async () => {
      try {
        if (selected) {
          const { data, error } = await api.GET("/v1/workspaces/{ws}/cf-temp-mail/{id}/messages/{message}",
            { params: { path: { ws, id, message: selected } }, signal: abort.signal });
          if (abort.signal.aborted) return;
          if (!data || error) setProblem(errorMessage(error)); else setDetail(data);
        } else {
          const { data, error } = await api.GET("/v1/workspaces/{ws}/cf-temp-mail/{id}/messages",
            { params: { path: { ws, id }, query: { page } }, signal: abort.signal });
          if (abort.signal.aborted) return;
          if (!data || error) setProblem(errorMessage(error)); else setRows(data);
        }
      } catch { if (!abort.signal.aborted) setProblem("Could not load the inbox. Try again."); }
    })();
    return () => abort.abort();
  }, [ws, id, page, reload, selected]);
  return <section className="space-y-4 rr-block ph-no-capture" data-of-block>
    <PageHeader title="CF Temp Mail inbox" back={{label: selected ? "Inbox" : "Connectors", onClick: selected ? () => select("") : onBack}}
      description="All addresses on the connected Worker. Reading here does not mark messages as read." />
    <Button variant="ghost" onClick={() => refresh(n => n + 1)}>Refresh</Button>
    {problem ? <ErrorText>{problem}</ErrorText> : selected ? (detail ? <article className="space-y-2">
      <h2 className="font-semibold">{detail.subject}</h2>
      <p>From: {detail.sender}</p><p>Delivered to: {detail.address}</p><p>Received: {stamp(detail.receivedAt)}</p>
      <pre className="whitespace-pre-wrap break-words font-sans">{detail.textBody || "No readable message body."}</pre>
    </article> : <Loading />) : rows ? <>
      {rows.items.length === 0 ? <Empty title="No messages on this page" /> : <ul className="divide-y">
        {rows.items.map(m => <li key={m.id}><button className="block w-full py-2 text-left" onClick={() => select(m.id)}>
          <strong>{m.subject}</strong> · {m.sender} → {m.address}<span className="block text-sm text-muted-foreground">{stamp(m.receivedAt)}</span>
        </button></li>)}</ul>}
      <div className="flex items-center gap-3"><Button disabled={page === 1} onClick={() => setPage(n => n - 1)}>Previous</Button>
        <span>Page {page}</span><Button disabled={page >= rows.totalPages} onClick={() => setPage(n => n + 1)}>Next</Button></div>
    </> : <Loading />}
  </section>;
}
