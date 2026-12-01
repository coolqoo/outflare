import { useCallback, useEffect, useState } from "react";
import type { components } from "@outflare/sdk";
import { api, errorMessage } from "../api";
import { Button, Empty, Input, Loading, confirmAction, toast } from "../ui";
import { track } from "@/lib/analytics";

type Package = components["schemas"]["ConnectorPluginPackage"];
type Installation = components["schemas"]["ConnectorPlugin"];
type Detail = components["schemas"]["ConnectorPluginDetail"];
type Source = components["schemas"]["ConnectorPluginSource"];

function encode(file: File): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onerror = () => reject(new Error("Could not read the plugin file."));
    reader.onload = () => resolve(String(reader.result).split(",", 2)[1] ?? "");
    reader.readAsDataURL(file);
  });
}

function PackageTitle({ item }: { item: Package }) {
  return <span className="flex items-center gap-2">
    {item.logo
      ? <img alt="" className="size-7 rounded-md object-contain" src={`data:image/png;base64,${item.logo}`} />
      : <span aria-hidden className="grid size-7 place-items-center rounded-md border text-xs text-muted-foreground">{item.name.slice(0, 1).toUpperCase()}</span>}
    <span>{item.name}</span>
  </span>;
}

function PackagePermissions({ item, current }: { item: Package; current?: Installation }) {
  function row(label: string, next: string[], previous: string[] = []) {
    const added = current ? next.filter((v) => !previous.includes(v)) : [];
    const removed = previous.filter((v) => !next.includes(v));
    return <div>
      <dt className="font-medium">{label}</dt>
      <dd>{next.join(", ") || "None"}</dd>
      {added.length > 0 && <dd>Added: {added.join(", ")}</dd>}
      {removed.length > 0 && <dd>Removed: {removed.join(", ")}</dd>}
    </div>;
  }

  return <dl className="space-y-2 break-words text-sm">
    {row("Outbound hosts", item.hosts, current?.hosts)}
    {row("Capabilities", item.capabilities, current?.capabilities)}
    {row("Connector interfaces", item.interfaces, current?.interfaces)}
    {row("Custom operations", item.operations?.map((op) => op.id) ?? [], current?.operations?.map((op) => op.id))}
  </dl>;
}

export function ConnectorPluginStore({ ws, canManage, onChanged, onConnect }: {
  ws: string;
  canManage: boolean;
  onChanged: () => Promise<void>;
  onConnect: (id: string) => Promise<void>;
}) {
  const [catalog, setCatalog] = useState<Package[] | null>(null);
  const [canRefresh, setCanRefresh] = useState(false);
  const [installed, setInstalled] = useState<Installation[] | null>(null);
  const [tab, setTab] = useState<"catalog" | "installed">("catalog");
  const [query, setQuery] = useState("");
  const [category, setCategory] = useState("");
  const [url, setURL] = useState("");
  const [selected, setSelected] = useState<Package | null>(null);
  const [detail, setDetail] = useState<Detail | null>(null);
  const [busy, setBusy] = useState(false);
  const [download, setDownload] = useState<string | null>(null);
  const [failure, setFailure] = useState("");
  const load = useCallback(async () => {
    const path = { ws };
    const [c, i] = await Promise.all([
      api.GET("/v1/workspaces/{ws}/plugins/catalog", { params: { path } }),
      api.GET("/v1/workspaces/{ws}/plugins", { params: { path } }),
    ]);
    if (c.error || i.error) setFailure(errorMessage(c.error ?? i.error));
    setCatalog(c.data?.data ?? []);
    setCanRefresh(c.data?.refresh_available ?? false);
    setInstalled(i.data?.data ?? []);
  }, [ws]);
  useEffect(() => { void load(); }, [load]);

  useEffect(() => {
    if (!download) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout>;
    async function poll(id: string) {
      const result = await api.GET("/v1/workspaces/{ws}/plugins/downloads/{id}", { params: { path: { ws, id } } });
      if (cancelled) return;
      if (result.data?.status === "queued") {
        timer = setTimeout(() => { void poll(id); }, 1500);
        return;
      }
      if (result.data?.digest) {
        const p = await api.GET("/v1/workspaces/{ws}/plugins/packages/{digest}", { params: { path: { ws, digest: result.data.digest } } });
        if (cancelled) return;
        if (p.data) setSelected(p.data);
        else setFailure(errorMessage(p.error));
      } else if (result.data?.status === "ready") {
        await load();
        if (cancelled) return;
        toast("Plugin catalog refreshed.");
      } else {
        setFailure(result.error ? errorMessage(result.error) : `Plugin task failed (${result.data?.error_code ?? "unavailable"}).`);
      }
      setDownload(null);
    }
    void poll(download);
    return () => { cancelled = true; clearTimeout(timer); };
  }, [ws, download, load]);

  async function prepare(body: Source) {
    setFailure("");
    setSelected(null);
    setBusy(true);
    try {
      const result = await api.POST("/v1/workspaces/{ws}/plugins/packages", { params: { path: { ws } }, body });
      if (result.error || !result.data) { setFailure(errorMessage(result.error)); return; }
      if ("digest" in result.data && "hosts" in result.data) setSelected(result.data);
      else if ("id" in result.data && "status" in result.data && result.data.status === "queued") setDownload(result.data.id);
      else toast("Waiting for mission approval.");
    } finally { setBusy(false); }
  }

  async function apply(p: Package) {
    const old = installed?.find((i) => i.publisher === p.publisher && i.id === p.id);
    const action = old ? (old.digest === p.digest ? "Enable" : "Switch version") : "Install";
    const confirmed = await confirmAction(
      `${action} ${p.name} ${p.version}?`,
      <div className="max-h-[60vh] space-y-2 overflow-y-auto">
        <PackagePermissions item={p} current={old} />
        {old?.trusted && !p.trusted && <p>This version comes from a community package.</p>}
      </div>,
      action, false,
    );
    if (!confirmed) return;
    setBusy(true);
    setFailure("");
    try {
      const result = old
        ? await api.PATCH("/v1/workspaces/{ws}/plugins/{connector}", { params: { path: { ws, connector: old.connector } }, body: { generation: old.generation, status: "enabled", digest: p.digest } })
        : await api.POST("/v1/workspaces/{ws}/plugins", { params: { path: { ws } }, body: { digest: p.digest } });
      if (result.error || !result.data) { setFailure(errorMessage(result.error)); return; }
      if (!("connector" in result.data)) { toast("Waiting for mission approval."); return; }
      toast(`${p.name} is enabled.`);
      setSelected(null);
      setDetail(null);
      await Promise.all([load(), onChanged()]);
      setTab("installed");
    } finally { setBusy(false); }
  }

  async function change(i: Installation, remove: boolean) {
    const action = remove ? "Remove" : "Disable";
    if (!await confirmAction(`${action} ${i.name}?`, "Connections and history are kept. New calls stop until you enable the plugin again.", action)) return;
    setBusy(true);
    setFailure("");
    try {
      const path = { ws, connector: i.connector };
      const result = remove
        ? await api.DELETE("/v1/workspaces/{ws}/plugins/{connector}", { params: { path, query: { generation: i.generation } } })
        : await api.PATCH("/v1/workspaces/{ws}/plugins/{connector}", { params: { path }, body: { generation: i.generation, status: "disabled" } });
      if (result.error || !result.data) { setFailure(errorMessage(result.error)); return; }
      if (!("connector" in result.data)) { toast("Waiting for mission approval."); return; }
      setDetail(null);
      await Promise.all([load(), onChanged()]);
    } finally { setBusy(false); }
  }

  const categories = [...new Set((catalog ?? []).map((p) => p.category))].sort();
  const shown = (catalog ?? []).filter((p) => (!category || category === p.category) && `${p.name} ${p.summary} ${p.publisher}`.toLowerCase().includes(query.trim().toLowerCase()));
  return (
    <section className="space-y-4" id="plugin-store">
      <div className="flex flex-wrap items-center gap-2">
        <Button variant={tab === "catalog" ? "primary" : "ghost"} onClick={() => { setTab("catalog"); track("ui.connector_plugin_tab_opened", { tab: "catalog" }); }}>Browse plugins</Button>
        <Button variant={tab === "installed" ? "primary" : "ghost"} onClick={() => { setTab("installed"); track("ui.connector_plugin_tab_opened", { tab: "installed" }); }}>Installed plugins</Button>
      </div>
      {failure && <p role="alert" className="text-sm text-destructive">{failure}</p>}
      {canManage && <div className="flex flex-wrap items-end gap-3 rounded-lg border p-4">
        <form className="flex flex-wrap items-end gap-2" onSubmit={(e) => { e.preventDefault(); void prepare({ url }); }}>
          <Input label="Package URL" type="url" value={url} onChange={(e) => setURL(e.target.value)} placeholder="https://…" />
          <Button variant="ghost" disabled={!url.trim() || busy || !!download}>Review URL</Button>
        </form>
        <Input label="Upload package" type="file" accept=".zip,application/zip" disabled={busy || !!download} onChange={(e) => {
          const file = e.target.files?.[0];
          e.target.value = "";
          if (!file) return;
          if (file.size > 8 * 1024 * 1024) { setFailure("Packages must be 8 MiB or smaller."); return; }
          setBusy(true);
          void encode(file).then((upload) => prepare({ upload })).catch((err: Error) => { setFailure(err.message); setBusy(false); });
        }} />
        {canRefresh && <Button variant="ghost" disabled={busy || !!download} onClick={async () => {
          setBusy(true);
          setFailure("");
          try {
            const result = await api.POST("/v1/workspaces/{ws}/plugins/catalog/refresh", { params: { path: { ws } } });
            if (result.error || !result.data) { setFailure(errorMessage(result.error)); return; }
            if ("id" in result.data && "status" in result.data && result.data.status === "queued") setDownload(result.data.id);
            else toast("Waiting for mission approval.");
          } finally { setBusy(false); }
        }}>Refresh catalog</Button>}
        {download && <p role="status" className="text-sm text-muted-foreground">Checking the download…</p>}
      </div>}
      {selected && <article className="space-y-2 rounded-lg border p-4">
        <h3 className="font-semibold">{selected.name} {selected.version}</h3>
        <p className="text-sm">{selected.trusted ? "Reviewed for the store" : "Community package"} · Publisher: {selected.publisher}</p>
        <PackagePermissions item={selected} current={installed?.find((i) => i.publisher === selected.publisher && i.id === selected.id)} />
        <p className="break-all font-mono text-xs text-muted-foreground">{selected.digest}</p>
        <div className="flex gap-2">
          {canManage && <Button disabled={busy} onClick={() => void apply(selected)}>Apply package</Button>}
          <Button variant="ghost" onClick={() => setSelected(null)}>Close</Button>
        </div>
      </article>}
      {tab === "catalog" ? <>
        <div className="flex flex-wrap items-end gap-3">
          <Input label="Search plugins" value={query} onChange={(e) => setQuery(e.target.value)} />
          <label className="grid gap-1 text-sm">Category
            <select className="rounded border bg-background p-2" value={category} onChange={(e) => setCategory(e.target.value)}>
              <option value="">All categories</option>
              {categories.map((c) => <option key={c} value={c}>{c.replaceAll("_", " ")}</option>)}
            </select>
          </label>
        </div>
        {catalog === null ? <Loading /> : shown.length === 0 ? <Empty title="No matching plugins" /> : <div className="grid gap-3 md:grid-cols-2">
          {shown.map((p) => <article key={p.digest} className="space-y-2 rounded-lg border p-4">
            <h3 className="font-semibold"><PackageTitle item={p} /></h3>
            <p className="text-sm text-muted-foreground">{p.summary}</p>
            <p className="text-xs text-muted-foreground">{p.publisher} · {p.version}</p>
            {canManage && <Button variant="ghost" disabled={busy || !!download} onClick={() => void prepare({ catalog_digest: p.digest })}>Review package</Button>}
          </article>)}
        </div>}
      </> : installed === null ? <Loading /> : installed.length === 0 ? <Empty title="No plugins installed" /> : <div className="grid gap-3">
        {installed.map((i) => <article className="space-y-2 rounded-lg border p-4" key={i.connector}>
          <h3 className="font-semibold">{i.name} <span className="text-sm font-normal text-muted-foreground">{i.version} · {i.status}</span></h3>
          <div className="flex flex-wrap gap-2">
            {canManage && i.status === "enabled" && <Button onClick={() => void onConnect(i.connector)}>Connect account</Button>}
            {canManage && i.status === "enabled" && <Button variant="ghost" disabled={busy} onClick={() => void change(i, false)}>Disable</Button>}
            {canManage && i.status !== "enabled" && <Button variant="ghost" disabled={busy} onClick={() => void apply(i)}>Enable</Button>}
            {canManage && i.status !== "removed" && <Button variant="ghost" disabled={busy} onClick={() => void change(i, true)}>Remove</Button>}
            <Button variant="ghost" disabled={busy} onClick={async () => {
              const result = await api.GET("/v1/workspaces/{ws}/plugins/{connector}", { params: { path: { ws, connector: i.connector } } });
              if (result.data) setDetail(result.data);
              else setFailure(errorMessage(result.error));
            }}>Versions</Button>
          </div>
          {detail?.installation.connector === i.connector && <ul className="space-y-2 text-sm">
            {detail.versions.map((p) => <li key={p.digest} className="flex items-center gap-2">{p.version}{p.digest === i.digest ? " (current)" : canManage && <Button variant="ghost" disabled={busy} onClick={() => setSelected(p)}>Review version</Button>}</li>)}
          </ul>}
        </article>)}
      </div>}
    </section>
  );
}
