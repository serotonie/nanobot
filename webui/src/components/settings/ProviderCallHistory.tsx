import { useEffect, useState } from "react";
import { useTranslation } from "react-i18next";

import { Button } from "@/components/ui/button";
import { fetchCallHistory } from "@/lib/api";
import { useClient } from "@/providers/ClientProvider";

type History = Awaited<ReturnType<typeof fetchCallHistory>>;

export function ProviderCallHistory({ timeZone }: { timeZone?: string }) {
  const { t, i18n } = useTranslation();
  const { client, getToken } = useClient();
  const [provider, setProvider] = useState("");
  const [model, setModel] = useState("");
  const [status, setStatus] = useState("");
  const [period, setPeriod] = useState("30");
  const [chainId, setChainId] = useState("");
  const [page, setPage] = useState(1);
  const [revision, setRevision] = useState(0);
  const [data, setData] = useState<History | null>(null);
  const [error, setError] = useState(false);

  useEffect(() => {
    const unsubscribeActivity = client.onProviderActivity(event => {
      if (event.recorded) setRevision(value => value + 1);
    });
    const unsubscribeReady = client.onReady(() => setRevision(value => value + 1));
    return () => { unsubscribeActivity(); unsubscribeReady(); };
  }, [client]);

  useEffect(() => {
    const controller = new AbortController();
    const params = new URLSearchParams({ page: String(page), page_size: "25" });
    if (provider.trim()) params.set("provider", provider.trim());
    if (model.trim()) params.set("model", model.trim());
    if (status) params.set("status", status);
    if (period) params.set("start_ms", String(Date.now() - Number(period) * 86_400_000));
    if (chainId) params.set("chain_id", chainId);
    setData(null);
    setError(false);
    void fetchCallHistory(getToken(), params, controller.signal).then(result => {
      if (!controller.signal.aborted) setData(result);
    }).catch(() => {
      if (!controller.signal.aborted) setError(true);
    });
    return () => controller.abort();
  }, [getToken, provider, model, status, period, chainId, page, revision]);

  const number = new Intl.NumberFormat(i18n.language);
  const date = new Intl.DateTimeFormat(i18n.language, { dateStyle: "short", timeStyle: "medium", timeZone });
  const inputClass = "w-full rounded-control border border-input bg-background px-2 py-1";
  const chartGroups = data?.groups.slice(0, 10) ?? [];
  const metrics = [
    { key: "latency", label: t("settings.callHistory.latency", { defaultValue: "Average latency (s)" }),
      value: (group: History["groups"][number]) => group.duration_ms / group.requests / 1000 },
    { key: "errors", label: t("settings.callHistory.errorRate", { defaultValue: "Failed or cancelled (%)" }),
      value: (group: History["groups"][number]) => group.failed_requests / group.requests * 100 },
    { key: "tokens", label: t("settings.callHistory.tokens", { defaultValue: "Tokens (reported or estimated)" }),
      value: (group: History["groups"][number]) => group.total_tokens },
  ];
  return <section className="rounded-panel bg-settings-surface p-6 space-y-4">
    <h2 className="font-medium">{t("settings.callHistory.title", { defaultValue: "Call history and statistics" })}</h2>
    {chainId && <div className="flex items-center gap-2 text-sm">
      <span>{t("settings.callHistory.chain", { defaultValue: "Fallback chain" })}: {chainId.slice(0, 8)}</span>
      <Button variant="outline" size="sm" onClick={() => { setChainId(""); setPage(1); }}>
        {t("settings.callHistory.clearChain", { defaultValue: "Show all chains" })}
      </Button>
    </div>}
    <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
      <label className="space-y-1 text-sm"><span>{t("settings.callHistory.provider", { defaultValue: "Provider (exact)" })}</span>
        <input className={inputClass} value={provider} onChange={event => { setProvider(event.target.value); setPage(1); }} /></label>
      <label className="space-y-1 text-sm"><span>{t("settings.callHistory.model", { defaultValue: "Model (exact)" })}</span>
        <input className={inputClass} value={model} onChange={event => { setModel(event.target.value); setPage(1); }} /></label>
      <label className="space-y-1 text-sm"><span>{t("settings.callHistory.status", { defaultValue: "Status" })}</span>
        <select className={inputClass} value={status} onChange={event => { setStatus(event.target.value); setPage(1); }}>
          <option value="">{t("settings.callHistory.all", { defaultValue: "All" })}</option>
          <option value="success">{t("settings.callHistory.success", { defaultValue: "Completed" })}</option>
          <option value="failed">{t("settings.callHistory.failed", { defaultValue: "Failed or cancelled" })}</option>
        </select></label>
      <label className="space-y-1 text-sm"><span>{t("settings.callHistory.period", { defaultValue: "Period" })}</span>
        <select className={inputClass} value={period} onChange={event => { setPeriod(event.target.value); setPage(1); }}>
          <option value="1">{t("settings.callHistory.day", { defaultValue: "Last 24 hours" })}</option>
          <option value="7">{t("settings.callHistory.week", { defaultValue: "Last 7 days" })}</option>
          <option value="30">{t("settings.callHistory.month", { defaultValue: "Last 30 days" })}</option>
          <option value="">{t("settings.callHistory.allTime", { defaultValue: "All retained history" })}</option>
        </select></label>
    </div>
    {error && <p role="alert" className="text-sm text-destructive">{t("settings.callHistory.error", { defaultValue: "Unable to load call history." })}</p>}
    {!data && !error && <p role="status" className="text-sm">{t("settings.callHistory.loading", { defaultValue: "Loading history…" })}</p>}
    {data && <>
      <p className="text-sm text-muted-foreground">{t("settings.callHistory.total", { value: number.format(data.total), defaultValue: "{{value}} matching calls" })}</p>
      {data.measured_requests > 0 && <p className="text-sm font-medium">
        {t("settings.callHistory.totalTokens", { value: number.format(data.total_tokens), defaultValue: "{{value}} tokens in matching calls" })}
      </p>}
      {data.estimated_tokens > 0 && <p className="text-xs text-muted-foreground">
        {t("settings.callHistory.estimatedTokens", { value: number.format(data.estimated_tokens), defaultValue: "{{value}} tokens estimated" })}
      </p>}
      {data.measured_requests < data.total && <p className="text-xs text-muted-foreground">
        {t("settings.callHistory.missingUsage", { value: number.format(data.total - data.measured_requests), defaultValue: "Usage unavailable for {{value}} calls" })}
      </p>}
      {chartGroups.length > 0 && <div className="space-y-4">
        <h3 className="font-medium">{t("settings.callHistory.charts", { defaultValue: "Most active provider/model comparisons" })}</h3>
        <p className="text-xs text-muted-foreground">{t("settings.callHistory.chartsHelp", { defaultValue: "Up to 10 groups, ordered by call count. Token totals exclude calls without usage; some tokens may be estimated." })}</p>
        <div className="grid gap-4 lg:grid-cols-3">
          {metrics.map(metric => {
            const maximum = Math.max(1, ...chartGroups.map(metric.value));
            return <div key={metric.key} className="space-y-2">
              <h4 className="text-sm font-medium">{metric.label}</h4>
              {chartGroups.map(group => {
                const value = metric.value(group);
                const display = metric.key === "tokens" ? number.format(value) : number.format(Number(value.toFixed(2)));
                const label = `${group.provider} · ${group.model} — ${metric.label}: ${display}`;
                return <div key={JSON.stringify([group.provider, group.model])} className="text-xs">
                  <div className="flex justify-between gap-2"><span className="break-all">{group.provider} · {group.model}</span><span>{display}</span></div>
                  <progress className="w-full" aria-label={label} value={value} max={maximum} />
                </div>;
              })}
            </div>;
          })}
        </div>
      </div>}
      <div className="space-y-2">
        {data.groups.map(group => <div key={JSON.stringify([group.provider, group.model])} className="rounded-control border border-border p-3 text-sm">
          <div className="font-medium break-all">{group.provider} · {group.model}</div>
          <div className="mt-1 text-muted-foreground">
            {t("settings.callHistory.summary", {
              calls: number.format(group.requests), failures: number.format(group.failed_requests),
              tokens: number.format(group.total_tokens), seconds: (group.duration_ms / group.requests / 1000).toFixed(1),
              defaultValue: "{{calls}} calls · {{failures}} failed · {{tokens}} tokens · {{seconds}} s average",
            })}
          </div>
          {group.estimated_tokens > 0 && <div className="text-xs text-muted-foreground">
            {t("settings.callHistory.estimatedTokens", { value: number.format(group.estimated_tokens), defaultValue: "{{value}} tokens estimated" })}
          </div>}
          {group.measured_requests < group.requests && <div className="text-xs text-muted-foreground">
            {t("settings.callHistory.missingUsage", { value: number.format(group.requests - group.measured_requests), defaultValue: "Usage unavailable for {{value}} calls" })}
          </div>}
        </div>)}
      </div>
      {data.groups_truncated && <p className="text-sm text-muted-foreground">{t("settings.callHistory.truncated", { defaultValue: "Showing the 100 most active provider/model groups." })}</p>}
      <div className="space-y-2">
        {data.calls.map(call => <article key={call.id} className="rounded-control border border-border p-3 text-sm">
          <div className="font-medium break-all">{call.provider} · {call.model}</div>
          <div className="mt-1 text-muted-foreground">
            {date.format(call.started_at_ms)} · {call.source} · {((call.duration_ms ?? 0) / 1000).toFixed(1)} s
            {call.total_tokens != null && ` · ${number.format(call.total_tokens)} tokens`}
            {(call.finish_reason === "error" || call.finish_reason === "cancelled") && ` · ${t("settings.callHistory.failed", { defaultValue: "Failed or cancelled" })}`}
            {call.error_kind && ` · ${call.error_kind}${call.error_status_code ? ` (${call.error_status_code})` : ""}`}
          </div>
          {call.fallback_chain_id && <div className="mt-2 flex flex-wrap items-center gap-2 text-xs">
            <Button variant="outline" size="sm" onClick={() => {
              setChainId(call.fallback_chain_id ?? "");
              setProvider(""); setModel(""); setStatus(""); setPeriod(""); setPage(1);
            }}>{t("settings.callHistory.showChain", { defaultValue: "Show fallback chain" })}</Button>
            <span>{t("settings.callHistory.candidate", { value: (call.fallback_candidate ?? 0) + 1, defaultValue: "Candidate {{value}}" })}</span>
            {call.fallback_reason && <span>{t("settings.callHistory.reason", { value: call.fallback_reason, defaultValue: "Fallback trigger: {{value}}" })}</span>}
          </div>}
        </article>)}
      </div>
      <div className="flex items-center justify-between gap-3">
        <Button variant="outline" size="sm" disabled={page === 1} onClick={() => setPage(value => value - 1)}>{t("settings.callHistory.previous", { defaultValue: "Previous" })}</Button>
        <span className="text-sm">{t("settings.callHistory.page", { value: page, defaultValue: "Page {{value}}" })}</span>
        <Button variant="outline" size="sm" disabled={page * data.page_size >= data.total} onClick={() => setPage(value => value + 1)}>{t("settings.callHistory.next", { defaultValue: "Next" })}</Button>
      </div>
    </>}
  </section>;
}
