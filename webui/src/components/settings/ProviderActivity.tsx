import { useEffect, useState } from "react";
import { useTranslation } from "react-i18next";

import { usePageVisibility } from "@/hooks/usePageVisibility";
import { fetchProviderActivity } from "@/lib/api";
import type { ProviderActivityCall, SettingsPayload } from "@/lib/types";
import { useClient } from "@/providers/ClientProvider";
import { cn } from "@/lib/utils";
import { ProviderCallHistory } from "@/components/settings/ProviderCallHistory";

type Activity = { active: ProviderActivityCall[]; recent: ProviderActivityCall[] };

export function ProviderActivity({ providers, timeZone }: {
  providers: SettingsPayload["providers"];
  timeZone?: string;
}) {
  const { t, i18n } = useTranslation();
  const { client, getToken } = useClient();
  const visible = usePageVisibility();
  const [activity, setActivity] = useState<Activity | null>(null);
  const [error, setError] = useState(false);

  useEffect(() => {
    if (!visible) return;
    let disposed = false;
    let connected = false;
    let revision = -1;
    let generation = 0;
    let pending = false;
    let controller: AbortController | null = null;
    let timer: number | undefined;
    const refresh = () => {
      if (disposed || !connected) return;
      window.clearTimeout(timer);
      if (controller) {
        pending = true;
        return;
      }
      const request = new AbortController();
      controller = request;
      const requestGeneration = generation;
      void load(request, requestGeneration);
    };
    const load = async (request: AbortController, requestGeneration: number) => {
      try {
        const next = await fetchProviderActivity(getToken(), request.signal);
        if (!disposed && !request.signal.aborted && requestGeneration === generation) {
          const acceptActive = next.revision >= revision;
          revision = Math.max(revision, next.revision);
          setActivity(current => ({
            active: acceptActive ? next.active : current?.active ?? [],
            recent: next.recent,
          }));
          setError(false);
        }
      } catch {
        if (!disposed && !request.signal.aborted && requestGeneration === generation) {
          setError(true);
          timer = window.setTimeout(refresh, 2000);
        }
      } finally {
        if (controller === request) controller = null;
        if (pending) {
          pending = false;
          refresh();
        }
      }
    };
    const unsubscribeActivity = client.onProviderActivity(event => {
      if (!connected) return;
      if (event.revision > revision) {
        revision = event.revision;
        setActivity(current => ({ active: event.active, recent: current?.recent ?? [] }));
      }
      if (event.recorded) refresh();
    });
    const unsubscribeReady = client.onReady(refresh);
    const unsubscribeStatus = client.onStatus(status => {
      generation += 1;
      connected = status === "open";
      controller?.abort();
      window.clearTimeout(timer);
      pending = false;
      revision = -1;
      setActivity(current => current ? { ...current, active: [] } : null);
      setError(status !== "open" && status !== "connecting" && status !== "idle");
      if (connected) refresh();
    });
    return () => {
      disposed = true;
      controller?.abort();
      window.clearTimeout(timer);
      unsubscribeActivity();
      unsubscribeReady();
      unsubscribeStatus();
    };
  }, [client, getToken, visible]);

  const connected = providers.filter(provider => provider.configured && provider.model_selectable !== false);
  const active = error || !visible ? [] : activity?.active ?? [];
  const labels = new Map(connected.map(provider => [provider.name, provider.label]));
  const date = new Intl.DateTimeFormat(i18n.language, { timeStyle: "medium", dateStyle: "short", timeZone });
  const number = new Intl.NumberFormat(i18n.language);

  return <div className="space-y-6">
    <header>
      <h1 className="text-xl font-medium">{t("settings.activity.title", { defaultValue: "Provider activity" })}</h1>
      <p className="mt-1 text-sm text-muted-foreground">{t("settings.activity.description", { defaultValue: "Live calls and recent usage, without conversation content." })}</p>
    </header>
    <section className="rounded-panel bg-settings-surface p-6">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="font-medium">{t("settings.activity.map", { defaultValue: "Provider map" })}</h2>
        <span role="status" className={cn("text-sm", error ? "text-destructive" : "text-muted-foreground")}>
          {error ? t("settings.activity.disconnected", { defaultValue: "Connection lost; retrying…" })
            : activity ? t("settings.activity.live", { defaultValue: "Live" })
              : t("settings.activity.loading", { defaultValue: "Loading activity…" })}
        </span>
      </div>
      {connected.length === 0 ? <p className="mt-6 text-sm text-muted-foreground">
        {t("settings.activity.noProviders", { defaultValue: "No providers configured." })}
      </p> : <div className="relative mt-8">
        <div className="absolute left-1/2 top-1/2 z-10 flex -translate-x-1/2 -translate-y-1/2 flex-col items-center gap-1 rounded-xl border-2 border-primary bg-settings-surface px-2 py-2 text-sm font-semibold">
          Nanobot
          {active.length > 0 && <span className="rounded-full bg-primary px-2 py-0.5 text-xs text-primary-foreground">{active.length}</span>}
        </div>
        <div className="py-2">
          {Array.from({ length: Math.ceil(connected.length / 2) }, (_, index) => {
            const left = connected[index * 2];
            const right = connected[index * 2 + 1];
            const node = (provider: (typeof connected)[number] | undefined, side: "left" | "right") => {
              if (!provider) return <div />;
              const count = active.filter(call => call.provider === provider.name).length;
              return <div className={cn("flex min-w-0 items-center", side === "right" && "flex-row-reverse")}>
                <div className={cn(
                  "flex min-w-0 flex-1 flex-wrap items-center justify-between gap-1 rounded-xl border px-3 py-3 text-sm",
                  count ? "border-primary bg-primary/10" : "border-border bg-background",
                )}>
                  <span className="break-all font-medium">{provider.label}</span>
                  {count > 0 && <span className="text-primary">
                    {t("settings.activity.activeCount", { count, defaultValue: "{{count}} active" })}
                  </span>}
                </div>
                <div className={cn("h-px w-3 shrink-0 sm:w-6", count ? "bg-primary motion-safe:animate-pulse" : "bg-border")} />
              </div>;
            };
            return <div key={left.name} className="grid min-h-20 grid-cols-[minmax(0,1fr)_5rem_minmax(0,1fr)] items-stretch sm:grid-cols-[minmax(0,1fr)_7rem_minmax(0,1fr)]">
              {node(left, "left")}
              <div className="relative flex items-center justify-center">
                <div className={cn("absolute h-full w-px", active.length ? "bg-primary" : "bg-border")} />
                <div className="h-px w-full bg-border" />
              </div>
              {node(right, "right")}
            </div>;
          })}
        </div>
      </div>}
    </section>
    <section className="rounded-panel bg-settings-surface p-6">
      <h2 className="font-medium">{t("settings.activity.calls", { defaultValue: "Calls" })}</h2>
      <p className="mt-1 text-xs text-muted-foreground">{t("settings.activity.retention", { defaultValue: "In progress and the 50 most recent calls by start time. Reconnecting restores the latest state." })}</p>
      {activity && !error && visible && active.length === 0 && activity.recent.length === 0 && <p className="mt-4 text-sm text-muted-foreground">
        {t("settings.activity.noCalls", { defaultValue: "No calls recorded yet." })}
      </p>}
      <div className="mt-4 space-y-2">
        {active.map(call => <CallRow key={`active-${call.id}`} call={call} label={labels.get(call.provider)} date={date} number={number} active />)}
        {activity?.recent.map(call => <CallRow key={`recent-${call.id}`} call={call} label={labels.get(call.provider)} date={date} number={number} />)}
      </div>
    </section>
    <ProviderCallHistory timeZone={timeZone} />
  </div>;
}

function CallRow({ call, label, date, number, active = false }: {
  call: ProviderActivityCall;
  label?: string;
  date: Intl.DateTimeFormat;
  number: Intl.NumberFormat;
  active?: boolean;
}) {
  const { t } = useTranslation();
  const failed = call.finish_reason === "error" || call.finish_reason === "cancelled";
  return <article className="rounded-control border border-border bg-background p-3 text-sm">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <span className="min-w-0 break-all font-medium">{label ?? call.provider} · {call.model}</span>
      <span className={cn(active ? "text-primary" : failed ? "text-destructive" : "text-muted-foreground")}>
        {active ? t("settings.activity.inProgress", { defaultValue: "In progress" })
          : failed ? t("settings.activity.failed", { defaultValue: "Failed or cancelled" })
            : t("settings.activity.completed", { defaultValue: "Completed" })}
      </span>
    </div>
    <div className="mt-1 flex flex-wrap gap-x-3 gap-y-1 text-xs text-muted-foreground">
      <time dateTime={new Date(call.started_at_ms).toISOString()}>{date.format(call.started_at_ms)}</time>
      <span>{call.source}</span>
      {call.duration_ms != null && <span>{(call.duration_ms / 1000).toFixed(1)} s</span>}
      {call.total_tokens != null && <span>{t("settings.activity.tokens", { count: call.total_tokens, value: number.format(call.total_tokens), defaultValue: "{{value}} tokens" })}</span>}
      {failed && call.error_kind && <span>{call.error_kind}{call.error_status_code ? ` (${call.error_status_code})` : ""}</span>}
    </div>
  </article>;
}
