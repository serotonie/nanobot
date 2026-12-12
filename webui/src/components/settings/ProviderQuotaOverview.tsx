import { useCallback, useEffect, useRef, useState } from "react";
import { useTranslation } from "react-i18next";

import { Button } from "@/components/ui/button";
import { usePageVisibility } from "@/hooks/usePageVisibility";
import { fetchProviderQuotas, updateQuotaAlerts, type ProviderQuota, type ProviderQuotaWindow, type QuotaAlertSettings } from "@/lib/api";
import { useClient } from "@/providers/ClientProvider";
import type { SettingsPayload } from "@/lib/types";

export function ProviderQuotaOverview({ timeZone, configuredProviders, view = "quotas" }: {
  timeZone?: string;
  configuredProviders: SettingsPayload["providers"];
  view?: "quotas" | "alerts";
}) {
  const { t, i18n } = useTranslation();
  const { getToken, client } = useClient();
  const pageVisible = usePageVisibility();
  const [providers, setProviders] = useState<ProviderQuota[] | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(false);
  const [generation, setGeneration] = useState(0);
  const [alerts, setAlerts] = useState<QuotaAlertSettings | null>(null);
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState("");
  const alertRevision = useRef(0);
  const alertDirty = useRef(false);
  const refresh = useCallback(() => setGeneration(value => value + 1), []);

  useEffect(() => {
    if (!pageVisible) return;
    const interval = window.setInterval(refresh, 60_000);
    return () => window.clearInterval(interval);
  }, [pageVisible, refresh]);

  useEffect(() => {
    let active = true;
    const revision = alertRevision.current;
    setLoading(true);
    setError(false);
    void fetchProviderQuotas(getToken()).then(result => {
      if (active) {
        setProviders(result.providers);
        if (!alertDirty.current && alertRevision.current === revision) setAlerts(result.alerts ?? null);
      }
    }).catch(() => {
      if (active) {
        setProviders(null);
        setError(true);
      }
    }).finally(() => {
      if (active) setLoading(false);
    });
    return () => { active = false; };
  }, [generation, getToken]);

  const labels: Record<string, string> = {
    openai_codex: "OpenAI Codex",
    gemini: "Gemini",
    orcarouter: "OrcaRouter",
    github_copilot: "GitHub Copilot",
  };
  function formatWindow(window: ProviderQuotaWindow): string {
    const kind = window.kind === "key_budget"
      ? t("settings.quotas.keyBudget", { defaultValue: "API key budget" })
      : window.kind === "free_requests"
        ? t("settings.quotas.freeRequests", { defaultValue: "Free model requests" })
        : "";
    const period = window.period === "daily"
      ? t("settings.quotas.daily", { defaultValue: "Daily" })
      : window.period === "monthly"
      ? t("settings.quotas.monthly", { defaultValue: "Monthly" })
      : window.period_seconds
        ? window.period_seconds % 86400 === 0
          ? t("settings.quotas.days", { count: window.period_seconds / 86400, defaultValue: "{{count}} days" })
          : t("settings.quotas.hours", { count: window.period_seconds / 3600, defaultValue: "{{count}} hours" })
        : "";
    const remaining = window.unlimited
      ? t("settings.quotas.unlimited", { defaultValue: "Unlimited" })
      : window.remaining_percent != null
        ? t("settings.quotas.percentRemaining", { value: window.remaining_percent, defaultValue: "{{value}}% remaining" })
        : t("settings.quotas.remaining", {
          remaining: window.kind === "key_budget" && window.remaining != null ? usd.format(window.remaining) : window.remaining,
          total: window.kind === "key_budget" && window.total != null ? usd.format(window.total) : window.total,
          defaultValue: "{{remaining}} / {{total}} remaining",
        });
    const reset = window.reset_at != null
      ? new Intl.DateTimeFormat(i18n.language, { dateStyle: "medium", timeStyle: "short", timeZone }).format(window.reset_at * 1000)
      : window.reset_date;
    return [kind, period, remaining, reset && t("settings.quotas.reset", { date: reset, defaultValue: "Resets {{date}}" })].filter(Boolean).join(" · ");
  }
  const usd = new Intl.NumberFormat(i18n.language, { style: "currency", currency: "USD", maximumFractionDigits: 6 });
  const visibleProviders = providers?.filter(provider => provider.status !== "not_connected" && configuredProviders.some(
    configured => configured.name === provider.provider && configured.configured,
  ));
  function changeAlerts(changes: Partial<QuotaAlertSettings>) {
    alertDirty.current = true;
    alertRevision.current += 1;
    setAlerts(current => current ? { ...current, ...changes } : current);
  }
  async function saveAlerts() {
    if (!alerts) return;
    const revision = alertRevision.current;
    setSaving(true);
    setSaveError("");
    try {
      const result = await updateQuotaAlerts(client, alerts);
      if (alertRevision.current === revision) {
        alertRevision.current += 1;
        alertDirty.current = false;
        setAlerts(result.alerts);
      }
    } catch (reason) {
      setSaveError(reason instanceof Error ? reason.message : String(reason));
    } finally {
      setSaving(false);
    }
  }

  return (
    <section className="rounded-panel bg-settings-surface p-6">
      <div className="flex items-center justify-between gap-4">
        <h2 className="font-medium">{view === "quotas"
          ? t("settings.quotas.title", { defaultValue: "Provider quotas" })
          : t("settings.quotas.alertTitle", { defaultValue: "Signal alerts" })}</h2>
        <Button variant="outline" size="sm" onClick={refresh} disabled={loading}>
          {t("settings.quotas.refresh", { defaultValue: "Refresh" })}
        </Button>
      </div>
      {view === "quotas" && <p className="mt-2 text-sm text-muted-foreground">
        {t("settings.quotas.accountWide", { defaultValue: "Values may apply to an account, workspace, or API key and be shared with other apps." })}
      </p>}
      {error && <p role="alert" className="mt-2 text-sm">{t("settings.quotas.error", { defaultValue: "Unable to load quotas." })}</p>}
      {loading && <p role="status" className="mt-2 text-sm">{t("settings.quotas.loading", { defaultValue: "Loading quotas…" })}</p>}
      {view === "quotas" && visibleProviders?.length === 0 && <p className="mt-4 text-sm text-muted-foreground">
        {t("settings.quotas.noProviders", { defaultValue: "No connected providers." })}
      </p>}
      {view === "quotas" && visibleProviders && <div className="mt-4 grid gap-3 sm:grid-cols-2">
        {visibleProviders.map(provider => <article key={provider.provider} className="rounded-control border border-border p-4 text-sm">
          <h3 className="font-medium">{provider.label ?? labels[provider.provider] ?? provider.provider}</h3>
          <div className="mt-3 space-y-3">
            {provider.status === "ok" ? <>
              {provider.windows.map((window, index) => {
                const percent = window.unlimited
                  ? null
                  : window.remaining_percent ?? (
                    window.remaining != null && window.total != null && window.total > 0
                      ? window.remaining / window.total * 100
                      : null
                  );
                const bounded = percent == null ? null : Math.max(0, Math.min(100, percent));
                return <div key={index}>
                  <div>{formatWindow(window)}</div>
                  {bounded != null && <div
                    role="progressbar"
                    aria-label={formatWindow(window)}
                    aria-valuemin={0}
                    aria-valuemax={100}
                    aria-valuenow={bounded}
                    className="mt-2 h-2 overflow-hidden rounded-full bg-muted"
                  >
                    <div className={`h-full rounded-full ${bounded < (alerts?.threshold_percent ?? 20) ? "bg-red-500" : "bg-primary"}`} style={{ width: `${bounded}%` }} />
                  </div>}
                </div>;
              })}
              {provider.balance && <>
                <div>{t("settings.quotas.walletBalance", { value: usd.format(provider.balance.wallet_usd), defaultValue: "Workspace wallet: {{value}}" })}</div>
                <div>{t("settings.quotas.toolsSpendable", { value: usd.format(provider.balance.tools_spendable_usd), defaultValue: "Available for tools: {{value}}" })}</div>
              </>}
              {provider.balances?.map(balance => <div key={`${balance.currency}:${balance.kind ?? "total"}`}>
                {t(balance.kind === "available_credit" ? "settings.quotas.availableCredit"
                  : balance.kind === "cash" ? "settings.quotas.cashBalance" : "settings.quotas.accountBalance", {
                  value: new Intl.NumberFormat(i18n.language, { style: "currency", currency: balance.currency, maximumFractionDigits: 6 }).format(balance.amount),
                  defaultValue: "Account balance: {{value}}",
                })}
              </div>)}
            </> : t(`settings.quotas.${provider.status}`, { defaultValue: provider.status })}
          </div>
        </article>)}
      </div>}
      {view === "alerts" && alerts && <form className="mt-4 space-y-3" onSubmit={event => {
        event.preventDefault();
        void saveAlerts();
      }}>
        <p className="text-sm text-muted-foreground">{t("settings.quotas.alertHelp", { defaultValue: "Checked in the background. An alert is sent once when a measurable quota falls below the threshold." })}</p>
        <label className="flex items-center gap-2 text-sm">
          <input type="checkbox" checked={alerts.enabled} onChange={event => changeAlerts({ enabled: event.target.checked })} />
          {t("settings.quotas.alertEnabled", { defaultValue: "Enable Signal alerts" })}
        </label>
        <div className="grid gap-3 sm:grid-cols-3">
          <label className="space-y-1 text-sm">
            <span>{t("settings.quotas.alertRecipient", { defaultValue: "Signal recipient or group ID" })}</span>
            <input className="w-full rounded-control border border-input bg-background px-2 py-1" value={alerts.signal_recipient}
              required={alerts.enabled} maxLength={256} onChange={event => changeAlerts({ signal_recipient: event.target.value })} />
          </label>
          <label className="space-y-1 text-sm">
            <span>{t("settings.quotas.alertThreshold", { defaultValue: "Threshold (%)" })}</span>
            <input className="w-full rounded-control border border-input bg-background px-2 py-1" type="number" min={1} max={100} required value={alerts.threshold_percent}
              onChange={event => changeAlerts({ threshold_percent: event.target.valueAsNumber })} />
          </label>
          <label className="space-y-1 text-sm">
            <span>{t("settings.quotas.alertInterval", { defaultValue: "Check interval (seconds)" })}</span>
            <input className="w-full rounded-control border border-input bg-background px-2 py-1" type="number" min={60} max={86400} required value={alerts.interval_s}
              onChange={event => changeAlerts({ interval_s: event.target.valueAsNumber })} />
          </label>
        </div>
        {saveError && <p role="alert" className="text-sm text-destructive">{saveError}</p>}
        <Button type="submit" variant="outline" size="sm" disabled={saving}>{t("settings.quotas.alertSave", { defaultValue: "Save alert settings" })}</Button>
      </form>}
    </section>
  );
}
