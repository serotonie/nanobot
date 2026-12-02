import { useCallback, useEffect, useState } from "react";
import { useTranslation } from "react-i18next";

import { Button } from "@/components/ui/button";
import { fetchProviderQuotas, type ProviderQuota, type ProviderQuotaWindow } from "@/lib/api";
import { useClient } from "@/providers/ClientProvider";

export function ProviderQuotaOverview({ timeZone }: { timeZone?: string }) {
  const { t, i18n } = useTranslation();
  const { getToken } = useClient();
  const [providers, setProviders] = useState<ProviderQuota[] | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(false);
  const [generation, setGeneration] = useState(0);
  const refresh = useCallback(() => setGeneration(value => value + 1), []);

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError(false);
    void fetchProviderQuotas(getToken()).then(result => {
      if (active) setProviders(result.providers);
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
    const period = window.period === "monthly"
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
        : t("settings.quotas.remaining", { remaining: window.remaining, total: window.total, defaultValue: "{{remaining}} / {{total}} remaining" });
    const reset = window.reset_at != null
      ? new Intl.DateTimeFormat(i18n.language, { dateStyle: "medium", timeStyle: "short", timeZone }).format(window.reset_at * 1000)
      : window.reset_date;
    return [period, remaining, reset && t("settings.quotas.reset", { date: reset, defaultValue: "Resets {{date}}" })].filter(Boolean).join(" · ");
  }

  return (
    <section className="rounded-panel bg-settings-surface p-6">
      <div className="flex items-center justify-between gap-4">
        <h2 className="font-medium">{t("settings.quotas.title", { defaultValue: "Provider quotas" })}</h2>
        <Button variant="outline" size="sm" onClick={refresh} disabled={loading}>
          {t("settings.quotas.refresh", { defaultValue: "Refresh" })}
        </Button>
      </div>
      <p className="mt-2 text-sm text-muted-foreground">
        {t("settings.quotas.accountWide", { defaultValue: "Account-wide quotas, shared with other apps." })}
      </p>
      {error && <p role="alert" className="mt-2 text-sm">{t("settings.quotas.error", { defaultValue: "Unable to load quotas." })}</p>}
      {loading && <p role="status" className="mt-2 text-sm">{t("settings.quotas.loading", { defaultValue: "Loading quotas…" })}</p>}
      {providers && <table className="mt-4 w-full text-left text-sm">
        <thead><tr>
          <th>{t("settings.quotas.provider", { defaultValue: "Provider" })}</th>
          <th>{t("settings.quotas.quota", { defaultValue: "Quota" })}</th>
        </tr></thead>
        <tbody>{providers.map(provider => <tr key={provider.provider}>
          <td className="py-2 align-top">{labels[provider.provider] ?? provider.provider}</td>
          <td className="py-2">
            {provider.status === "ok"
              ? provider.windows.map((window, index) => <div key={index}>{formatWindow(window)}</div>)
              : t(`settings.quotas.${provider.status}`, { defaultValue: provider.status })}
          </td>
        </tr>)}</tbody>
      </table>}
    </section>
  );
}
