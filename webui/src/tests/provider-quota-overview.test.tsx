import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ProviderQuotaOverview } from "@/components/settings/ProviderQuotaOverview";
import { fetchProviderQuotas, updateQuotaAlerts } from "@/lib/api";

const configuredProviders = [
  "openai_codex", "gemini", "orcarouter", "github_copilot", "openrouter", "deepseek", "novita",
].map(name => ({ name, label: name, configured: true }));

function TestProviderQuotaOverview({ timeZone, view }: { timeZone?: string; view?: "quotas" | "alerts" }) {
  return <ProviderQuotaOverview timeZone={timeZone} configuredProviders={configuredProviders} view={view} />;
}

vi.mock("@/providers/ClientProvider", () => {
  const getToken = () => "token";
  return { useClient: () => ({ getToken, client: "client" }) };
});
vi.mock("@/lib/api", () => ({ fetchProviderQuotas: vi.fn(), updateQuotaAlerts: vi.fn() }));

describe("provider quota overview", () => {
  beforeEach(() => vi.resetAllMocks());

  it("displays actual quota windows and unavailable providers", async () => {
    vi.mocked(fetchProviderQuotas).mockResolvedValue({
      providers: [
        { provider: "openai_codex", status: "ok", windows: [{ period_seconds: 18000, remaining_percent: 70 }] },
        { provider: "gemini", status: "unavailable", windows: [] },
        { provider: "orcarouter", status: "ok", windows: [], balance: { wallet_usd: 12.4, tools_spendable_usd: 4.5 } },
        { provider: "github_copilot", status: "not_connected", windows: [] },
      ],
    });
    render(<TestProviderQuotaOverview timeZone="Europe/Zurich" />);
    expect(await screen.findByText(/70% remaining/)).toBeTruthy();
    expect(screen.getByText("Quota unavailable")).toBeTruthy();
    expect(screen.queryByText("GitHub Copilot")).toBeNull();
    expect(screen.getByText("Workspace wallet: $12.40")).toBeTruthy();
    expect(screen.getByText("Available for tools: $4.50")).toBeTruthy();
    expect(screen.getByRole("progressbar")).toHaveAttribute("aria-valuenow", "70");
    expect(fetchProviderQuotas).toHaveBeenCalledWith("token");
  });

  it("shows finite remaining quotas as bars but not unlimited quotas or balances", async () => {
    vi.mocked(fetchProviderQuotas).mockResolvedValue({
      providers: [
        { provider: "github_copilot", status: "ok", windows: [
          { period: "monthly", remaining: 1, total: 10 },
          { period: "monthly", unlimited: true },
        ] },
        { provider: "orcarouter", status: "ok", windows: [], balance: { wallet_usd: 2, tools_spendable_usd: 1 } },
      ],
    });
    render(<TestProviderQuotaOverview />);
    const bar = await screen.findByRole("progressbar");
    expect(bar).toHaveAttribute("aria-valuenow", "10");
    expect(bar.firstElementChild).toHaveClass("bg-red-500");
    expect(screen.getByText(/Unlimited/)).toBeTruthy();
  });

  it("surfaces refresh failures", async () => {
    vi.mocked(fetchProviderQuotas).mockResolvedValueOnce({ providers: [] }).mockRejectedValueOnce(new Error("offline"));
    render(<TestProviderQuotaOverview />);
    await waitFor(() => expect(fetchProviderQuotas).toHaveBeenCalledTimes(1));
    fireEvent.click(await screen.findByRole("button", { name: "Refresh" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Unable to load quotas");
  });

  it("hides unconfigured providers while keeping configured unavailable ones", async () => {
    vi.mocked(fetchProviderQuotas).mockResolvedValue({ providers: [
      { provider: "gemini", status: "unavailable", windows: [] },
      { provider: "openrouter", status: "unavailable", windows: [] },
    ] });
    render(<ProviderQuotaOverview configuredProviders={[
      { name: "gemini", label: "Gemini", configured: false },
      { name: "openrouter", label: "OpenRouter", configured: true },
    ]} />);
    expect(await screen.findByText("openrouter")).toBeTruthy();
    expect(screen.queryByText("Gemini")).toBeNull();
    expect(screen.getByText("Quota unavailable")).toBeTruthy();
  });

  it("distinguishes key budgets, free requests, and account balances", async () => {
    vi.mocked(fetchProviderQuotas).mockResolvedValue({ providers: [
      { provider: "openrouter", status: "ok", windows: [
        { kind: "key_budget", remaining: 3, total: 20 },
        { kind: "free_requests", period: "daily", remaining: 10, total: 50 },
      ] },
      { provider: "deepseek", status: "ok", windows: [], balances: [{ currency: "USD", amount: 1.25 }] },
      { provider: "novita", status: "ok", windows: [], balances: [
        { currency: "USD", amount: 100, kind: "available_credit" },
        { currency: "USD", amount: 80, kind: "cash" },
      ] },
    ] });
    render(<TestProviderQuotaOverview />);
    expect(await screen.findByText(/API key budget.*\$3\.00.*\$20\.00/)).toBeTruthy();
    expect(screen.getByText(/Free model requests.*Daily.*10 \/ 50/)).toBeTruthy();
    expect(screen.getByText("Account balance: $1.25")).toBeTruthy();
    expect(screen.getByText("Available credit: $100.00")).toBeTruthy();
    expect(screen.getByText("Cash balance: $80.00")).toBeTruthy();
  });

  it("saves Signal alert settings and surfaces errors", async () => {
    const alerts = { enabled: false, signal_recipient: "", threshold_percent: 20, interval_s: 300 };
    vi.mocked(fetchProviderQuotas).mockResolvedValue({ providers: [], alerts });
    vi.mocked(updateQuotaAlerts).mockRejectedValueOnce(new Error("offline"));
    render(<TestProviderQuotaOverview view="alerts" />);
    fireEvent.change(await screen.findByLabelText("Signal recipient or group ID"), { target: { value: "+123" } });
    fireEvent.click(screen.getByLabelText("Enable Signal alerts"));
    fireEvent.click(screen.getByRole("button", { name: "Save alert settings" }));
    await waitFor(() => expect(updateQuotaAlerts).toHaveBeenCalledWith("client", {
      ...alerts, enabled: true, signal_recipient: "+123",
    }));
    expect(await screen.findByRole("alert")).toHaveTextContent("offline");
  });

  it("keeps unsaved alert edits when quotas are refreshed", async () => {
    const alerts = { enabled: false, signal_recipient: "", threshold_percent: 20, interval_s: 300 };
    vi.mocked(fetchProviderQuotas).mockResolvedValue({ providers: [], alerts });
    render(<TestProviderQuotaOverview view="alerts" />);
    const recipient = await screen.findByLabelText("Signal recipient or group ID");
    fireEvent.change(recipient, { target: { value: "+123" } });
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(fetchProviderQuotas).toHaveBeenCalledTimes(2));
    expect(recipient).toHaveValue("+123");
  });

  it("does not overwrite edits made while saving", async () => {
    const alerts = { enabled: false, signal_recipient: "", threshold_percent: 20, interval_s: 300 };
    vi.mocked(fetchProviderQuotas).mockResolvedValue({ providers: [], alerts });
    let finish!: (value: { alerts: typeof alerts }) => void;
    vi.mocked(updateQuotaAlerts).mockReturnValue(new Promise(resolve => { finish = resolve; }));
    render(<TestProviderQuotaOverview view="alerts" />);
    const recipient = await screen.findByLabelText("Signal recipient or group ID");
    fireEvent.change(recipient, { target: { value: "+123" } });
    fireEvent.click(screen.getByRole("button", { name: "Save alert settings" }));
    fireEvent.change(recipient, { target: { value: "+456" } });
    finish({ alerts: { ...alerts, signal_recipient: "+123" } });
    await waitFor(() => expect(screen.getByRole("button", { name: "Save alert settings" })).not.toBeDisabled());
    expect(recipient).toHaveValue("+456");
  });

  it("does not replace a successful save with an older refresh response", async () => {
    const alerts = { enabled: false, signal_recipient: "", threshold_percent: 20, interval_s: 300 };
    let finish!: (value: { providers: []; alerts: typeof alerts }) => void;
    vi.mocked(fetchProviderQuotas).mockResolvedValueOnce({ providers: [], alerts })
      .mockReturnValueOnce(new Promise(resolve => { finish = resolve; }));
    vi.mocked(updateQuotaAlerts).mockResolvedValue({ alerts: { ...alerts, signal_recipient: "+123" } });
    render(<TestProviderQuotaOverview view="alerts" />);
    const recipient = await screen.findByLabelText("Signal recipient or group ID");
    fireEvent.change(recipient, { target: { value: "+123" } });
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    fireEvent.click(screen.getByRole("button", { name: "Save alert settings" }));
    await waitFor(() => expect(updateQuotaAlerts).toHaveBeenCalled());
    await act(async () => { finish({ providers: [], alerts }); });
    expect(recipient).toHaveValue("+123");
  });

  it("refreshes every minute only while the page is visible", async () => {
    vi.useFakeTimers();
    const visibility = vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible");
    try {
      vi.mocked(fetchProviderQuotas).mockResolvedValue({ providers: [] });
      render(<TestProviderQuotaOverview />);
      await act(async () => {});
      expect(fetchProviderQuotas).toHaveBeenCalledTimes(1);
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(fetchProviderQuotas).toHaveBeenCalledTimes(2);
      visibility.mockReturnValue("hidden");
      act(() => document.dispatchEvent(new Event("visibilitychange")));
      await act(async () => { await vi.advanceTimersByTimeAsync(120_000); });
      expect(fetchProviderQuotas).toHaveBeenCalledTimes(2);
    } finally {
      visibility.mockRestore();
      vi.useRealTimers();
    }
  });
});
