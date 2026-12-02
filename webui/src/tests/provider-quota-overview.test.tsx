import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ProviderQuotaOverview } from "@/components/settings/ProviderQuotaOverview";
import { fetchProviderQuotas } from "@/lib/api";

vi.mock("@/providers/ClientProvider", () => {
  const getToken = () => "token";
  return { useClient: () => ({ getToken }) };
});
vi.mock("@/lib/api", () => ({ fetchProviderQuotas: vi.fn() }));

describe("provider quota overview", () => {
  beforeEach(() => vi.clearAllMocks());

  it("displays actual quota windows and unavailable providers", async () => {
    vi.mocked(fetchProviderQuotas).mockResolvedValue({
      providers: [
        { provider: "openai_codex", status: "ok", windows: [{ period_seconds: 18000, remaining_percent: 70 }] },
        { provider: "gemini", status: "unavailable", windows: [] },
        { provider: "github_copilot", status: "not_connected", windows: [] },
      ],
    });
    render(<ProviderQuotaOverview timeZone="Europe/Zurich" />);
    expect(await screen.findByText(/70% remaining/)).toBeTruthy();
    expect(screen.getByText("Quota unavailable")).toBeTruthy();
    expect(screen.getByText("Not connected")).toBeTruthy();
    expect(fetchProviderQuotas).toHaveBeenCalledWith("token");
  });

  it("surfaces refresh failures", async () => {
    vi.mocked(fetchProviderQuotas).mockResolvedValueOnce({ providers: [] }).mockRejectedValueOnce(new Error("offline"));
    render(<ProviderQuotaOverview />);
    await waitFor(() => expect(fetchProviderQuotas).toHaveBeenCalledTimes(1));
    fireEvent.click(await screen.findByRole("button", { name: "Refresh" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Unable to load quotas");
  });
});
