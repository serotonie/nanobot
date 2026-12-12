import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ProviderActivity } from "@/components/settings/ProviderActivity";
import { fetchCallHistory, fetchProviderActivity } from "@/lib/api";
import type { ConnectionStatus, InboundEvent } from "@/lib/types";

type ActivityEvent = Extract<InboundEvent, { event: "provider_activity" }>;
const transport = vi.hoisted(() => ({
  statusHandlers: new Set<(status: ConnectionStatus) => void>(),
  activityHandlers: new Set<(event: ActivityEvent) => void>(),
  readyHandlers: new Set<() => void>(),
  status: "open" as ConnectionStatus,
}));
vi.mock("@/providers/ClientProvider", () => {
  const getToken = () => "token";
  const client = {
    onStatus: (fn: (status: ConnectionStatus) => void) => {
      transport.statusHandlers.add(fn); fn(transport.status);
      return () => transport.statusHandlers.delete(fn);
    },
    onProviderActivity: (fn: (event: ActivityEvent) => void) => {
      transport.activityHandlers.add(fn);
      return () => transport.activityHandlers.delete(fn);
    },
    onReady: (fn: () => void) => {
      transport.readyHandlers.add(fn);
      return () => transport.readyHandlers.delete(fn);
    },
  };
  return { useClient: () => ({ getToken, client }) };
});
vi.mock("@/lib/api", () => ({ fetchProviderActivity: vi.fn(), fetchCallHistory: vi.fn() }));

const providers = [
  { name: "connected", label: "Connected provider", configured: true },
  { name: "missing", label: "Missing provider", configured: false },
];
const call = {
  id: "active", started_at_ms: 1700000000000, provider: "connected",
  model: "model-a", source: "cron", stream: true,
};

function emit(event: ActivityEvent) {
  act(() => transport.activityHandlers.forEach(handler => handler(event)));
}

describe("provider activity", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    vi.mocked(fetchCallHistory).mockResolvedValue({
      calls: [], total: 0, total_tokens: 0, estimated_tokens: 0, measured_requests: 0,
      page: 1, page_size: 25, groups: [], groups_truncated: false,
    });
    transport.status = "open";
    transport.activityHandlers.clear();
    transport.statusHandlers.clear();
    transport.readyHandlers.clear();
  });

  it("applies live starts and finishes without polling and refreshes recorded calls", async () => {
    vi.mocked(fetchProviderActivity)
      .mockResolvedValueOnce({ revision: 1, active: [], recent: [] })
      .mockResolvedValueOnce({ revision: 4, active: [], recent: [{
        ...call, id: 1, duration_ms: 1200, finish_reason: "error", error_kind: "timeout",
      }] });
    render(<ProviderActivity providers={providers} timeZone="UTC" />);
    await screen.findByText("No calls recorded yet.");
    emit({ event: "provider_activity", revision: 2, active: [call], recorded: false });
    expect(screen.getByText("In progress")).toBeTruthy();
    expect(screen.getByText("1 active")).toBeTruthy();
    expect(screen.queryByText("Missing provider")).toBeNull();
    emit({ event: "provider_activity", revision: 3, active: [], recorded: false });
    expect(screen.queryByText("In progress")).toBeNull();
    emit({ event: "provider_activity", revision: 4, active: [], recorded: true });
    expect(await screen.findByText("Failed or cancelled")).toBeTruthy();
    expect(screen.getByText("timeout")).toBeTruthy();
    expect(screen.getByText("1.2 s")).toBeTruthy();
    expect(fetchProviderActivity).toHaveBeenCalledTimes(2);
  });

  it("does not let older snapshots or out-of-order events overwrite live state", async () => {
    let finish!: (value: Awaited<ReturnType<typeof fetchProviderActivity>>) => void;
    vi.mocked(fetchProviderActivity).mockReturnValue(new Promise(resolve => { finish = resolve; }));
    render(<ProviderActivity providers={providers} />);
    emit({ event: "provider_activity", revision: 8, active: [call], recorded: false });
    emit({ event: "provider_activity", revision: 7, active: [], recorded: false });
    await act(async () => { finish({ revision: 6, active: [], recent: [] }); });
    expect(screen.getByText("In progress")).toBeTruthy();
  });

  it("clears stale active calls and resynchronizes after reconnection", async () => {
    vi.mocked(fetchProviderActivity)
      .mockResolvedValueOnce({ revision: 3, active: [call], recent: [] })
      .mockResolvedValueOnce({ revision: 0, active: [], recent: [] });
    render(<ProviderActivity providers={providers} />);
    await screen.findByText("In progress");
    act(() => transport.statusHandlers.forEach(handler => handler("reconnecting")));
    expect(screen.queryByText("In progress")).toBeNull();
    expect(screen.getByRole("status")).toHaveTextContent("Connection lost");
    act(() => transport.statusHandlers.forEach(handler => handler("open")));
    expect(await screen.findByText("No calls recorded yet.")).toBeTruthy();
    expect(fetchProviderActivity).toHaveBeenCalledTimes(2);
  });

  it("shows filtered statistics and opens the complete fallback chain", async () => {
    const chain = "a".repeat(32);
    vi.mocked(fetchProviderActivity).mockResolvedValue({ revision: 0, active: [], recent: [] });
    vi.mocked(fetchCallHistory).mockResolvedValue({
      calls: [{ ...call, id: 1, duration_ms: 2000, fallback_chain_id: chain, fallback_candidate: 1, fallback_reason: "timeout" }],
      total: 2, total_tokens: 100, estimated_tokens: 20, measured_requests: 1,
      page: 1, page_size: 25, groups: [{
        provider: "connected", model: "model-a", requests: 2, failed_requests: 1,
        duration_ms: 4000, total_tokens: 100, estimated_tokens: 20, measured_requests: 1,
      }], groups_truncated: false,
    });
    render(<ProviderActivity providers={providers} />);
    expect(await screen.findByRole("progressbar", { name: /Average latency.*2/ })).toBeTruthy();
    expect(screen.getByText("100 tokens in matching calls")).toBeTruthy();
    expect(screen.getAllByText("Usage unavailable for 1 calls").length).toBeGreaterThan(0);
    fireEvent.change(screen.getByLabelText("Provider (exact)"), { target: { value: "connected" } });
    await waitFor(() => expect(vi.mocked(fetchCallHistory).mock.lastCall?.[1].get("provider")).toBe("connected"));
    fireEvent.click(await screen.findByRole("button", { name: "Show fallback chain" }));
    await waitFor(() => {
      const params = vi.mocked(fetchCallHistory).mock.lastCall?.[1];
      expect(params?.get("chain_id")).toBe(chain);
      expect(params?.get("provider")).toBeNull();
      expect(params?.get("start_ms")).toBeNull();
    });
  });

  it("resynchronizes when the page becomes visible", async () => {
    const visibility = vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible");
    try {
      vi.mocked(fetchProviderActivity).mockResolvedValue({ revision: 0, active: [], recent: [] });
      render(<ProviderActivity providers={[]} />);
      await screen.findByText("No calls recorded yet.");
      visibility.mockReturnValue("hidden");
      fireEvent(document, new Event("visibilitychange"));
      visibility.mockReturnValue("visible");
      fireEvent(document, new Event("visibilitychange"));
      await waitFor(() => expect(fetchProviderActivity).toHaveBeenCalledTimes(2));
    } finally {
      visibility.mockRestore();
    }
  });
});
