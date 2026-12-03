import { expect, test, type WebSocketRoute } from "@playwright/test";

for (const width of [390, 1440]) {
  test(`provider activity fits ${width}px and shows a real active call`, async ({ page }) => {
    await page.setViewportSize({ width, height: 900 });
    let socket: WebSocketRoute;
    await page.routeWebSocket("**/provider-activity-fixture", route => { socket = route; });
    await page.goto("/browser/fixture.html?case=skeleton-additions&surface=settings&state=loaded&section=activity");
    const section = page.locator('[data-settings-section="activity"]');
    await expect(section.getByText("Provider map")).toBeVisible({ timeout: 15_000 });
    await expect(section.getByText("No calls recorded yet.")).toBeVisible();
    await expect(section.getByText("0 matching calls")).toBeVisible();
    socket!.send(JSON.stringify({
      event: "provider_activity", revision: 2, recorded: false,
      active: [{ id: "fixture", started_at_ms: Date.now(), provider: "openai", model: "example-model", source: "user", stream: false }],
    }));
    await expect(section.getByText("In progress", { exact: true })).toBeVisible();
    await expect(section.getByText("1 active")).toBeVisible();
    await expect(section.getByText("Anthropic", { exact: true })).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
    const cards = section.locator("article");
    await expect(cards).toHaveCount(1);
    const box = await cards.first().boundingBox();
    expect(box).not.toBeNull();
    expect(box!.x).toBeGreaterThanOrEqual(0);
    expect(box!.x + box!.width).toBeLessThanOrEqual(width);
    socket!.send(JSON.stringify({ event: "provider_activity", revision: 3, active: [], recorded: false }));
    await expect(section.getByText("In progress", { exact: true })).toHaveCount(0);
  });
}
