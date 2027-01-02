import { expect, test } from "@playwright/test";

test.describe("Cloud Simulation Engine Control Plane", () => {
  test("renders control plane with zero runtime errors and no horizontal overflow", async ({
    page,
  }, testInfo) => {
    const consoleErrors: string[] = [];
    const pageErrors: string[] = [];
    const serverErrors: string[] = [];

    page.on("console", (msg) => {
      if (msg.type() === "error") {
        consoleErrors.push(msg.text());
      }
    });
    page.on("pageerror", (err) => {
      pageErrors.push(err.message);
    });
    page.on("response", (res) => {
      if (res.status() >= 500) {
        serverErrors.push(`${res.status()} ${res.url()}`);
      }
    });

    await page.goto("/");
    await expect(
      page.getByRole("heading", { name: "New run" })
    ).toBeVisible();
    await expect(page.getByText("Worker demand")).toBeVisible();
    await expect(page.getByRole("heading", { name: "Workers" })).toBeVisible();
    await expect(
      page.getByRole("heading", { name: "Recent runs" })
    ).toBeVisible();

    const overflow = await page.evaluate(
      () => document.documentElement.scrollWidth > window.innerWidth
    );
    expect(overflow).toBe(false);

    await page.screenshot({
      path: testInfo.outputPath(`control-plane-${testInfo.project.name}.png`),
      fullPage: true,
    });

    expect(consoleErrors).toEqual([]);
    expect(pageErrors).toEqual([]);
    expect(serverErrors).toEqual([]);
  });

  test("validates oversized submit rejection and completes a live distributed simulation run", async ({
    page,
  }, testInfo) => {
    await page.goto("/");

    // Only run interactive mutations once on desktop to keep test state clean
    if (testInfo.project.name !== "desktop-1440x900") {
      await expect(page.getByRole("button", { name: "Launch simulation" })).toBeVisible();
      return;
    }

    // 1. Submit invalid oversized run (workers = 99) -> expect HTTP 400 validation alert
    await page.locator('input[name="runId"]').fill("pw-reject-99");
    await page.locator('input[name="workers"]').fill("99");
    await page.getByRole("button", { name: "Launch simulation" }).click();

    await expect(
      page.getByRole("region", { name: "New run" }).getByRole("alert")
    ).toContainText("exceeds cluster limit");
    await expect(
      page.getByRole("cell", { name: "pw-reject-99" })
    ).toBeVisible();

    // 2. Submit valid distributed 2-worker run -> wait for Completed status & signature
    const liveRunId = `pw-live-${Date.now().toString().slice(-4)}`;
    await page.locator('input[name="runId"]').fill(liveRunId);
    await page.locator('input[name="workers"]').fill("2");
    await page.locator('input[name="cloudletCount"]').fill("60");
    await page.locator('input[name="latencyUs"]').fill("25000");
    await page.getByRole("button", { name: "Launch simulation" }).click();

    await expect(page.getByRole("status")).toContainText(liveRunId);
    await expect(
      page.locator("h2", { hasText: liveRunId })
    ).toBeVisible();
    await expect(page.getByText(/Signature: \d+:/)).toBeVisible({
      timeout: 20_000,
    });
  });

  test("navigates benchmarks and metrics pages and switches 1M/10M tiers cleanly", async ({
    page,
  }, testInfo) => {
    const pageErrors: string[] = [];
    page.on("pageerror", (err) => pageErrors.push(err.message));

    await page.goto("/benchmarks");
    await expect(
      page.getByRole("heading", {
        name: /5 of 5 configurations produce the same signature/,
      })
    ).toBeVisible();
    await expect(page.getByText("10M events, 250,000 µs lookahead")).toBeVisible();
    await expect(page.getByText("912,177 ev/s, 1,600 per window")).toBeVisible();

    await page.getByRole("button", { name: "Small, 1M" }).click();
    await expect(page.getByText("1M events, 100,000 µs lookahead")).toBeVisible();
    await expect(page.getByText("699,368 ev/s, 401 per window")).toBeVisible();

    const benchOverflow = await page.evaluate(
      () => document.documentElement.scrollWidth > window.innerWidth
    );
    expect(benchOverflow).toBe(false);

    await page.screenshot({
      path: testInfo.outputPath(`benchmarks-${testInfo.project.name}.png`),
      fullPage: true,
    });

    await page.goto("/metrics");
    await expect(
      page.getByRole("heading", { name: "Prometheus /metrics" })
    ).toBeVisible();
    await expect(page.getByText("sim_workers_demand")).toBeVisible();

    const metricsOverflow = await page.evaluate(
      () => document.documentElement.scrollWidth > window.innerWidth
    );
    expect(metricsOverflow).toBe(false);
    expect(pageErrors).toEqual([]);
  });
});
