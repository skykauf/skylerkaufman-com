import { test, expect } from "@playwright/test";
import {
  assertMinTapTarget,
  assertNoHorizontalOverflow,
  assertViewportMeta,
} from "./helpers";

const PATHS = (process.env.MOBILE_PATHS || "/")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const EXPECTED_LINKS = [
  "Volleyball",
  "Health",
  "Travel",
  "Books",
  "Career",
  "Family",
] as const;

for (const path of PATHS) {
  test.describe(`mobile smoke ${path}`, () => {
    test.beforeEach(async ({ page }) => {
      const res = await page.goto(path, { waitUntil: "domcontentloaded" });
      expect(
        res?.ok() || res?.status() === 304,
        `bad status for ${path}`,
      ).toBeTruthy();
    });

    test("viewport meta present", async ({ page }) => {
      await assertViewportMeta(page);
    });

    test("no document horizontal overflow", async ({ page }) => {
      await page.waitForTimeout(300);
      await assertNoHorizontalOverflow(page);
    });

    test("brand and hub links visible", async ({ page }) => {
      await expect(page.getByRole("heading", { name: "SkylerKaufman.com" })).toBeVisible();
      for (const name of EXPECTED_LINKS) {
        await expect(
          page.locator(".planet-guide a").filter({ hasText: name }),
        ).toBeVisible();
      }
      // Achievements live on volleyball.*; analytics subdomain stays unlisted
      await expect(
        page.locator(`a[href="https://volleyball.skylerkaufman.com/"]`),
      ).toHaveCount(1);
      await expect(
        page.locator(`a[href="https://volleyball-analytics.skylerkaufman.com/"]`),
      ).toHaveCount(0);
      await expect(
        page.locator(`a[href="https://skyler-volleyball.skylerkaufman.com/"]`),
      ).toHaveCount(0);
    });

    test("planet-guide tap targets ≥ 44px", async ({ page }) => {
      const links = page.locator(".planet-guide a");
      await expect(links).toHaveCount(EXPECTED_LINKS.length);
      const count = await links.count();
      for (let i = 0; i < count; i++) {
        await assertMinTapTarget(links.nth(i));
      }
    });

    test("copy stays clear of planet gutter band in landscape", async ({
      page,
    }, testInfo) => {
      test.skip(
        !testInfo.project.name.includes("landscape"),
        "landscape-only layout check",
      );
      const wrap = page.locator("main.wrap");
      await expect(wrap).toBeVisible();
      const box = await wrap.boundingBox();
      expect(box, "wrap not laid out").toBeTruthy();
      const vw = page.viewportSize()!.width;
      // Content should sit in the center band; planets are parked in side gutters.
      expect(box!.x).toBeGreaterThan(vw * 0.15);
      expect(box!.x + box!.width).toBeLessThan(vw * 0.85);
      await assertNoHorizontalOverflow(page);
    });
  });
}
