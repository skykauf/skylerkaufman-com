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

/** Guide + canvas planet order (Family stays deployed but unlinked). */
const EXPECTED_LINKS = [
  "Health",
  "Travel",
  "Books",
  "Volleyball",
  "Career",
  "Education",
  "Writing",
  "Finance",
  "Gambling",
] as const;

const EXPECTED_HREFS = [
  "https://health.skylerkaufman.com/",
  "https://travel.skylerkaufman.com/",
  "https://books.skylerkaufman.com/",
  "https://volleyball.skylerkaufman.com/",
  "https://career.skylerkaufman.com/",
  "https://education.skylerkaufman.com/",
  "https://writing.skylerkaufman.com/",
  "https://finance.skylerkaufman.com/",
  "https://gambling.skylerkaufman.com/",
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

    test("brand and hub links visible in order", async ({ page }) => {
      await expect(page.getByRole("heading", { name: "SkylerKaufman.com" })).toBeVisible();
      const links = page.locator(".planet-guide a");
      await expect(links).toHaveCount(EXPECTED_LINKS.length);
      await expect(page.locator(".planet-guide__name")).toHaveText([
        ...EXPECTED_LINKS,
      ]);
      for (let i = 0; i < EXPECTED_HREFS.length; i++) {
        await expect(links.nth(i)).toHaveAttribute("href", EXPECTED_HREFS[i]);
      }
      await expect(page.locator(".planet-guide__hint")).toHaveText([
        " — metrics dashboard",
        " — year on a map",
        " — Goodreads library",
        " — achievements & results",
        " — GitHub timeline",
        " — high school and mit coursework",
        " — school essays",
        " — income, spending and savings as percentages",
        " — sports betting results in units",
      ]);
      await expect(
        page.locator(`a[href="https://family.skylerkaufman.com/"]`),
      ).toHaveCount(0);
      await expect(
        page.locator(`a[href="https://finance.skylerkaufman.com/"]`),
      ).toHaveCount(1);
      await expect(
        page.locator(`a[href="https://gambling.skylerkaufman.com/"]`),
      ).toHaveCount(1);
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
