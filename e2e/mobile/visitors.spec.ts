import { test, expect } from "@playwright/test";
import { assertNoHorizontalOverflow, assertViewportMeta } from "./helpers";

test.describe("visitors page", () => {
  test("shows aggregate traffic headings and no raw addresses", async ({
    page,
  }) => {
    const res = await page.goto("/visitors", { waitUntil: "domcontentloaded" });
    expect(res?.ok() || res?.status() === 304).toBeTruthy();
    await assertViewportMeta(page);
    await expect(page.getByRole("heading", { name: "Visitors" })).toBeVisible();
    await expect(
      page.getByText(
        "Aggregate page views for the hub and its linked sites, plus rejected",
      ),
    ).toBeVisible();
    await expect(page.locator('a[href="/"]')).toBeVisible();
    const body = await page.locator("body").innerText();
    expect(body).not.toMatch(/\b\d{1,3}(?:\.\d{1,3}){3}\b/);
    await page.waitForTimeout(300);
    await assertNoHorizontalOverflow(page);
  });
});
