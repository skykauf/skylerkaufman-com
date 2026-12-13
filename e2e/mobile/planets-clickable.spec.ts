import { test } from "@playwright/test";
import { assertPlanetsClickable } from "./helpers";

const HUB_VIEWPORTS = [
  { name: "1440x900", width: 1440, height: 900 },
  { name: "1024x768", width: 1024, height: 768 },
  { name: "768x1024", width: 768, height: 1024 },
  { name: "390x844", width: 390, height: 844 },
  { name: "360x640", width: 360, height: 640 },
  { name: "844x390-landscape", width: 844, height: 390 },
] as const;

for (const vp of HUB_VIEWPORTS) {
  test.describe(`hub planets clickable @ ${vp.name}`, () => {
    test.use({ viewport: { width: vp.width, height: vp.height } });

    test("each project planet has unoccluded sky hit target", async ({ page }) => {
      await page.emulateMedia({ reducedMotion: "reduce" });
      await page.goto("/", { waitUntil: "domcontentloaded" });
      await page.waitForTimeout(150);
      await assertPlanetsClickable(page, 44);
    });
  });
}