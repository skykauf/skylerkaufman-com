import type { Locator, Page } from "@playwright/test";
import { expect } from "@playwright/test";

/** Document-level horizontal overflow (nested overflow:auto scrollers OK). */
export async function assertNoHorizontalOverflow(
  page: Page,
  epsilonPx = 1,
): Promise<void> {
  const { clientWidth, scrollWidth } = await page.evaluate(() => {
    const el = document.documentElement;
    return { clientWidth: el.clientWidth, scrollWidth: el.scrollWidth };
  });
  expect(
    scrollWidth,
    `horizontal overflow: scrollWidth=${scrollWidth} clientWidth=${clientWidth}`,
  ).toBeLessThanOrEqual(clientWidth + epsilonPx);
}

/** Bounding box must meet WCAG-ish 44×44 touch target. */
export async function assertMinTapTarget(
  locator: Locator,
  min = 44,
): Promise<void> {
  const box = await locator.boundingBox();
  expect(box, "element not visible").toBeTruthy();
  expect(box!.width, `width ${box!.width} < ${min}`).toBeGreaterThanOrEqual(min);
  expect(box!.height, `height ${box!.height} < ${min}`).toBeGreaterThanOrEqual(
    min,
  );
}

export async function assertViewportMeta(page: Page): Promise<void> {
  const content = await page
    .locator('meta[name="viewport"]')
    .getAttribute("content");
  expect(content, "missing viewport meta").toBeTruthy();
  expect(content!.toLowerCase()).toMatch(
    /width\s*=\s*device-width|initial-scale/,
  );
}
