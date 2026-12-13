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

/** Hub canvas planets keep ≥ minPx sky outside main.wrap and elementFromPoint hits sky. */
export async function assertPlanetsClickable(
  page: Page,
  minPx = 44,
): Promise<void> {
  await page.waitForFunction(() => window.__hubCosmicTestApi?.getProjectPlanets);
  const failures = await page.evaluate((minOutside) => {
    const api = window.__hubCosmicTestApi;
    const wrap = api.getWrapRect();
    if (!wrap) return [{ label: "(missing wrap)", reason: "no wrap" }];

    const planets = api.getProjectPlanets(0);

    function pointInWrap(x: number, y: number) {
      return (
        x >= wrap.left &&
        x <= wrap.right &&
        y >= wrap.top &&
        y <= wrap.bottom
      );
    }

    function distPointToRect(x: number, y: number) {
      const dx = Math.max(wrap.left - x, 0, x - wrap.right);
      const dy = Math.max(wrap.top - y, 0, y - wrap.bottom);
      return Math.hypot(dx, dy);
    }

    function isBlocked(el: Element | null) {
      if (!el) return true;
      return Boolean(el.closest(".planet-guide a"));
    }

    const out: { label: string; clearPx: number; clickable: boolean }[] = [];

    for (const p of planets) {
      let clearPx = 0;
      let clickable = false;
      const steps = 48;
      for (let i = 0; i < steps; i++) {
        const a = (i / steps) * Math.PI * 2;
        for (const frac of [1, 0.75, 0.5]) {
          const x = p.cx + Math.cos(a) * p.r * frac;
          const y = p.cy + Math.sin(a) * p.r * frac;
          if (pointInWrap(x, y)) continue;
          clearPx = Math.max(clearPx, distPointToRect(x, y));
          const el = document.elementFromPoint(x, y);
          if (!isBlocked(el)) clickable = true;
        }
      }
      if (clearPx < minOutside || !clickable) {
        out.push({ label: p.label, clearPx, clickable });
      }
    }
    return out;
  }, minPx);

  expect(
    failures,
    failures.length
      ? failures
          .map(
            (f) =>
              `${f.label}: clear=${"clearPx" in f ? f.clearPx : "?"}px clickable=${"clickable" in f ? f.clickable : "?"}`,
          )
          .join("; ")
      : "planets clickable",
  ).toEqual([]);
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
