import { defineConfig, devices } from "@playwright/test";

/**
 * Mobile-focused Playwright projects for the apex hub.
 * Override BASE_URL for preview or prod; local default uses webServer.
 */
const baseURL = process.env.BASE_URL || "http://127.0.0.1:3000";

export default defineConfig({
  testDir: "./e2e/mobile",
  fullyParallel: true,
  forbidOnly: !!process.env.CI,
  retries: process.env.CI ? 1 : 0,
  workers: process.env.CI ? 2 : undefined,
  reporter: process.env.CI ? [["github"], ["html", { open: "never" }]] : "list",
  timeout: 60_000,
  expect: {
    toHaveScreenshot: {
      maxDiffPixelRatio: 0.02,
      animations: "disabled",
    },
  },
  use: {
    baseURL,
    trace: "on-first-retry",
    screenshot: "only-on-failure",
  },
  webServer: process.env.BASE_URL
    ? undefined
    : {
        command: "npm start",
        url: "http://127.0.0.1:3000",
        reuseExistingServer: !process.env.CI,
        timeout: 60_000,
      },
  projects: [
    {
      name: "hub-planets",
      testMatch: "**/planets-clickable.spec.ts",
      use: { ...devices["Desktop Chrome"], browserName: "chromium" },
    },
    {
      name: "mobile-iphone",
      testIgnore: "**/planets-clickable.spec.ts",
      use: { ...devices["iPhone 13"], browserName: "chromium" },
    },
    {
      name: "mobile-pixel",
      testIgnore: "**/planets-clickable.spec.ts",
      use: { ...devices["Pixel 7"], browserName: "chromium" },
    },
    {
      name: "mobile-ipad",
      testIgnore: "**/planets-clickable.spec.ts",
      use: { ...devices["iPad Mini"], browserName: "chromium" },
    },
    {
      name: "mobile-iphone-landscape",
      testIgnore: "**/planets-clickable.spec.ts",
      use: {
        ...devices["iPhone 13"],
        browserName: "chromium",
        viewport: { width: 844, height: 390 },
      },
    },
    {
      name: "mobile-360",
      testIgnore: "**/planets-clickable.spec.ts",
      use: {
        ...devices["Pixel 7"],
        browserName: "chromium",
        viewport: { width: 360, height: 640 },
      },
    },
    {
      name: "mobile-390",
      testIgnore: "**/planets-clickable.spec.ts",
      use: {
        ...devices["iPhone 13"],
        browserName: "chromium",
        viewport: { width: 390, height: 844 },
      },
    },
  ],
});
