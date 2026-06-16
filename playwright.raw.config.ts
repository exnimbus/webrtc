import { defineConfig, devices } from '@playwright/test'

export default defineConfig({
  testDir: './tests',
  fullyParallel: false,
  forbidOnly: !!process.env.CI,
  retries: 0,
  workers: 1,
  reporter: process.env.CI ? 'github' : 'line',
  timeout: 20 * 60_000,
  use: {
    trace: 'on-first-retry',
    actionTimeout: 15_000,
  },
  projects: [
    {
      name: process.env.CI ? 'chrome' : 'chromium',
      use: {
        ...devices['Desktop Chrome'],
        ...(process.env.CI ? { channel: 'chrome' as const } : {}),
      },
    },
  ],
})
