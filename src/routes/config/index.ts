/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: Configuration endpoint coordinator for PrismCast.
 */
import type { Express } from "express";
import { setupChannelRoutes } from "./channels/index.ts";
import { setupProfileRoutes } from "./services.ts";
import { setupSettingsRoutes } from "./settings.ts";

/**
 * Configures the configuration endpoints. The configuration UI is rendered on the main page and accessed via hash navigation (/#config/<section>, /#channels);
 * this function mounts the data endpoints under /config that the client-side scripts call - settings, channels, and profiles routes.
 * @param app - The Express application.
 */
export function setupConfigEndpoint(app: Express): void {

  setupSettingsRoutes(app);
  setupChannelRoutes(app);
  setupProfileRoutes(app);
}

// Barrel re-exports for external consumers.

export { OPTIONAL_COLUMNS, generateChannelRowHtml, generateChannelSummary, generateChannelToolbar, generateChannelsPanel, generateServicesLink,
  generateServicesPanel } from "./channels/index.ts";
export { collectPendingSettings, generateAdvancedTabContent, generateCollapsibleSection, generateSettingsFormFooter, generateSettingsTabContent } from "./settings.ts";
export { generateCustomProfilesPanel, generateProfileToolbar, generateProfileWizardModal } from "./services.ts";
