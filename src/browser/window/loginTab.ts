/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginTab.ts: The login tab's open and its preparation, which login mode reaches through its dependency set.
 */

import type { Browser, Page } from "puppeteer-core";
import { SHARED_WINDOW_TOPOLOGY } from "./sharedWindow.ts";
import { getProfileForUrl } from "../../config/profiles/profiles.ts";
import { getStrategyPreparer } from "../tuning/channelSelection.ts";
import { openSharedWindowTab } from "./tabs.ts";

/**
 * Prepares a login tab for the site its URL names, the way a tune's page is prepared: the URL resolves to its domain's profile, and that profile's strategy
 * runs its preparer on the tab, when it declares one. Login reaches this through its dependency set rather than importing the profile and strategy registries
 * itself, so loginMode.ts stays free of the registries.
 * @param page - The login tab, not yet loaded.
 * @param url - The URL the tab is about to load.
 */
export async function prepareLoginPage(page: Page, url: string): Promise<void> {

  await getStrategyPreparer(getProfileForUrl(url).profile)?.(page);
}

/**
 * Opens a login's tab as the selected tab of PrismCast's shared window, through the open a capture tab takes and the window answer every stream's open resolves
 * with, so the login lands in the window the window sync brings on screen, and a login started with that window gone lands in the window its renewal opens.
 * Login reaches this through its dependency set, so loginMode.ts stays free of the shared window's identity.
 * @param browser - The browser to open the login's tab in.
 * @param open - The open the tab goes through. Defaults to the tabs.ts module's own; a test injects a stand-in.
 * @returns The login's page, or a page created the plain way, in the foreground, when the open could not place it in the shared window.
 */
export async function openLoginPage(browser: Browser, open: typeof openSharedWindowTab = openSharedWindowTab): Promise<Page> {

  return open(browser, { deps: SHARED_WINDOW_TOPOLOGY, select: true });
}
