/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * minimumBrowsers.ts: The oldest browsers the webUI supports, declared once.
 */

import { html } from "../../utils/rules/markup.shared.ts";

// The oldest Safari release the webUI supports.
export const MINIMUM_SAFARI_VERSION = "27.2";

// The oldest Chrome major version the webUI supports.
export const MINIMUM_CHROME_VERSION = 157;

// The phrase the landing page's load notice and Help's What you need name the oldest browsers with.
export const MINIMUM_BROWSERS = html("Safari ", MINIMUM_SAFARI_VERSION, " or later, or Chrome ", MINIMUM_CHROME_VERSION, " or later");
