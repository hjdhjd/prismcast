/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loadNotice.shared.ts: The names the landing page's load notice is read by, which the server's markup and stylesheet and the page's tab selection share.
 */

/* The landing page renders one notice saying the page did not finish loading, and one stylesheet rule shows it while the root element carries neither the main
 * tab selection nor the pending attribute. The tab selection removes the notice once it has recorded the main tab, and the load guard holds the pending
 * attribute on the root while it decides whether a failed load earns a reload, so no frame paints the notice during a healthy load or a first attempt.
 */

// The notice's class, by which the stylesheet's rule and the tab selection find it.
export const LOAD_NOTICE_CLASS = "load-notice";

// The root element attribute the load guard holds while it decides a load's outcome, which the server names on the guard's tag and the stylesheet's rule reads.
export const LOAD_PENDING_ATTRIBUTE = "data-load-pending";
