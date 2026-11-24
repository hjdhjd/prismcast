/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabActivated.ts: The name of the event the page announces a main tab on, which the features that start or stop with their tab listen for.
 */

/**
 * The event a main tab's switch dispatches on the document, carrying the tab it shows: the main tab bar dispatches it at each switch, and the status display at a
 * page shown again after a long while hidden, so the log viewer reconnects its stream and the modal stack reads which dialog the page shows.
 */
export const TAB_ACTIVATED = "tabactivated";
