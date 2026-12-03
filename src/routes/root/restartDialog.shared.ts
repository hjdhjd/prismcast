/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restartDialog.shared.ts: The ids of the restart dialog a restart deferred for running streams waits in, which the landing page's server renders once and the
 * page's restart client writes into and opens.
 */

/**
 * The ids of the restart dialog and of the parts the page writes: the sentence it opens with and the count of the streams running.
 */
export const RESTART_DIALOG_IDS = {

  count: "restart-stream-count",
  dialog: "restart-dialog",
  opening: "restart-opening"
} as const;
