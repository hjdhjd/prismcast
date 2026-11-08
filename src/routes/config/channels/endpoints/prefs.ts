/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * prefs.ts: Channel table display preferences and setup state endpoints.
 *
 * These endpoints are thin adapters over the display-prefs and setup-state helpers in config/userChannels. Validation happens here (HTTP boundary); the actual
 * state mutation and persistence lives in the config layer.
 */
import type { Express, Request, Response } from "express";
import { UNKNOWN_SORT_FIELD_MESSAGE, isChannelSortField } from "../../../../config/channelSort.ts";
import { UNSAVED_CHANGE_WARNING, readRequestBody, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { VALID_OPTIONAL_COLUMNS, buildChannelTableState } from "../table.ts";
import { closeServicesPrompt, markSetupCompleted, mutateChannelDisplayPrefs } from "../../../../config/userChannels.ts";
import { route } from "../http/handler.ts";

// The sentence the display-prefs endpoint refuses a visible column outside VALID_OPTIONAL_COLUMNS with.
export const UNKNOWN_COLUMN_MESSAGE = "Each visible column must be one of the channel table's optional columns.";

/**
 * Registers the display-preferences, setup-completed and services-prompt endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerPrefsRoutes(app: Express): void {

  // POST /config/channels/display-prefs - Update channel table display preferences (visible columns, sort field, sort direction). Every field is optional;
  // mutateChannelDisplayPrefs writes only the supplied fields, so a field the request leaves out keeps the value the file holds, and the supplied ones reach
  // the running configuration before the route answers, and the file too unless it refuses the write, which the answer's unsaved-change warning reports.
  app.post("/config/channels/display-prefs", route("update display preferences", async (req: Request, res: Response) => {

    const body = readRequestBody<{ sortDirection?: string; sortField?: string; visibleColumns?: string[] }>(req, res);

    if(!body) {

      return;
    }

    if(body.visibleColumns !== undefined) {

      if(!Array.isArray(body.visibleColumns)) {

        sendValidationError(res, "visibleColumns must be an array.");

        return;
      }

      for(const col of body.visibleColumns) {

        if(!VALID_OPTIONAL_COLUMNS.has(col)) {

          sendValidationError(res, UNKNOWN_COLUMN_MESSAGE);

          return;
        }
      }
    }

    if((body.sortField !== undefined) && !isChannelSortField(body.sortField)) {

      sendValidationError(res, UNKNOWN_SORT_FIELD_MESSAGE);

      return;
    }

    if((body.sortDirection !== undefined) && (body.sortDirection !== "asc") && (body.sortDirection !== "desc")) {

      sendValidationError(res, "sortDirection must be \"asc\" or \"desc\".");

      return;
    }

    // After the validation guards above, TypeScript's control-flow analysis narrows sortDirection to "asc" | "desc" and, through isChannelSortField's type
    // predicate, sortField to a ChannelSortField.
    const update: Parameters<typeof mutateChannelDisplayPrefs>[0] = {};

    if(body.sortDirection !== undefined) {

      update.channelSortDirection = body.sortDirection;
    }

    if(body.sortField !== undefined) {

      update.channelSortField = body.sortField;
    }

    if(body.visibleColumns !== undefined) {

      update.visibleColumns = body.visibleColumns;
    }

    const { persisted } = await mutateChannelDisplayPrefs(update);

    sendSuccess(res, { persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  // POST /config/channels/setup-completed - Mark the Service Setup flow as completed. Called when the wizard finishes or the user explicitly skips. Returns a
  // counts-only patch so the client can refresh summary counters after the wizard's service step changed the service list (a service it adds
  // may reveal channels that were off the list).
  app.post("/config/channels/setup-completed", route("save setup state", async (_req: Request, res: Response) => {

    const { persisted } = await markSetupCompleted();

    const { counts, scopeCounts } = buildChannelTableState();

    sendSuccess(res, { patch: { counts, rows: [], scopeCounts }, persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  // POST /config/channels/services-prompt-closed - Close the upgrade's prompt, keeping the setup as it is. The page moves nothing on the answer, so it carries no patch.
  app.post("/config/channels/services-prompt-closed", route("close the services prompt", async (_req: Request, res: Response) => {

    const { persisted } = await closeServicesPrompt();

    sendSuccess(res, { persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));
}
