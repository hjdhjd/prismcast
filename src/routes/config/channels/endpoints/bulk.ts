/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * bulk.ts: Cross-channel bulk operations on the currently visible channel set.
 *
 * These endpoints operate on "visible" channels - entries that are both enabled and available under the current service list. They reuse the same listing
 * snapshot semantics so a bulk action targets exactly what the user sees in the table. Each answer that wrote carries the record of its write in previous, which
 * the page posts back to the channel restore route for an Undo.
 */

import type { AutoNumberBody, BulkTagBody, HdhrBulkBody } from "./bulk.shared.ts";
import type { Express, Request, Response } from "express";
import { LOG, readTextField } from "../../../../utils/index.ts";
import { UNKNOWN_SORT_FIELD_MESSAGE, isChannelSortField, sortChannels } from "../../../../config/channels/channelSort.ts";
import { applyChannelDelta, getEffectiveHdhrEnabled, getVisibleChannels, isVisibleChannel } from "../../../../config/channels/userChannels.ts";
import { isInVocabulary, transformChannelTags } from "../../../../config/channels/tagRegistry.ts";
import { readRequestBody, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { DEFAULTS } from "../../../../config/settings/userConfig.ts";
import type { UntrustedBody } from "../../../../types/common.shared.ts";
import { channelsPrevious } from "../../http/signedRecord.ts";
import { mutateChannelsRecorded } from "../../../../config/channels/store/undo.ts";
import { route } from "../http/handler.ts";
import { tagsMatch } from "../../../../config/channels/tags.ts";

/**
 * Registers the bulk channel-operation endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerBulkRoutes(app: Express): void {

  // POST /config/channels/auto-number - Assign sequential channel numbers to visible channels in the current sort order, or clear all channel numbers when
  // start is 0. Overwrites existing channel numbers for affected channels.
  app.post("/config/channels/auto-number", route("auto-number channels", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<AutoNumberBody>>(req, res);

    if(!body) {

      return;
    }

    const start = (typeof body.start === "number") ? body.start : 1;
    const clearMode = (start === 0);
    const sortField = body.sortField ?? DEFAULTS.channels.channelSortField;
    const sortDir = (body.sortDirection === "desc") ? "desc" : "asc";

    if(!clearMode && ((start < 1) || (start > 99999))) {

      sendValidationError(res, "Starting number must be between 1 and 99999.");

      return;
    }

    if(!isChannelSortField(sortField)) {

      sendValidationError(res, UNKNOWN_SORT_FIELD_MESSAGE);

      return;
    }

    const affectedKeys: string[] = [];

    const record = await mutateChannelsRecorded((data) => {

      // A write that depends on current state decides inside the write's callback, so the listing it reads holds every write queued ahead of this one.
      const listing = sortChannels(getVisibleChannels(), { direction: sortDir, field: sortField, read: (entry) => entry });

      // Bulk channelNumber operations target canonical entries: channelNumber is identity (canonical-only by architectural principle), and getVisibleChannels
      // filters out variants so listing entries are always canonical keys. applyChannelDelta merges the partial delta with any existing stored entry, handling
      // both the "no entry exists yet" and "entry exists with prior overrides" cases without per-call casts.
      if(clearMode) {

        // Clear channel numbers from all visible channels. Null signals "clear this field" - the normalizer handles the storage conventions.
        for(const entry of listing) {

          data.channels[entry.key] = applyChannelDelta(data.channels[entry.key], { channelNumber: null });
          affectedKeys.push(entry.key);
        }

        return;
      }

      // Assign sequential numbers starting from the requested start value. Cap at 99999 to match the validation range.
      for(const [ i, entry ] of listing.entries()) {

        const num = start + i;

        if(num > 99999) {

          break;
        }

        data.channels[entry.key] = applyChannelDelta(data.channels[entry.key], { channelNumber: num });
        affectedKeys.push(entry.key);
      }
    });

    const action = clearMode ? "Cleared" : "Numbered";

    LOG.info("%s channel numbers for %d channels.", action, affectedKeys.length);

    const message = clearMode ?
      ("Cleared channel numbers from " + String(affectedKeys.length) + " channels.") :
      ("Numbered " + String(affectedKeys.length) + " channels.");

    // The hint is included only when channels actually changed: with an empty visible listing the message reports zero channels and nothing playlist-visible happened.
    sendSuccess(res, { affectedKeys, data: { ...channelsPrevious(record) }, message, playlistHint: affectedKeys.length > 0 });
  }));

  // POST /config/channels/hdhr-bulk - Toggle HDHomeRun lineup inclusion for all visible channels. The requested state is required, as the predefined bulk
  // toggle requires its own, because a missing one read as false would drop every visible channel from the lineup.
  app.post("/config/channels/hdhr-bulk", route("toggle HDHR settings", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<HdhrBulkBody>>(req, res);

    if(!body) {

      return;
    }

    const enable = body.enable;

    if(typeof enable !== "boolean") {

      sendValidationError(res, "Enabled state (true/false) is required.");

      return;
    }

    const affectedKeys: string[] = [];

    const record = await mutateChannelsRecorded((data) => {

      // A write that depends on current state decides inside the write's callback, so the channels it changes are read after every write queued ahead of this
      // one. Same canonical-only narrowing as the channel-number bulk endpoint: hdhrEnabled is identity (canonical-only), and getVisibleChannels filters out
      // variants so listing keys are always canonical. applyChannelDelta handles the merge with any existing stored entry.
      for(const entry of getVisibleChannels()) {

        if(getEffectiveHdhrEnabled(entry.channel) === enable) {

          continue;
        }

        data.channels[entry.key] = applyChannelDelta(data.channels[entry.key], { hdhrEnabled: enable ? null : false });
        affectedKeys.push(entry.key);
      }
    });

    if(affectedKeys.length === 0) {

      sendSuccess(res, { message: "No changes needed." });

      return;
    }

    const action = enable ? "included in" : "excluded from";

    LOG.info("Bulk HDHR toggle: %d channels %s HDHR lineup.", affectedKeys.length, action);

    const message = String(affectedKeys.length) + " channel(s) " + action + " the HDHomeRun lineup.";

    sendSuccess(res, { affectedKeys, data: { ...channelsPrevious(record) }, message });
  }));

  // POST /config/channels/bulk-tags - Add or remove a tag on all enabled, service-available channels. Reuses the same visibility filter as the other bulk actions.
  // transformChannelTags handles loading, delta normalization, and persistence. Returns a channel table patch for affected rows plus the tag UI bundle so the
  // filter dropdown and tag manager modal stay in sync.
  app.post("/config/channels/bulk-tags", route("update tags", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<BulkTagBody>>(req, res);

    if(!body) {

      return;
    }

    const action = body.action;
    const tag = readTextField(body.tag);

    if((action !== "add") && (action !== "remove")) {

      sendValidationError(res, "Action must be 'add' or 'remove'.");

      return;
    }

    if(!tag) {

      sendValidationError(res, "Tag is required.");

      return;
    }

    if(!isInVocabulary(tag)) {

      sendValidationError(res, "The tag must be one of the tags in the tag manager.");

      return;
    }

    // Use tagsMatch for case-insensitive membership so submitting "News" doesn't duplicate an existing "news" entry and removing "News" also clears a "news" entry.
    // Tag identity is case-insensitive throughout the system (per tagsMatch); mutation paths must honor that.
    const { affectedKeys, record } = await transformChannelTags(
      isVisibleChannel,
      (tags) => (action === "add") ?
        (tags.some((t) => tagsMatch(t, tag)) ? tags : [ ...tags, tag ]) :
        tags.filter((t) => !tagsMatch(t, tag))
    );

    if(affectedKeys.length === 0) {

      sendSuccess(res, { message: "No changes needed." });

      return;
    }

    const verb = (action === "add") ? "added to" : "removed from";

    LOG.info("Bulk tag %s: %s on %d channels.", action, tag, affectedKeys.length);

    const message = "Tag '" + tag + "' " + verb + " " + String(affectedKeys.length) + " channel(s).";

    // Include the full tag UI bundle so the filter dropdown and tag manager modal stay in sync. Tags render in the playlist as group-title and tvc-guide-tags, so
    // the reload hint is carried on the message; the early return above means this path is reached only with a non-empty affected set.
    sendSuccess(res, { affectedKeys, data: { ...channelsPrevious(record) }, message, playlistHint: true, tags: true });
  }));
}
