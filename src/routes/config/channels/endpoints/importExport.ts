/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * importExport.ts: Channel import/export endpoints for JSON and M3U formats.
 *
 * Export produces a JSON snapshot of user channels with deltas resolved to full definitions (backward compatibility for the import validator that requires url), beside
 * the channels' source choices. Import JSON replaces all user channels atomically, and the source choices when the file carries them. Import M3U parses an M3U playlist,
 * validates each entry, and applies a skip/replace conflict policy, its answer carrying the record of its write for an Undo.
 */

import type { Channel, StoredChannelMap } from "../../../../types/index.ts";
import type { ConflictMode, M3uImport, M3uImportBody } from "./importExport.shared.ts";
import type { Express, Request, Response } from "express";
import { LOG, generateChannelKey, isPlainObject, parseM3U, sanitizeString, stringifySorted } from "../../../../utils/index.ts";
import { describeVariantRefusal, validateChannelName, validateChannelProfile, validateChannelUrl,
  validateImportedChannels } from "../../../../config/channels/channelValidation.ts";
import { getDefinedChannelKeys, getUserChannels } from "../../../../config/channels/userChannels.ts";
import { hasProfilesParseError, isKnownProfile } from "../../../../config/profiles/userProfiles.ts";
import { readRequestBody, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { CHANNELS_EXPORT_FILE_NAME } from "./importExport.shared.ts";
import type { UndoableAnswer } from "../../http/envelope.shared.ts";
import type { UntrustedBody } from "../../../../types/common.shared.ts";
import type { UserChannel } from "../../../../config/channels/userChannels.ts";
import { buildChannelTablePatch } from "../table.ts";
import { channelsPrevious } from "../../http/signedRecord.ts";
import { currentProfileName } from "../../../../config/profiles/siteProfiles.ts";
import { getChannelSources } from "../../../../config/services/services.ts";
import { mutateChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { mutateChannelsRecorded } from "../../../../config/channels/store/undo.ts";
import { parseChannelSources } from "../../../../config/channels/store/channelsFile.ts";
import { plural } from "../../../../utils/rules/words.shared.ts";
import { resolveStoredChannel } from "../../../../config/channels/channelResolution.ts";
import { route } from "../http/handler.ts";

/**
 * Registers the import/export endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerImportExportRoutes(app: Express): void {

  // GET /config/channels/export - Export user channels as JSON. Deltas are resolved to full definitions for backward compatibility with the import validator which
  // requires url as a required field. The source choices sit beside them under a name the channel key rule keeps from any channel, and an export with none has no
  // such member, so a file exported before any choice was made reads as it always has. The import refuses a file whole, so a stored variant it would refuse stays out,
  // and unless the profiles file failed to parse, an entry naming a profile it would refuse, one deleted on the Profiles tab, leaves that name out and keeps the rest.
  app.get("/config/channels/export", route("export channels", (_req: Request, res: Response): void => {

    const storedChannels: StoredChannelMap = getUserChannels();
    const resolved: Record<string, Channel> = {};

    for(const [ key, stored ] of Object.entries(storedChannels)) {

      const channel = resolveStoredChannel(key, stored);

      // The profile is read as the import reads it, so a value the import takes or passes over crosses as it stands. Only this copy loses the name, so the running
      // channel keeps it. A profiles file that fails to parse leaves every custom name unknown, so each stays in the file, because a backup taken during that fault must
      // not lose them.
      if(!hasProfilesParseError() && (typeof channel.profile === "string") && validateChannelProfile(sanitizeString(channel.profile), isKnownProfile)) {

        Reflect.deleteProperty(channel, "profile");
      }

      resolved[key] = channel;
    }

    res.setHeader("Content-Type", "application/json");
    res.setHeader("Content-Disposition", "attachment; filename=\"" + CHANNELS_EXPORT_FILE_NAME + "\"");
    const channelSources = getChannelSources();
    const importable = Object.fromEntries(Object.entries(resolved).filter(([ key, { canonicalKey } ]) => (canonicalKey === undefined) ||
      !describeVariantRefusal(key, canonicalKey, resolved)));

    res.send(stringifySorted((Object.keys(channelSources).length > 0) ? { ...importable, channelSources } : importable) + "\n");
  }));

  // POST /config/channels/import - Import channels from JSON, replacing all existing user channels, and the source choices when the file carries them.
  app.post("/config/channels/import", route("import channels", async (req: Request, res: Response) => {

    const rawData = readRequestBody<Record<string, unknown>>(req, res);

    if(!rawData) {

      return;
    }

    // The source choices are no channel, so they come apart from the channels before the validator reads them. A file carrying a choices member that is not an object
    // is refused, because reading it as no choices would clear every order the store holds.
    const { channelSources: rawSources, ...rawChannels } = rawData;

    if((rawSources !== undefined) && !isPlainObject(rawSources)) {

      sendValidationError(res, "A channels file's channelSources must be a JSON object.");

      return;
    }

    const importedSources = (rawSources === undefined) ? undefined : parseChannelSources(rawSources);

    // A file exported under the former builtin profile names still imports: each channel's profile takes the current name of the builtin a former name names
    // before the validator reads it.
    for(const channel of Object.values(rawChannels)) {

      if(isPlainObject(channel) && (typeof channel["profile"] === "string")) {

        channel["profile"] = currentProfileName(channel["profile"]);
      }
    }

    // A channel may name any profile that exists: a builtin from any source through the single lookup, or one of the user's own. Profile existence questions go
    // through that lookup rather than the UI profile catalog, which omits the provider profiles a channel may legitimately reference.
    const validationResult = validateImportedChannels(rawChannels, isKnownProfile);

    if(!validationResult.valid) {

      sendValidationError(res, "A channels file imports only when every channel in it is valid.\n" + validationResult.errors.join("\n"));

      return;
    }

    // The validator refuses every entry it cannot import, a wrong file's among them, so a valid result with no channels is an empty object. The import replaces
    // every user channel, so such a file is refused before anything is removed, unless it carries source choices: an install whose orders are all on catalog channels
    // exports exactly that.
    const channelCount = Object.keys(validationResult.channels).length;

    if((channelCount === 0) && (Object.keys(importedSources ?? {}).length === 0)) {

      sendValidationError(res, "This file holds no channels.");

      return;
    }

    // Capture the keys that have a row before the replacement. A channel the imported file drops is by construction absent from the post-import listing, so the
    // union below is what lets the patch builder resolve it to a remove action...a key it cannot find in the current listing is a row that has to go.
    const previousKeys = getDefinedChannelKeys();

    // Replace the channels map outright. Reassigning preserves the surrounding metadata fields (migrationsApplied, schemaVersion, tagRegistry); the framework's
    // post-mutate normalize step requires data.channels to remain defined. The choices are replaced when the file carries them and kept otherwise, so an export from
    // before they existed clears no order, and the same write drops a kept choice whose channel the replacement removed.
    await mutateChannels((data) => {

      data.channels = { ...validationResult.channels };

      if(importedSources) {

        data.channelSources = importedSources;
      }
    });

    // A bulk JSON import replaces every user channel, so the patch covers both key sets: the rows that stood before the replacement and the listing after it.
    const allKeys = Array.from(previousKeys.union(getDefinedChannelKeys()));

    const orderCount = Object.keys(importedSources ?? {}).length;
    const message = "Imported " + plural(channelCount, "channel") + ((orderCount > 0) ? " and the source orders of " + plural(orderCount, "channel") + "." :
      " successfully.");

    sendSuccess(res, { affectedKeys: allKeys, message });
  }));

  // POST /config/channels/import-m3u - Import channels from an M3U playlist file. The answer carries the signed record of what the import wrote, which the page
  // posts back to the channel restore for an Undo that takes each added channel away and returns each channel the import wrote over to how it stood.
  app.post("/config/channels/import-m3u", route("import channels", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<M3uImportBody>>(req, res);

    if(!body) {

      return;
    }

    const content = body.content;
    const conflictMode: ConflictMode = (body.conflictMode === "replace") ? "replace" : "skip";

    if(!content || (typeof content !== "string") || (content.trim() === "")) {

      sendValidationError(res, "No M3U content provided.");

      return;
    }

    if((body.conflictMode !== undefined) && (body.conflictMode !== "skip") && (body.conflictMode !== "replace")) {

      sendValidationError(res, "Invalid conflict mode. Must be 'skip' or 'replace'.");

      return;
    }

    const parseResult = parseM3U(content);

    if(parseResult.channels.length === 0) {

      sendValidationError(res, [ "An M3U file must hold at least one channel PrismCast can read.", ...parseResult.errors ].join("\n"));

      return;
    }

    const affectedKeys: string[] = [];
    const conflicts: string[] = [];
    const importErrors: string[] = [];
    const seenKeys = new Set<string>();
    let imported = 0;
    let replaced = 0;
    let skipped = 0;

    // Pre-validate and sanitize each parsed channel before entering the mutation. This keeps pure validation outside the serialized write lock.
    const validEntries: { channel: UserChannel; key: string }[] = [];

    for(const m3uChannel of parseResult.channels) {

      m3uChannel.name = sanitizeString(m3uChannel.name);
      m3uChannel.url = sanitizeString(m3uChannel.url);
      m3uChannel.stationId &&= sanitizeString(m3uChannel.stationId);

      const key = generateChannelKey(m3uChannel.name);

      if(!key || (key.length === 0)) {

        importErrors.push("Channel '" + m3uChannel.name + "': PrismCast could not make a channel key from its name.");

        continue;
      }

      // Skip duplicate keys within the same M3U file (first occurrence wins).
      if(seenKeys.has(key)) {

        continue;
      }

      seenKeys.add(key);

      const urlError = validateChannelUrl(m3uChannel.url);

      if(urlError) {

        importErrors.push("Channel '" + m3uChannel.name + "': " + urlError);

        continue;
      }

      const nameError = validateChannelName(m3uChannel.name);

      if(nameError) {

        importErrors.push("Channel '" + m3uChannel.name + "': " + nameError);

        continue;
      }

      const channel: UserChannel = {

        name: m3uChannel.name,
        url: m3uChannel.url
      };

      if(m3uChannel.stationId) {

        channel.stationId = m3uChannel.stationId;
      }

      validEntries.push({ channel, key });
    }

    // Apply the validated entries inside the transactional mutation. Conflict detection happens against the current stored channels.
    const record = await mutateChannelsRecorded((data) => {

      for(const { channel, key } of validEntries) {

        if(Object.hasOwn(data.channels, key)) {

          conflicts.push(key);

          if(conflictMode === "skip") {

            skipped++;

            continue;
          }

          // Replace mode - count as replaced instead of imported.
          replaced++;
        } else {

          imported++;
        }

        data.channels[key] = channel;
        affectedKeys.push(key);
      }
    });

    LOG.info("M3U import completed: %d imported, %d replaced, %d skipped.", imported, replaced, skipped);

    const patch = ((imported > 0) || (replaced > 0)) ? buildChannelTablePatch(affectedKeys) : undefined;

    sendSuccess(res, {

      data: { conflicts, errors: [ ...parseResult.errors, ...importErrors ], imported, replaced, skipped, ...channelsPrevious(record) } satisfies
        M3uImport & UndoableAnswer,
      patch
    });
  }));
}
