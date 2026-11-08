/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browse.ts: Browse-channels modal endpoint.
 *
 * The browse modal on the Channels tab shows available channels from each service and lets the user add new channels, enable disabled predefineds, let a channel
 * use a service, or turn a service off for a channel. Every supported operation is dispatched from a single request body so a bulk selection is applied in one
 * request, with the channel and source-choice changes landing as one write.
 */
import type { Express, Request, Response } from "express";
import { LOG, generateChannelKey, isPlainObject, ownEntry, readTextField, sanitizeString } from "../../../../utils/index.ts";
import { UNSAVED_CHANGE_WARNING, readRequestBody, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { dropSourceNames, enablePredefinedChannels, isHeldChannel, isPredefinedChannel, mutateChannels, removeUserChannel, validateChannelKey,
  validateChannelUrl } from "../../../../config/userChannels.ts";
import { findServiceEntries, findServiceEntry, getResolvedChannel, hasAlternativeService, resolveServiceTag } from "../../../../config/services.ts";
import { PREDEFINED_CHANNELS } from "../../../../channels/index.ts";
import type { ResolvedChannel } from "../../../../types/index.ts";
import type { UserChannel } from "../../../../config/userChannels.ts";
import { buildServiceOrderWarning } from "../http/serviceWarning.ts";
import { route } from "../http/handler.ts";

// The actions a browse batch entry carries. An entry with no action is an add.
const MODIFY_ACTIONS = [ "add", "enable", "remove", "switch" ] as const;

// One entry of a browse batch as the client's JSON carries it. Each field reads as unknown: the route reads each text field through readTextField and compares the
// action as sent.
interface ModifyEntry {

  action?: unknown;
  canonicalKey?: unknown;
  channelSelector?: unknown;
  name?: unknown;
  serviceSlug?: unknown;
  stationId?: unknown;
  url?: unknown;
}

/**
 * Answers the sentence a browse entry skips with when its URL cannot tune a channel, or undefined when it can. Every entry that stores its URL as a channel's
 * tuning - an add, and the service variant a switch or an enable creates - skips on this answer.
 * @param name - The entry's sanitized name, which the sentence names.
 * @param url - The entry's sanitized URL.
 * @returns The skip sentence, or undefined when the URL is usable.
 */
function describeUnusableUrl(name: string, url: string): string | undefined {

  if(!url) {

    return "Channel '" + name + "' missing URL.";
  }

  const urlError = validateChannelUrl(url);

  return urlError ? ("Channel '" + name + "': " + urlError) : undefined;
}

/**
 * Builds a UserChannel object from a modify-request entry. When canonicalKey is set, the result is a service variant carrying only the binding fields needed
 * to tune the channel via that service (canonicalKey, url, channelSelector). Identity comes from the canonical at resolution time per the architectural
 * principle - variants are pure tuning data. When canonicalKey is absent, the result is a standalone canonical channel that owns its own identity (name,
 * stationId, etc.).
 *
 * Per-affiliate identity (e.g., a local Fox affiliate such as WXXD that needs its own station ID) is modeled as a separate canonical channel rather than as a
 * variant carrying override identity. The browse modal's "add" action (no canonicalKey) is the path for that case; a "switch" or "enable" action on a service
 * the channel holds no entry on creates a variant, which inherits identity from its canonical.
 * @param entry - The raw entry fields as submitted by the browse modal.
 * @param name - The sanitized display name (used for standalone canonicals only; variants inherit the name from the canonical).
 * @param url - The sanitized URL.
 * @param selector - The sanitized channelSelector.
 * @param canonicalKey - The canonical channel key when this is a service variant, otherwise undefined.
 * @returns The constructed UserChannel with only the relevant fields populated.
 */
function buildUserChannel(entry: ModifyEntry, name: string, url: string, selector: string, canonicalKey?: string): UserChannel {

  if(canonicalKey) {

    // Service variant: binding fields only. stationId from the modify entry (often supplied by service-side discovery) is intentionally ignored - identity is
    // canonical-only per the architectural principle. If a user wants per-affiliate identity, they create the affiliate as a separate canonical via the "add"
    // action of the browse modal.
    return {

      canonicalKey,
      channelSelector: selector || undefined,
      url
    };
  }

  // Standalone canonical: carries its own identity. stationId from the modify entry is preserved here because the standalone is the identity authority for
  // this channel.
  const channel: UserChannel = {

    channelSelector: selector || undefined,
    name,
    url
  };

  // The station ID is read through readTextField, so a value that is not a string leaves the standalone without one.
  const stationId = sanitizeString(readTextField(entry.stationId));

  if(stationId) {

    channel.stationId = stationId;
  }

  return channel;
}

/**
 * Registers the /config/channels/modify endpoint on the Express application.
 * @param app - The Express application.
 */
export function registerBrowseRoutes(app: Express): void {

  // POST /config/channels/modify - Apply channel modifications from the browse modal. Every supported action type is handled here: 'add' creates new user
  // channels, 'enable' re-enables a disabled predefined channel and lets it use the service, 'switch' lets an existing channel use the service, and 'remove' turns
  // the service off for the channel. Channel writes and source choices are batched into single saves to avoid redundant file I/O.
  app.post("/config/channels/modify", route("apply the changes", async (req: Request, res: Response) => {

    const body = readRequestBody<{ channels?: unknown }>(req, res);

    if(!body) {

      return;
    }

    const entries = body.channels;

    if(!Array.isArray(entries) || (entries.length === 0)) {

      sendValidationError(res, "No channels provided.");

      return;
    }

    // The loop reads each entry's fields, so an entry that is not an object refuses the whole batch before the write, as a body that is not an object does.
    if(!entries.every((entry): entry is ModifyEntry => isPlainObject(entry))) {

      sendValidationError(res, "Each channel entry must be a JSON object.");

      return;
    }

    const affectedKeys = new Set<string>();
    const keysToEnable: string[] = [];
    // Per-entry validation failures are collected here so an invalid entry skips itself without aborting the batch, but they are intentionally not surfaced in
    // the response. The envelope reports only what succeeded, one count per kind of change, and falls back to "No changes made." when nothing applied, matching the
    // no-change behavior of the sibling endpoints.
    const errors: string[] = [];
    let added = 0;
    let deleted = 0;
    let switched = 0;
    let turnedOff = 0;

    // The first source the batch lets a channel use, which the warning reads once the write has landed. Every entry of a browse batch shares one service, so one source
    // answers for the batch. A switch that changes nothing counts too...the channel still will not tune this service while the list leaves it out, so the user hears it.
    let warningChannel: Pick<ResolvedChannel, "profile" | "url"> | undefined;

    // The channels the loop adds, by key. The service groups hold only what is committed, so a later add of a key this batch added reads the draft entry here.
    const addedChannels = new Map<string, UserChannel>();

    // Process all entries inside a single transactional mutation. Channel changes and source-choice changes go through data.* directly, so that portion of the
    // batch lands as one atomic write - the framework persists exactly what the fn produced. Atomicity covers only the channel and source-choice writes made
    // here; the predefined enable runs as one follow-up configuration write after this mutation, so the batch as a whole is not crash-consistent.
    await mutateChannels((data) => {

      const allKeys = new Set(Object.keys(PREDEFINED_CHANNELS)).union(new Set(Object.keys(data.channels)));

      for(const entry of entries) {

        /* Each text field is read through readTextField, so a value that is not a string reads as empty. Every field an action needs is checked before the
         * entry writes - an add's name and URL, the canonical key and the service of a switch, an enable or a remove, and the URL of a variant a switch or an
         * enable creates - so an empty one skips the entry. The action is compared as sent, and one the batch does not know skips the entry rather than reading
         * as an add.
         */
        const action = entry.action ?? "add";
        const name = sanitizeString(readTextField(entry.name));
        const serviceSlug = readTextField(entry.serviceSlug);
        const canonicalKey = readTextField(entry.canonicalKey);
        const url = sanitizeString(readTextField(entry.url));
        const channelSelector = sanitizeString(readTextField(entry.channelSelector));

        if(!MODIFY_ACTIONS.some((known) => (known === action))) {

          errors.push("Entry for '" + name + "' has an unknown action.");

          continue;
        }

        // Enable re-enables a disabled predefined channel, then falls through to switch logic. A switch means the channel may use the browsed service: the entries
        // it holds there come back on, and a channel holding none gets the browsed service's variant, created as a user channel. Neither ranks a source, because
        // the channel's place in the order is the user's to set.
        if((action === "switch") || (action === "enable")) {

          if(!canonicalKey) {

            errors.push("Entry for '" + name + "' missing canonical key.");

            continue;
          }

          // A switch or an enable acts on a channel the listing holds, so a canonical key neither the catalog nor the store holds as its own entry skips the
          // entry before it can write a variant or a choice.
          if(!isHeldChannel(canonicalKey, data.channels)) {

            errors.push("Entry for '" + name + "' must name a channel in the channel list.");

            continue;
          }

          // The check is of the browsed service, so an entry naming no service skips before it can write a variant or a choice.
          if(!serviceSlug) {

            errors.push("Entry for '" + name + "' missing service.");

            continue;
          }

          /* A channel holding entries on the service gets them back on and writes no variant. A variant there would repeat a source, and beside a user override whose
           * custom URL shares that service's domain the normalizer would move the binding to that variant and strip the custom URL. The entries are read from the
           * committed service groups, as the remove's are: a switch names a channel the committed listing holds, and no earlier entry of the batch rebinds an existing
           * canonical.
           */
          const heldEntries = findServiceEntries(canonicalKey, serviceSlug);
          const [firstHeld] = heldEntries;
          let changed = false;

          if(firstHeld !== undefined) {

            warningChannel ??= getResolvedChannel(firstHeld);

            const choice = ownEntry(data.channelSources, canonicalKey);

            if(choice?.off?.some((key) => heldEntries.includes(key))) {

              const { off, ...rest } = choice;
              const stillOff = off.filter((key) => !heldEntries.includes(key));

              data.channelSources[canonicalKey] = (stillOff.length > 0) ? { ...rest, off: stillOff } : rest;
              changed = true;
            }
          } else {

            const variantKey = canonicalKey + "-" + serviceSlug;

            // Every key browse composes meets the channel key rule, so a held canonical key or a service slug outside that rule skips the entry before it can
            // store a key no other route creates.
            if(validateChannelKey(variantKey, false)) {

              errors.push("Could not generate key for channel '" + name + "'.");

              continue;
            }

            // If no variant exists for this service, create one as a user channel. The canonicalKey parameter tells buildUserChannel to produce a variant
            // (service-specific fields only, no identity fields). The variant is the channel's tuning on the service, so an entry whose URL cannot tune skips
            // before it stores the variant. A composed key already sitting on another service writes nothing, so it needs no URL. A name the choice still holds for
            // the key, which an import that removed the variant leaves until a boot, goes with the creation, so the variant comes back on and unranked.
            if(!allKeys.has(variantKey)) {

              const urlRefusal = describeUnusableUrl(name, url);

              if(urlRefusal) {

                errors.push(urlRefusal);

                continue;
              }

              const variant = buildUserChannel(entry, name, url, channelSelector, canonicalKey);

              data.channels[variantKey] = variant;
              warningChannel ??= variant;
              allKeys.add(variantKey);
              dropSourceNames(data, canonicalKey, [variantKey]);
              changed = true;
            }
          }

          // A switch that changes nothing skips as a remove holding nothing does, so its entry counts nothing. An enable still counts, because it re-enables the channel.
          if(!changed && (action === "switch")) {

            errors.push("Switch entry for '" + name + "' changes nothing on the service.");

            continue;
          }

          // The predefined enable runs after this mutation, so it takes exactly the enable entries the loop applied, and they are what the answer counts as enabled.
          if(action === "enable") {

            keysToEnable.push(canonicalKey);
          } else {

            switched++;
          }

          affectedKeys.add(canonicalKey);

          continue;
        }

        // Service removal. Every entry the channel holds on the service goes off for that channel, deleting nothing and leaving its enable switch alone, so a check
        // brings them back. A channel the user added on only this service has nothing else to tune, so it goes instead.
        if(action === "remove") {

          if(!canonicalKey) {

            errors.push("Remove entry for '" + name + "' missing canonical key.");

            continue;
          }

          // A remove acts on a channel the listing holds, so a canonical key neither the catalog nor the store holds as its own entry skips the entry.
          if(!isHeldChannel(canonicalKey, data.channels)) {

            errors.push("Remove entry for '" + name + "' must name a channel in the channel list.");

            continue;
          }

          // A remove turns the browsed service off, so an entry naming no service skips before it can write a choice or delete a channel.
          if(!serviceSlug) {

            errors.push("Remove entry for '" + name + "' missing service.");

            continue;
          }

          const onService = findServiceEntries(canonicalKey, serviceSlug);

          // A channel holding nothing on the service has nothing to turn off, so a modal older than the channel's last edit changes nothing and counts nothing.
          if(onService.length === 0) {

            errors.push("Remove entry for '" + name + "' names a service the channel holds nothing on.");

            continue;
          }

          // hasAlternativeService reads the channel's entries rather than its choice, and the browse lineup reports the same answer to the client as the channel's
          // alternatives, so the remove does what the modal showed.
          if(!isPredefinedChannel(canonicalKey) && !hasAlternativeService(canonicalKey, serviceSlug)) {

            removeUserChannel(data.channels, canonicalKey);
            deleted++;
          } else {

            const choice = ownEntry(data.channelSources, canonicalKey) ?? {};

            data.channelSources[canonicalKey] = { ...choice, off: [...new Set([ ...(choice.off ?? []), ...onService ])] };
            turnedOff++;
          }

          affectedKeys.add(canonicalKey);

          continue;
        }

        // Add. Creates a new user channel for channels not yet in the lineup. Under the browse modal's normal-path contract, 'add' entries carry only
        // genuinely new channels (no existing canonical) - channels that match existing canonicals appear as 'switch' state in the modal instead. The
        // canonicalExists check below still defends the server side against a submission that collides with an existing canonical (for example, two entries
        // in the same batch resolving to the same generated key), rather than trusting the client's classification.
        if(!name) {

          errors.push("Channel entry missing name.");

          continue;
        }

        const urlRefusal = describeUnusableUrl(name, url);

        if(urlRefusal) {

          errors.push(urlRefusal);

          continue;
        }

        const baseKey = generateChannelKey(name);

        if(!baseKey) {

          errors.push("Could not generate key for channel '" + name + "'.");

          continue;
        }

        const canonicalExists = allKeys.has(baseKey);
        const key = (canonicalExists && serviceSlug) ? baseKey + "-" + serviceSlug : baseKey;

        // Every key browse composes meets the channel key rule, so a service slug outside that rule skips the entry before it can store a key no other route
        // creates.
        if(validateChannelKey(key, false)) {

          errors.push("Could not generate key for channel '" + name + "'.");

          continue;
        }

        // The key already exists - unlike the validation failures above, this is not an error to report. The requested channel (or variant) is already
        // present, so there is simply nothing new to add, and the entry is skipped without an error message.
        if(allKeys.has(key)) {

          continue;
        }

        // The channel already holds the service, which is the same nothing-new case as the key collision above: an add answers by the channel's entries on the service
        // and never by the key it would compose, so a canonical on the service, or a variant on it under another key, skips the entry without an error message.
        if(canonicalExists) {

          const draftEntry = addedChannels.get(baseKey);
          const holdsService = draftEntry ? (resolveServiceTag(draftEntry) === serviceSlug) : (findServiceEntry(baseKey, serviceSlug) !== undefined);

          if(holdsService) {

            continue;
          }
        }

        // When the key differs from baseKey, this is a service variant - pass baseKey as canonicalKey so buildUserChannel produces a variant with only service-
        // specific fields. Standalone channels (key === baseKey) get the full channel object with identity fields.
        const newChannel = buildUserChannel(entry, name, url, channelSelector, (key !== baseKey) ? baseKey : undefined);

        data.channels[key] = newChannel;
        allKeys.add(key);
        addedChannels.set(key, newChannel);
        added++;
        warningChannel ??= newChannel;

        // A name the choice still holds for a variant this creates goes with the creation, as it does on a switch, so the variant comes back on and unranked.
        if(key !== baseKey) {

          dropSourceNames(data, baseKey, [key]);
        }

        // Variants are not rendered as separate rows in the channel table (getChannelListing() skips them), so when this add created a variant, the key the
        // UI needs to refresh is the canonical baseKey, not the variant key that was actually written to data.channels.
        affectedKeys.add(canonicalExists ? baseKey : key);
      }
    });

    // Enable the predefined channels whose "enable" entries applied, in one configuration write after the channel mutation, since that write makes an enabled channel
    // visible in the lineup. A batch with no key to enable writes nothing.
    const { persisted } = await enablePredefinedChannels(keysToEnable);

    const enabled = keysToEnable.length;
    const channelCount = (count: number): string => String(count) + " channel" + ((count === 1) ? "" : "s") + ".";
    const parts: string[] = [];

    if(added > 0) {

      parts.push("Added " + channelCount(added));
    }

    if(switched > 0) {

      parts.push("Added this service as a source for " + channelCount(switched));
    }

    if(enabled > 0) {

      parts.push("Enabled " + channelCount(enabled));
    }

    if(turnedOff > 0) {

      parts.push("Turned this service off for " + channelCount(turnedOff));
    }

    if(deleted > 0) {

      parts.push("Deleted " + channelCount(deleted));
    }

    // Append the playlist-reload hint only when the batch actually produced changes. "No changes made." needs no reload, and the envelope's playlistHint option
    // is the canonical append path - matches bulk.ts and crud.ts no-change responses which also skip the hint.
    const hasChanges = (added + deleted + enabled + switched + turnedOff) > 0;

    LOG.info("Browse channels completed: %d added, %d added as a source, %d enabled, %d turned off, %d deleted.", added, switched, enabled, turnedOff, deleted);

    // The warning is once per batch, and only a source the batch lets a channel use reads it, so a batch that only turns the service off stays quiet.
    const serviceWarning = warningChannel ? buildServiceOrderWarning(warningChannel) : undefined;

    sendSuccess(res, {

      affectedKeys: [...affectedKeys],
      message: hasChanges ? parts.join(" ") : "No changes made.",
      persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING,
      playlistHint: hasChanges,
      serviceWarning
    });
  }));
}
