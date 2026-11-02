/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browse.ts: Browse-channels modal endpoint.
 *
 * The browse modal on the Channels tab shows available channels from each service and lets the user add new channels, enable disabled predefineds, switch a
 * channel's active service, or revert a channel away from a service. Every supported operation is dispatched from a single request body so a bulk selection
 * is applied in one request, with the channel and service-selection changes landing as one write.
 */
import type { Express, Request, Response } from "express";
import { LOG, generateChannelKey, sanitizeString } from "../../../../utils/index.ts";
import { UNSAVED_CHANGE_WARNING, readRequestBody, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { getServiceTagForChannel, hasAlternativeService } from "../../../../config/services.ts";
import { isPredefinedChannel, mutateChannels, updatePredefinedChannels, validateChannelUrl } from "../../../../config/userChannels.ts";
import { PREDEFINED_CHANNELS } from "../../../../channels/index.ts";
import type { UserChannel } from "../../../../config/userChannels.ts";
import { buildServiceFilterWarning } from "../http/serviceWarning.ts";
import { route } from "../http/handler.ts";

interface ModifyEntry {

  action?: string;
  canonicalKey?: string;
  channelSelector?: string;
  name?: string;
  serviceSlug?: string;
  stationId?: string;
  url?: string;
}

/**
 * Builds a UserChannel object from a modify-request entry. When canonicalKey is set, the result is a service variant carrying only the binding fields needed
 * to tune the channel via that service (canonicalKey, url, channelSelector). Identity comes from the canonical at resolution time per the architectural
 * principle - variants are pure tuning data. When canonicalKey is absent, the result is a standalone canonical channel that owns its own identity (name,
 * stationId, etc.).
 *
 * Per-affiliate identity (e.g., a local Fox affiliate such as WXXD that needs its own station ID) is modeled as a separate canonical channel rather than as a
 * variant carrying override identity. The browse modal's "add" action (no canonicalKey) is the path for that case; a "switch" or "enable" action to a service
 * other than the canonical's own creates a variant, which inherits identity from its canonical.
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

  if(entry.stationId) {

    channel.stationId = sanitizeString(entry.stationId);
  }

  return channel;
}

/**
 * Registers the /config/channels/modify endpoint on the Express application.
 * @param app - The Express application.
 */
export function registerBrowseRoutes(app: Express): void {

  // POST /config/channels/modify - Apply channel modifications from the browse modal. Every supported action type is handled here: 'add' creates new user
  // channels, 'enable' re-enables a disabled predefined channel and sets its service, 'switch' changes the service selection for an existing channel, and
  // 'remove' reverts a channel to its canonical service (disabling it if no alternative service is available). Channel writes and service selection changes
  // are batched into single saves to avoid redundant file I/O.
  app.post("/config/channels/modify", route("apply changes", async (req: Request, res: Response) => {

    const body = readRequestBody<{ channels?: ModifyEntry[] }>(req, res);

    if(!body) {

      return;
    }

    const entries = body.channels;

    if(!Array.isArray(entries) || (entries.length === 0)) {

      sendValidationError(res, "No channels provided.");

      return;
    }

    const affectedKeys = new Set<string>();
    const keysToDisable = new Set<string>();
    // Per-entry validation failures are collected here so an invalid entry skips itself without aborting the batch, but they are intentionally not surfaced in
    // the response. The envelope reports only what succeeded (the added/switched/removed counts) and falls back to "No changes made." when nothing applied,
    // matching the no-change behavior of the sibling endpoints.
    const errors: string[] = [];
    let added = 0;
    let removed = 0;
    let switched = 0;

    // Process all entries inside a single transactional mutation. Channel changes and service-selection changes go through data.* directly, so that portion of the
    // batch lands as one atomic write - the framework persists exactly what the fn produced. Atomicity covers only the channel and service-selection writes made
    // here; the predefined enable/disable side effects run as one follow-up configuration write after this mutation, so the batch as a whole is not
    // crash-consistent.
    await mutateChannels((data) => {

      const allKeys = new Set(Object.keys(PREDEFINED_CHANNELS)).union(new Set(Object.keys(data.channels)));

      for(const entry of entries) {

        const action = entry.action ?? "add";
        const name = sanitizeString(entry.name?.trim() ?? "");
        const serviceSlug = entry.serviceSlug?.trim() ?? "";

        // Enable re-enables a disabled predefined channel, then falls through to switch logic to set the service selection. Switch points the selection at the
        // channel's entry on the browsed service: the canonical itself when the browsed service is the canonical's own, and otherwise the browsed service's variant,
        // created as a user channel if needed.
        if((action === "switch") || (action === "enable")) {

          const canonicalKey = entry.canonicalKey?.trim() ?? "";

          if(!canonicalKey) {

            errors.push("Entry for '" + name + "' missing canonical key.");

            continue;
          }

          /* Selecting the canonical is stored as no selection, so a switch to the canonical's own service clears the selection and writes no variant. A variant
           * there would duplicate the canonical, and beside a user override whose custom URL shares that service's domain the normalizer would move the selection
           * to that variant and strip the custom URL. The tag is read from the committed service groups, as the remove's decision is: a switch names a
           * channel the committed listing holds, and no earlier entry of the batch rebinds an existing canonical.
           */
          if(getServiceTagForChannel(canonicalKey) === serviceSlug) {

            Reflect.deleteProperty(data.serviceSelections, canonicalKey);
          } else {

            const variantKey = canonicalKey + "-" + serviceSlug;

            // If no variant exists for this service, create one as a user channel. The canonicalKey parameter tells buildUserChannel to produce a variant
            // (service-specific fields only, no identity fields).
            if(!allKeys.has(variantKey)) {

              data.channels[variantKey] = buildUserChannel(entry, name, sanitizeString(entry.url?.trim() ?? ""),
                sanitizeString(entry.channelSelector?.trim() ?? ""), canonicalKey);
              allKeys.add(variantKey);
            }

            // Selecting a variant: store the explicit selection. variantKey is canonicalKey + "-" + serviceSlug, so it's never equal to canonicalKey here.
            data.serviceSelections[canonicalKey] = variantKey;
          }

          switched++;
          affectedKeys.add(canonicalKey);

          continue;
        }

        // Service removal. The selection is cleared, and when the channel then keeps no service other than this one, as hasAlternativeService answers, the
        // predefined channel is disabled or the user channel deleted.
        if(action === "remove") {

          const canonicalKey = entry.canonicalKey?.trim() ?? "";

          if(!canonicalKey) {

            errors.push("Remove entry for '" + name + "' missing canonical key.");

            continue;
          }

          // Clear the selection by deleting it (selecting the canonical default is represented as no entry).
          Reflect.deleteProperty(data.serviceSelections, canonicalKey);

          // hasAlternativeService resolves the channel with no selection stored, the state the deletion above leaves, rather than through the committed module
          // cache, which still holds the just-removed selection and would wrongly disable a multi-service channel. The browse lineup reports the same answer to
          // the client as the channel's alternatives, so the remove does what the modal showed.
          if(!hasAlternativeService(canonicalKey, serviceSlug)) {

            // No alternative service exists. Disable predefined channels or delete user channels.
            if(isPredefinedChannel(canonicalKey)) {

              keysToDisable.add(canonicalKey);
            } else {

              Reflect.deleteProperty(data.channels, canonicalKey);
            }
          }

          removed++;
          affectedKeys.add(canonicalKey);

          continue;
        }

        // Add. Creates a new user channel for channels not yet in the lineup. Under the browse modal's normal-path contract, 'add' entries carry only
        // genuinely new channels (no existing canonical) - channels that match existing canonicals appear as 'switch' state in the modal instead. The
        // canonicalExists check below still defends the server side against a submission that collides with an existing canonical (for example, two entries
        // in the same batch resolving to the same generated key), rather than trusting the client's classification.
        const url = sanitizeString(entry.url?.trim() ?? "");
        const channelSelector = sanitizeString(entry.channelSelector?.trim() ?? "");

        if(!name) {

          errors.push("Channel entry missing name.");

          continue;
        }

        if(!url) {

          errors.push("Channel '" + name + "' missing URL.");

          continue;
        }

        const urlError = validateChannelUrl(url);

        if(urlError) {

          errors.push("Channel '" + name + "': " + urlError);

          continue;
        }

        const baseKey = generateChannelKey(name);

        if(!baseKey) {

          errors.push("Could not generate key for channel '" + name + "'.");

          continue;
        }

        const canonicalExists = allKeys.has(baseKey);
        const key = (canonicalExists && serviceSlug) ? baseKey + "-" + serviceSlug : baseKey;

        // The key already exists - unlike the validation failures above, this is not an error to report. The requested channel (or variant) is already
        // present, so there is simply nothing new to add, and the entry is skipped without an error message.
        if(allKeys.has(key)) {

          continue;
        }

        // When the key differs from baseKey, this is a service variant - pass baseKey as canonicalKey so buildUserChannel produces a variant with only service-
        // specific fields. Standalone channels (key === baseKey) get the full channel object with identity fields.
        const newChannel = buildUserChannel(entry, name, url, channelSelector, (key !== baseKey) ? baseKey : undefined);

        data.channels[key] = newChannel;
        allKeys.add(key);
        added++;

        // Variants are not rendered as separate rows in the channel table (getChannelListing() skips them), so when this add created a variant, the key the
        // UI needs to refresh is the canonical baseKey, not the variant key that was actually written to data.channels.
        affectedKeys.add(canonicalExists ? baseKey : key);
      }
    });

    // Enable the predefined channels that had the "enable" action and disable the ones the batch reverted, in one configuration write after the channel
    // mutation, since that write makes an enabled channel visible in the lineup. A key named in each list ends disabled, and a batch with no key to enable or
    // disable writes nothing.
    const enableKeys = entries
      .filter((e): e is typeof e & { canonicalKey: string } => (e.action === "enable") && Boolean(e.canonicalKey?.trim()))
      .map((e) => e.canonicalKey.trim());

    const { persisted } = await updatePredefinedChannels({ disable: [...keysToDisable], enable: enableKeys });

    for(const disabledKey of keysToDisable) {

      affectedKeys.add(disabledKey);
    }

    const parts: string[] = [];

    if(added > 0) {

      parts.push("Added " + String(added) + " channel" + (added === 1 ? "" : "s") + ".");
    }

    if(switched > 0) {

      parts.push("Switched " + String(switched) + " channel" + (switched === 1 ? "" : "s") + ".");
    }

    if(removed > 0) {

      parts.push("Reverted " + String(removed) + " channel" + (removed === 1 ? "" : "s") + ".");
    }

    // Append the playlist-reload hint only when the batch actually produced changes. "No changes made." needs no reload, and the envelope's playlistHint option
    // is the canonical append path - matches bulk.ts and crud.ts no-change responses which also skip the hint.
    const hasChanges = (added + switched + removed) > 0;

    LOG.info("Browse channels completed: %d added, %d switched, %d removed.", added, switched, removed);

    // Check if the browsed service isn't in the active filter. All channels in a browse batch share the same service - derive the tag from the first add entry.
    const firstAddUrl = (added > 0) ? entries.find((e) => (e.action === "add"))?.url : undefined;
    const serviceWarning = firstAddUrl ? buildServiceFilterWarning(firstAddUrl) : undefined;

    sendSuccess(res, {

      affectedKeys: [...affectedKeys],
      message: hasChanges ? parts.join(" ") : "No changes made.",
      persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING,
      playlistHint: hasChanges,
      serviceWarning
    });
  }));
}
