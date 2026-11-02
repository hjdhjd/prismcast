/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.ts: Service selection, service filter, and cross-channel service bulk endpoints.
 *
 * Service selection controls which variant of a multi-service channel is used at stream time (e.g., Hulu vs ESPN.com for ESPN). The filter restricts which
 * service tags participate in the playlist and table. Bulk assign/restore operate on all channels at once for fast switching across a provider.
 */
import type { Express, Request, Response } from "express";
import { UNSAVED_CHANGE_WARNING, readRequestBody, readTextField, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { getAllServiceTags, getCanonicalKey, getChannelServiceLabel, getEnabledServices, getResolvedChannel, getServiceGroup, getServiceSelection,
  getServiceTagForChannel, hasPredefinedSuffix, mutateEnabledServices } from "../../../../config/services.ts";
import { getChannelListing, mutateServiceSelections, setServiceSelection } from "../../../../config/userChannels.ts";
import { LOG } from "../../../../utils/index.ts";
import type { Nullable } from "../../../../types/index.ts";
import { buildChannelTableState } from "../table.ts";
import { route } from "../http/handler.ts";

// The sentence the service filter endpoint refuses a service with when it is neither one PrismCast offers nor one the saved filter already names.
export const UNKNOWN_SERVICE_MESSAGE = "Each enabled service must be one PrismCast offers.";

/**
 * Registers the service-selection, service-filter, and bulk service-assignment endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerServiceRoutes(app: Express): void {

  // PUT /config/channels/:key/service - Update service selection for a multi-service channel.
  app.put("/config/channels/:key/service", route("update service", async (req: Request, res: Response) => {

    const body = readRequestBody<{ service?: string }>(req, res);

    if(!body) {

      return;
    }

    const params = req.params as { key?: string };
    const channelKey = params.key?.trim();
    const serviceKey = readTextField(body.service);

    if(!channelKey) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    if(!serviceKey) {

      sendValidationError(res, "Service key is required.");

      return;
    }

    // Canonicalize the channel key so selections are stored under the canonical, not variant keys.
    const canonicalKey = getCanonicalKey(channelKey);
    const serviceGroup = getServiceGroup(canonicalKey);

    if(!serviceGroup) {

      sendValidationError(res, "Only a channel offered by more than one service has a service to choose.");

      return;
    }

    const validServiceKeys = serviceGroup.variants.map((v) => v.key);

    if(!validServiceKeys.includes(serviceKey)) {

      sendValidationError(res, "The service must be one of the channel's services.");

      return;
    }

    await setServiceSelection(canonicalKey, serviceKey);

    const canonicalChannel = getResolvedChannel(canonicalKey);
    const variantChannel = getResolvedChannel(serviceKey);
    const channelName = canonicalChannel?.name ?? canonicalKey;
    const serviceLabel = variantChannel ? getChannelServiceLabel(variantChannel) : serviceKey;

    LOG.info("Service for %s changed to %s.", channelName, serviceLabel);

    sendSuccess(res, { affectedKeys: [canonicalKey] });
  }));

  // POST /config/service-filter - Update the service filter (enabled service tags). Empty array means no filter (all services visible).
  app.post("/config/service-filter", route("update service filter", async (req: Request, res: Response) => {

    const body = readRequestBody<{ enabledServices?: string[] }>(req, res);

    if(!body) {

      return;
    }

    const tags = body.enabledServices;

    if(!Array.isArray(tags)) {

      sendValidationError(res, "enabledServices must be an array.");

      return;
    }

    // Validate all tags are known. Tags already in enabledServices are accepted even if no current channel or profile produces them - this allows stale tags to be
    // removed via the UI without blocking the request.
    const knownTags = new Set(getAllServiceTags().map((t) => t.tag));
    const currentTags = new Set(getEnabledServices());

    for(const tag of tags) {

      if(!knownTags.has(tag) && !currentTags.has(tag)) {

        sendValidationError(res, UNKNOWN_SERVICE_MESSAGE);

        return;
      }
    }

    const { persisted } = await mutateEnabledServices(tags);

    LOG.info("Service filter updated: %s.", tags.length > 0 ? tags.join(", ") : "all services");

    // Counts-only patch - the client applies CSS visibility changes itself and only needs updated summary counters.
    const { counts, scopeCounts } = buildChannelTableState();

    sendSuccess(res, { patch: { counts, rows: [], scopeCounts }, persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  // POST /config/service-bulk-assign - Set all multi-service channels to a specific service tag, where available.
  app.post("/config/service-bulk-assign", route("bulk assign service", async (req: Request, res: Response) => {

    const body = readRequestBody<{ service?: string }>(req, res);

    if(!body) {

      return;
    }

    const serviceTag = readTextField(body.service);

    if(!serviceTag) {

      sendValidationError(res, "Service tag is required.");

      return;
    }

    let affected = 0;
    const previousSelections: Record<string, Nullable<string>> = {};
    const selections: Record<string, { profile: Nullable<string>; variant: string }> = {};
    const updates: Record<string, string> = {};

    const listing = getChannelListing();

    for(const entry of listing) {

      const group = getServiceGroup(entry.key);

      if(!group || (group.variants.length <= 1)) {

        continue;
      }

      // A :predefined entry is the path back to the original service rather than a service the channel offers, so a bulk assign never picks it.
      const matchingVariant = group.variants.find((v) => !hasPredefinedSuffix(v.key) && (getServiceTagForChannel(v.key) === serviceTag));

      if(matchingVariant) {

        // Snapshot the current selection before overwriting so the client can offer undo.
        const currentVariant = getServiceSelection(entry.key);

        previousSelections[entry.key] = currentVariant ?? null;

        updates[entry.key] = matchingVariant.key;
        affected++;

        const resolvedChannel = getResolvedChannel(matchingVariant.key);

        selections[entry.key] = { profile: resolvedChannel?.profile ?? null, variant: matchingVariant.key };
      }
    }

    // Single atomic write for all selection changes.
    if(Object.keys(updates).length > 0) {

      await mutateServiceSelections(updates);
    }

    LOG.info("Bulk assign to '%s': %d of %d channels affected.", serviceTag, affected, listing.length);

    // The keys written above are the affected set, so the envelope builds a channel-table patch over them and every reassigned row re-renders from the server's
    // own row builder. The selections map reports what each channel was set to for callers reading the API directly.
    sendSuccess(res, { affectedKeys: Object.keys(updates), data: { affected, previousSelections, selections, total: listing.length } });
  }));

  // POST /config/service-bulk-restore - Restore previous service selections (undo bulk assign).
  app.post("/config/service-bulk-restore", route("bulk restore services", async (req: Request, res: Response) => {

    const body = readRequestBody<{ selections?: Record<string, Nullable<string>> }>(req, res);

    if(!body) {

      return;
    }

    const previousSelections = body.selections;

    if(!previousSelections || (typeof previousSelections !== "object")) {

      sendValidationError(res, "Selections map is required.");

      return;
    }

    let restored = 0;
    const selections: Record<string, { profile: Nullable<string>; variant: string }> = {};
    const updates: Record<string, string> = {};

    for(const [ key, variantKey ] of Object.entries(previousSelections)) {

      const group = getServiceGroup(key);

      // The channel may have been removed or its service group may have collapsed since the bulk-assign snapshot was taken (e.g., the channel was deleted or
      // its variants were edited down to a single service). Skip it rather than error, since the rest of the restore should still proceed.
      if(!group) {

        continue;
      }

      // A null value means the channel was using the default (canonical) selection. Restoring by setting the selection to the canonical key clears the
      // override (mutateServiceSelections treats serviceKey === canonicalKey as delete).
      if(variantKey === null) {

        updates[key] = key;
      } else {

        // Validate the variant belongs to this channel's service group before restoring.
        const isValid = group.variants.some((v) => (v.key === variantKey));

        if(!isValid) {

          continue;
        }

        updates[key] = variantKey;
      }

      restored++;

      // Report the effective selection for each channel in the same shape bulk assign returns, so a caller reading the API directly sees what each channel ended up on.
      const effectiveKey = variantKey ?? key;
      const resolvedChannel = getResolvedChannel(effectiveKey);

      selections[key] = { profile: resolvedChannel?.profile ?? null, variant: effectiveKey };
    }

    // Single atomic write for all restored selections.
    if(Object.keys(updates).length > 0) {

      await mutateServiceSelections(updates);
    }

    LOG.info("Bulk restore: %d channel(s) reverted.", restored);

    // The restored keys are the affected set, so the envelope builds the channel-table patch that brings each reverted row back in line with the stored selection.
    sendSuccess(res, { affectedKeys: Object.keys(updates), data: { restored, selections } });
  }));
}
