/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.ts: Channel source and service order endpoints.
 *
 * A channel's sources control which variant of a multi-service channel is used at stream time (e.g., Hulu vs ESPN.com for ESPN). The service order ranks the services a
 * user has, and restricts which service tags participate in the playlist and table.
 */
import type { ChannelAvailability, SourceEntry } from "../../../../config/services.ts";
import type { Express, Request, Response } from "express";
import { LOG, isPlainObject, ownEntry } from "../../../../utils/index.ts";
import { NotFoundRefusalError, UNSAVED_CHANGE_WARNING, readRequestBody, readTextField, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { applySourceOrder, getChannelListing, isHeldChannel, mutateChannels, parseChannelSources, setFirstSource } from "../../../../config/userChannels.ts";
import { getAllServiceTags, getCanonicalKey, getChannelAvailability, getChannelServiceLabel, getEffectiveOrder, getResolvedChannel, getServiceGroup, getServiceOrder,
  hasOwnOrder, isServiceTagEnabled, listChannelSources, mutateServiceOrder } from "../../../../config/services.ts";
import type { ChannelSourceChoice } from "../../../../types/index.ts";
import { ConfigurationRejectedError } from "../../../../config/index.ts";
import { PLAYLIST_HINT } from "../http/playlistHint.ts";
import { UNHELD_CHANNEL_MESSAGE } from "./crud.ts";
import { buildChannelTablePatch } from "../table.ts";
import { isDeepStrictEqual } from "node:util";
import { route } from "../http/handler.ts";

// The sentence the service order endpoint refuses a service with when it is neither one PrismCast offers nor one the saved list already names.
export const UNKNOWN_SERVICE_MESSAGE = "Each service on the list must be one PrismCast offers.";

// The sentence the service order endpoint refuses a service the list names twice with. The running list takes each tag once, so the file holds what it runs.
export const REPEATED_SERVICE_MESSAGE = "A service can be on the list only once.";

/**
 * Reads the source names a write of a channel's order or switches names against the channel's sources.
 * @param sources - The channel's entries.
 * @param names - The body's fields, each a list of source keys when present.
 * @returns The sentence refusing the names, or undefined when they stand.
 */
export function refuseSourceNames(sources: readonly SourceEntry[], { off, order }: { readonly off?: readonly string[]; readonly order?: readonly string[] }):
string | undefined {

  const keys = new Set(sources.map((source) => source.key));

  for(const names of [ off, order ]) {

    if(names && (new Set(names).size !== names.length)) {

      return "A source can be named only once.";
    }

    if(names?.some((name) => !keys.has(name))) {

      return "Each source must be one of the channel's sources.";
    }
  }

  // An order places sources a tune walks, and a source on a service the list has since left out has no place in it, so the page asking holds an old list.
  if(order?.some((name) => !sources.some((source) => (source.key === name) && isServiceTagEnabled(source.listTag)))) {

    return "This channel's sources changed. Open its editor again.";
  }

  return undefined;
}

// Reports whether a whole-table write moved a channel into or out of the playlist Channels DVR holds, the availability read before the write against the one after it.
const availabilityMoved = (before: ReadonlyMap<string, ChannelAvailability>): boolean => Array.from(before).some(([ key, was ]) => getChannelAvailability(key) !== was);

// The singular and plural of the count a whole-table order write answers with, so one channel reads as a sentence about one channel.
const followingMessage = (count: number): string => (count === 1) ? "1 channel now follows your service order." :
  String(count) + " channels now follow your service order.";
const ownOrderMessage = (count: number): string => (count === 1) ? "1 channel has its own order again." : String(count) + " channels have their own order again.";

/**
 * Registers the channel source and service order endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerServiceRoutes(app: Express): void {

  // PUT /config/channels/:key/sources - Save a channel's whole source order and its switches. A field the body leaves out keeps what is stored. A channel with one source
  // takes a switch here as any other does.
  app.put("/config/channels/:key/sources", route("save channel sources", async (req: Request, res: Response) => {

    const body = readRequestBody<{ off?: unknown; order?: unknown }>(req, res);

    if(!body) {

      return;
    }

    const { off, order } = body;

    for(const [ field, names ] of [ [ "off", off ], [ "order", order ] ] as const) {

      if((names !== undefined) && !Array.isArray(names)) {

        sendValidationError(res, field + " must be an array.");

        return;
      }
    }

    const canonicalKey = getCanonicalKey((req.params as { key?: string }).key?.trim() ?? "");
    const before = getChannelAvailability(canonicalKey);

    /* The channel's held state and its names are read inside the write, because the store's queue runs each write against the file as the writes queued before it
     * left it, so a channel a concurrent delete removed is refused rather than recreated as a choice. Each refusal throws, so the store writes nothing.
     */
    await mutateChannels((data) => {

      if(!isHeldChannel(canonicalKey, data.channels)) {

        throw new NotFoundRefusalError(UNHELD_CHANNEL_MESSAGE);
      }

      const sources = listChannelSources(canonicalKey);
      const names = { ...(off ? { off: off as string[] } : {}), ...(order ? { order: order as string[] } : {}) };
      const refusal = refuseSourceNames(sources, names);

      if(refusal) {

        throw new ConfigurationRejectedError(refusal);
      }

      applySourceOrder(data, canonicalKey, { ...names, sources });
    });

    LOG.info("The sources of %s were saved.", getResolvedChannel(canonicalKey)?.name ?? canonicalKey);

    // A channel that gains or loses its last eligible source joins or leaves the playlist Channels DVR holds, so the answer carries the hint alone as its message.
    sendSuccess(res, { affectedKeys: [canonicalKey], ...((getChannelAvailability(canonicalKey) === before) ? {} : { message: PLAYLIST_HINT.trim() }) });
  }));

  /* POST /config/channels/reset-sources - Clear every channel's own order and switches, so each follows the list, names of unlisted sources included. A channel's
   * automatic-ranking choice stands. The answer carries what each channel held, which the page posts back for an Undo, because only the page knows the Undo was asked.
   */
  app.post("/config/channels/reset-sources", route("reset the channel orders", async (_req: Request, res: Response) => {

    const before = new Map<string, ChannelAvailability>();
    const previous: Record<string, ChannelSourceChoice> = {};

    await mutateChannels((data) => {

      for(const [ key, choice ] of Object.entries(data.channelSources)) {

        if(hasOwnOrder(choice)) {

          before.set(key, getChannelAvailability(key));
          previous[key] = { ...(choice.first?.length ? { first: choice.first } : {}), ...(choice.off?.length ? { off: choice.off } : {}) };
          applySourceOrder(data, key, { reset: true, sources: [] });
        }
      }
    });

    LOG.info("The own orders of %d channels were reset.", before.size);

    sendSuccess(res, { affectedKeys: Array.from(before.keys()), data: { count: before.size, previous }, message: followingMessage(before.size),
      playlistHint: availabilityMoved(before) });
  }));

  /* POST /config/channels/restore-sources - Put back the orders a reset answered with, each merged over what the channel holds. A channel a write has since removed
   * is passed over, and a name of a source since gone prunes at the rebuild as any stale name does.
   */
  app.post("/config/channels/restore-sources", route("restore the channel orders", async (req: Request, res: Response) => {

    const body = readRequestBody<{ channelSources?: unknown }>(req, res);

    if(!body) {

      return;
    }

    if(!isPlainObject(body.channelSources)) {

      sendValidationError(res, "channelSources must be an object.");

      return;
    }

    const restored = parseChannelSources(body.channelSources);
    const before = new Map<string, ChannelAvailability>();

    await mutateChannels((data) => {

      for(const [ key, { first, off } ] of Object.entries(restored)) {

        if(isHeldChannel(key, data.channels) && hasOwnOrder({ first, off })) {

          before.set(key, getChannelAvailability(key));
          data.channelSources[key] = { ...ownEntry(data.channelSources, key), ...(first ? { first } : {}), ...(off ? { off } : {}) };
        }
      }
    });

    LOG.info("The own orders of %d channels were restored.", before.size);

    sendSuccess(res, { affectedKeys: Array.from(before.keys()), data: { count: before.size }, message: ownOrderMessage(before.size),
      playlistHint: availabilityMoved(before) });
  }));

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

    await setFirstSource(canonicalKey, serviceKey);

    const canonicalChannel = getResolvedChannel(canonicalKey);
    const variantChannel = getResolvedChannel(serviceKey);
    const channelName = canonicalChannel?.name ?? canonicalKey;
    const serviceLabel = variantChannel ? getChannelServiceLabel(variantChannel) : serviceKey;

    LOG.info("Service for %s changed to %s.", channelName, serviceLabel);

    sendSuccess(res, { affectedKeys: [canonicalKey] });
  }));

  // POST /config/service-order - Save the ranked service list. An empty array is the list a user has not chosen (all services visible).
  app.post("/config/service-order", route("save your services", async (req: Request, res: Response) => {

    const body = readRequestBody<{ services?: string[] }>(req, res);

    if(!body) {

      return;
    }

    const given = body.services;

    if(!Array.isArray(given)) {

      sendValidationError(res, "services must be an array.");

      return;
    }

    // Validate all tags are known. Tags already in the service list are accepted even if no current channel or profile produces them - this allows stale tags to be
    // removed via the UI without blocking the request.
    const knownTags = new Set(getAllServiceTags().map((t) => t.tag));
    const currentTags = new Set(getServiceOrder());

    for(const tag of given) {

      if(!knownTags.has(tag) && !currentTags.has(tag)) {

        sendValidationError(res, UNKNOWN_SERVICE_MESSAGE);

        return;
      }
    }

    if(new Set(given).size !== given.length) {

      sendValidationError(res, REPEATED_SERVICE_MESSAGE);

      return;
    }

    // Channel Website is always on a chosen list, and an empty body is the list a user has not chosen.
    const tags = ((given.length === 0) || given.includes("direct")) ? given : [ "direct", ...given ];
    const before = new Map(getChannelListing().map((entry) => [ entry.key, getEffectiveOrder(entry.key) ]));
    const { persisted } = await mutateServiceOrder(tags);

    LOG.info("Service order updated: %s.", tags.length > 0 ? tags.join(", ") : "all services");

    // The client applies visibility changes itself, and every row whose order moved re-renders from the server, a source behind the head included, so the page and the
    // server name one order. The answer carries the list as written, which is the record the page keeps.
    const movedKeys = Array.from(before).filter(([ key, order ]) => !isDeepStrictEqual(getEffectiveOrder(key), order)).map(([key]) => key);

    sendSuccess(res, { data: { services: tags }, patch: buildChannelTablePatch(movedKeys), persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));
}
