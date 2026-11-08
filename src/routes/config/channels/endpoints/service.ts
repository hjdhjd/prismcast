/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.ts: Channel source and service order endpoints.
 *
 * A channel's sources control which variant of a multi-service channel is used at stream time (e.g., Hulu vs ESPN.com for ESPN). The service order ranks the services a
 * user has, and restricts which service tags participate in the playlist and table. A channel's login panel answers here too, since it lists the same sources, and so
 * does the Services tab's automatic-ranking switch, which orders the sources the list cuts.
 */
import type { ChannelAvailability, TuneWalk } from "../../../../config/services.ts";
import type { Express, Request, Response } from "express";
import { LOG, isPlainObject, ownEntry } from "../../../../utils/index.ts";
import { NotFoundRefusalError, UNSAVED_CHANGE_WARNING, readRequestBody, sendNotFoundError, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { RANKING_CHOICE_MESSAGE, UNHELD_CHANNEL_MESSAGE, isRankingChoice, refuseSourceNames } from "./crud.ts";
import { applySourceOrder, getChannelListing, getUserChannels, isHeldChannel, mutateChannels, parseChannelSources } from "../../../../config/userChannels.ts";
import { generateLoginPanel, generateServicesLink, generateServicesPanel } from "../servicesPanel.ts";
import { getAllServiceTags, getCanonicalKey, getChannelAvailability, getResolvedChannel, getServiceOrder, hasOwnOrder, listChannelSources, mutateAutomaticRanking,
  mutateServiceOrder, readTuneWalk } from "../../../../config/services.ts";
import type { ChannelSourceChoice } from "../../../../types/index.ts";
import { ConfigurationRejectedError } from "../../../../config/index.ts";
import { PLAYLIST_HINT } from "../http/playlistHint.ts";
import { buildChannelTablePatch } from "../table.ts";
import { isDeepStrictEqual } from "node:util";
import { route } from "../http/handler.ts";

// The sentence the service order endpoint refuses a service with when it is neither one PrismCast offers nor one the saved list already names.
export const UNKNOWN_SERVICE_MESSAGE = "Each service on the list must be one PrismCast offers.";

// The sentence the service order endpoint refuses a service the list names twice with. The running list takes each tag once, so the file holds what it runs.
export const REPEATED_SERVICE_MESSAGE = "A service can be on the list only once.";

// The sentence the automatic-ranking endpoint refuses a body with when its switch is not a boolean.
export const RANKING_NOT_BOOLEAN_MESSAGE = "enabled must be true or false.";

// The sentence the automatic-ranking endpoint refuses every write with while no list is saved, since no channel then has more than one source to rank and the
// Services tab saves nothing.
export const RANKING_NEEDS_LIST_MESSAGE = "Save your service order before turning on automatic ranking.";

// Reports whether a whole-table write moved a channel into or out of the playlist Channels DVR holds, the availability read before the write against the one after it.
const availabilityMoved = (before: ReadonlyMap<string, ChannelAvailability>): boolean => Array.from(before).some(([ key, was ]) => getChannelAvailability(key) !== was);

/* What a channel's row shows of the list: the walk its cell names and whether automatic ranking ordered it, which the cell's badge marks, or with nothing to walk
 * why, because a channel can move from one reason to the other with its walk standing empty. A first list changes the walk with the order standing, since no list
 * cuts the walk to its head, and the automatic-ranking switch can change the badge alone, where the ranking orders a walk as the user's order already does.
 */
const readRowWalk = (key: string): Pick<TuneWalk, "ranked" | "walk"> | ChannelAvailability => {

  const { ranked, walk } = readTuneWalk(key);

  return (walk.length > 0) ? { ranked, walk } : getChannelAvailability(key);
};

// What every listed row shows of the list, keyed by channel.
type RowWalks = ReadonlyMap<string, ReturnType<typeof readRowWalk>>;

// Reads what every listed row shows of the list before a write that can change it, so the rows the write changed are the ones its answer renders again.
const readRowWalks = (): RowWalks => new Map(getChannelListing().map((entry) => [ entry.key, readRowWalk(entry.key) ]));

// The rows whose showing of the list changed since the reading before a write, which the write's answer renders again from the server, so the page and the server
// name one order.
const movedRowKeys = (before: RowWalks): string[] => Array.from(before).filter(([ key, shown ]) => !isDeepStrictEqual(readRowWalk(key), shown)).map(([key]) => key);

// The singular and plural of the count a whole-table order write answers with, so one channel reads as a sentence about one channel.
const followingMessage = (count: number): string => (count === 1) ? "1 channel now follows your service order." :
  String(count) + " channels now follow your service order.";
const ownOrderMessage = (count: number): string => (count === 1) ? "1 channel has its own order again." : String(count) + " channels have their own order again.";

/**
 * Registers the channel source and service order endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerServiceRoutes(app: Express): void {

  // GET /config/channels/:key/login-panel - The login panel the channel's row opens, one row per source. It holds each source's login as it stands at this request, so
  // the answer is never stored: a cache answering a later open would say a source needs a login the user has since made.
  app.get("/config/channels/:key/login-panel", route("load channel login panel", (req: Request, res: Response): void => {

    const canonicalKey = getCanonicalKey((req.params as { key?: string }).key?.trim() ?? "");

    res.setHeader("Cache-Control", "no-store");

    if(!isHeldChannel(canonicalKey, getUserChannels())) {

      sendNotFoundError(res, "Only a channel in the channel list has a login panel.");

      return;
    }

    sendSuccess(res, { data: { panelHtml: generateLoginPanel(canonicalKey) } });
  }));

  // PUT /config/channels/:key/sources - Save a channel's whole source order, its switches and its automatic-ranking choice. A field the body leaves out keeps what is
  // stored. A channel with one source takes a switch here as any other does.
  app.put("/config/channels/:key/sources", route("save channel sources", async (req: Request, res: Response) => {

    const body = readRequestBody<{ automaticRanking?: unknown; off?: unknown; order?: unknown }>(req, res);

    if(!body) {

      return;
    }

    const { automaticRanking, off, order } = body;

    for(const [ field, names ] of [ [ "off", off ], [ "order", order ] ] as const) {

      if((names !== undefined) && !Array.isArray(names)) {

        sendValidationError(res, field + " must be an array.");

        return;
      }
    }

    if(!isRankingChoice(automaticRanking)) {

      sendValidationError(res, RANKING_CHOICE_MESSAGE);

      return;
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

      applySourceOrder(data, canonicalKey, { ...names, ...((automaticRanking === undefined) ? {} : { automaticRanking }), sources });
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

    sendSuccess(res, { affectedKeys: Array.from(before.keys()), data: { count: before.size, linkHtml: generateServicesLink(), panelHtml: generateServicesPanel(),
      previous }, message: followingMessage(before.size), playlistHint: availabilityMoved(before) });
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

    sendSuccess(res, { affectedKeys: Array.from(before.keys()), data: { count: before.size, linkHtml: generateServicesLink(), panelHtml: generateServicesPanel() },
      message: ownOrderMessage(before.size), playlistHint: availabilityMoved(before) });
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
    const before = readRowWalks();
    const { persisted } = await mutateServiceOrder(tags);

    LOG.info("Service order updated: %s.", tags.length > 0 ? tags.join(", ") : "all services");

    // Every row whose walk moved re-renders from the server, a source behind the head included, so the table follows the list. The answer carries the list as written,
    // which is the record the page keeps, and the Services panel and link that list renders.
    sendSuccess(res, { data: { linkHtml: generateServicesLink(), panelHtml: generateServicesPanel(), services: tags },
      patch: buildChannelTablePatch(movedRowKeys(before)), persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  // POST /config/automatic-ranking - Turn automatic ranking on or off for every channel that follows the Services tab's switch. A channel's own choice stands.
  app.post("/config/automatic-ranking", route("save automatic ranking", async (req: Request, res: Response) => {

    const body = readRequestBody<{ enabled?: unknown }>(req, res);

    if(!body) {

      return;
    }

    const { enabled } = body;

    if(typeof enabled !== "boolean") {

      sendValidationError(res, RANKING_NOT_BOOLEAN_MESSAGE);

      return;
    }

    if(getServiceOrder().length === 0) {

      sendValidationError(res, RANKING_NEEDS_LIST_MESSAGE);

      return;
    }

    const before = readRowWalks();
    const { persisted } = await mutateAutomaticRanking(enabled);

    LOG.info("Automatic ranking was turned %s.", enabled ? "on" : "off");

    // Every row whose walk or badge the switch moved re-renders from the server, as a list save's do, and the Services panel and link take the switch's new state.
    sendSuccess(res, { data: { enabled, linkHtml: generateServicesLink(), panelHtml: generateServicesPanel() }, patch: buildChannelTablePatch(movedRowKeys(before)),
      persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));
}
