/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.ts: Channel source and service order endpoints.
 *
 * A channel's sources control which variant of a multi-service channel is used at stream time (e.g., Hulu vs ESPN.com for ESPN). The service order ranks the services a
 * user has, and restricts which service tags participate in the playlist and table. A channel's login panel answers here too, since it lists the same sources, and so
 * do the Services tab's automatic-ranking switch, which orders the sources the list cuts, its service anchors, which hold a service's sources in place under it,
 * each service's automatic login switch, which turns the service's automatic login on or off, and the Services panel itself, which the tab reads afresh after a
 * save whose request failed, once the saves the server had begun have settled.
 */

import { ANCHORS_MESSAGE, RANKING_CHOICE_MESSAGE, UNHELD_CHANNEL_MESSAGE, isAnchorRecord, isRankingChoice, refuseSourceNames } from "./crud.ts";
import type { AutomaticLoginBody, AutomaticLoginSave, AutomaticRankingBody, AutomaticRankingSave, LoginPanel, ServiceAnchorBody, ServiceAnchorSave, ServiceOrderBody,
  ServiceOrderSave, ServicesPanelRead, SourceOrdersReset, SourceOrdersRestore } from "./service.shared.ts";
import type { ChannelAvailability, TuneWalk } from "../../../../config/services/services.ts";
import { ConfigurationRejectedError, settleProcessWrites } from "../../../../config/settings/configuration.ts";
import type { Express, Request, Response } from "express";
import { LOG, ownEntry, readTextField } from "../../../../utils/index.ts";
import { NotFoundRefusalError, UNSAVED_CHANGE_WARNING, readRequestBody, sendErrorResponse, sendNotFoundError, sendSuccess,
  sendValidationError } from "../../http/envelope.ts";
import type { Nullable, UntrustedBody } from "../../../../types/common.shared.ts";
import { agreeing, plural } from "../../../../utils/rules/words.shared.ts";
import { automaticLoginLabel, generateLoginPanel, generateServicesLink, generateServicesPanel } from "../servicesPanel.ts";
import { channelsPrevious, readSignedRecord } from "../../http/signedRecord.ts";
import { choiceNames, getAllServiceTags, getCanonicalKey, getChannelAvailability, getChannelSource, getResolvedChannel, getServiceMeta, getServiceOrder,
  hasOwnOrder, listChannelSources, mutateAutomaticLoginService, mutateAutomaticRanking, mutateServiceAnchor, mutateServiceOrder, offersAutomaticLogin,
  readTuneWalk } from "../../../../config/services/services.ts";
import { getChannelListing, getUserChannels } from "../../../../config/channels/userChannels.ts";
import { mutateChannelsRecorded, restoreChannelsWrite } from "../../../../config/channels/store/undo.ts";
import type { ChannelSourceChoice } from "../../../../types/index.ts";
import type { ChannelsWriteRecord } from "../../../../config/channels/store/writeRecords.ts";
import { PLAYLIST_HINT } from "../http/playlistHint.shared.ts";
import { applySourceOrder } from "../../../../config/channels/store/storedSources.ts";
import { buildChannelTablePatch } from "../table.ts";
import { isDeepStrictEqual } from "node:util";
import { isHeldChannel } from "../../../../config/channels/predefinedChannels.ts";
import { mutateChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { rankChannelWebsite } from "../../../../config/services/services.shared.ts";
import { route } from "../http/handler.ts";

// The sentence the service order endpoint refuses a service with when it is neither one PrismCast offers nor one the saved list already names.
export const UNKNOWN_SERVICE_MESSAGE = "Each service on the list must be one PrismCast offers.";

// The sentence the service order endpoint refuses a service the list names twice with. The running list takes each tag once, so the file holds what it runs.
export const REPEATED_SERVICE_MESSAGE = "A service can be on the list only once.";

// The sentence the automatic-ranking and automatic login endpoints refuse a body with when its switch is not a boolean.
export const ENABLED_NOT_BOOLEAN_MESSAGE = "enabled must be true or false.";

// The sentence the automatic-ranking endpoint refuses every write with while no list is saved, since no channel then has more than one source to rank and the
// Services tab saves nothing.
export const RANKING_NEEDS_LIST_MESSAGE = "Save your service order before turning on automatic ranking.";

// The sentence the service anchor endpoint refuses a body with when its anchor is not a boolean.
export const ANCHORED_NOT_BOOLEAN_MESSAGE = "anchored must be true or false.";

// The sentence the service anchor endpoint refuses every write with while no list is saved, since the Services tab offers no anchor until then.
export const ANCHOR_NEEDS_LIST_MESSAGE = "Save your order to anchor a service.";

// The sentence the automatic login endpoint refuses a service with when the Services tab offers it no automatic login switch.
export const AUTOMATIC_LOGIN_UNOFFERED_MESSAGE = "PrismCast offers no automatic login for that service.";

/**
 * What a save of a channel's sources posts, as the API Reference names it: each field the save changes, a field it leaves out keeping what is stored. No page
 * module posts it, so the shape stands here beside the route that reads it untrusted.
 */
interface SourcesBody {

  // Each source mapped to true to anchor it, or to false to let automatic ranking move it.
  readonly anchors?: Readonly<Record<string, boolean>>;

  // The channel's own automatic-ranking choice, or null to follow the Services tab.
  readonly automaticRanking?: Nullable<boolean>;

  // The sources switched off.
  readonly off?: readonly string[];

  // The channel's sources in the order it tries them.
  readonly order?: readonly string[];
}

/**
 * Reads each channel's availability before a write that can move it, for availabilityMoved to read against the one after it.
 * @param keys - The channels.
 * @returns Each channel's availability, by key.
 */
export const readAvailability = (keys: Iterable<string>): ReadonlyMap<string, ChannelAvailability> => new Map(Array.from(keys, (key) => [ key,
  getChannelAvailability(key) ]));

/**
 * Reports whether a write moved a channel into or out of the playlist Channels DVR holds, the availability read before the write against the one after it.
 * @param before - Each channel's availability before the write.
 * @returns True when a channel's availability moved.
 */
export const availabilityMoved = (before: ReadonlyMap<string, ChannelAvailability>): boolean => Array.from(before).some(([ key, was ]) => {

  return getChannelAvailability(key) !== was;
});

// The tags a service write may name: each service PrismCast offers, and each tag the saved list already names though no current channel or profile produces it, so a
// stale tag can be taken off the list without blocking the request.
const readWritableTags = (): ReadonlySet<string> => new Set([ ...getAllServiceTags().map(({ tag }) => tag), ...getServiceOrder() ]);

/* What a channel's row shows of the list: the walk its cell names and whether automatic ranking ordered it, which the cell's badge marks, or with nothing to walk
 * why, because a channel can move from one reason to the other with its walk standing empty, and whether the channel holds an order of its own, which the Own
 * order badge marks. A first list changes the walk with the order standing, since no list cuts the walk to its head, the automatic-ranking switch can change the
 * ranking badge alone, where the ranking orders a walk as the user's order already does, and a service's anchor can change the Own order badge alone, where a
 * channel's stored anchor comes to equal or to differ from its service's.
 */
const readRowWalk = (key: string): { readonly ownOrder: boolean; readonly shown: Pick<TuneWalk, "ranked" | "walk"> | ChannelAvailability } => {

  const { ranked, walk } = readTuneWalk(key);

  return { ownOrder: hasOwnOrder(getChannelSource(key)), shown: (walk.length > 0) ? { ranked, walk } : getChannelAvailability(key) };
};

// What every listed row shows of the list, keyed by channel.
type RowWalks = ReadonlyMap<string, ReturnType<typeof readRowWalk>>;

// Reads what every listed row shows of the list before a write that can change it, so the rows the write changed are the ones its answer renders again.
const readRowWalks = (): RowWalks => new Map(getChannelListing().map((entry) => [ entry.key, readRowWalk(entry.key) ]));

// The rows whose showing of the list changed since the reading before a write, which the write's answer renders again from the server, so the page and the server
// name one order.
const movedRowKeys = (before: RowWalks): string[] => Array.from(before).filter(([ key, shown ]) => !isDeepStrictEqual(readRowWalk(key), shown)).map(([key]) => key);

// The singular and plural of the count a whole-table order write answers with, so one channel reads as a sentence about one channel.
const followingMessage = (count: number): string => plural(count, "channel") + agreeing(count, " now follows", " now follow") + " your service order.";
const ownOrderMessage = (count: number): string => plural(count, "channel") + agreeing(count, " has its own order again.", " have their own order again.");

/**
 * Registers the channel source and service order endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerServiceRoutes(app: Express): void {

  // GET /config/channels/:key/login-panel - The login panel the channel's row opens, one row per source a tune can use. It holds each source's login as it
  // stands at this request, so the answer is never stored: a cache answering a later open would say a source needs a login the user has since made.
  app.get("/config/channels/:key/login-panel", route("load channel login panel", (req: Request, res: Response): void => {

    const canonicalKey = getCanonicalKey((req.params as { key?: string }).key?.trim() ?? "");

    res.setHeader("Cache-Control", "no-store");

    if(!isHeldChannel(canonicalKey, getUserChannels())) {

      sendNotFoundError(res, "Only a channel in the channel list has a login panel.");

      return;
    }

    sendSuccess(res, { data: { panelHtml: generateLoginPanel(canonicalKey) } satisfies LoginPanel });
  }));

  // PUT /config/channels/:key/sources - Save a channel's whole source order, its switches, its anchors and its automatic-ranking choice. A field the body leaves out
  // keeps what is stored. A channel with one source takes a switch here as any other does.
  app.put("/config/channels/:key/sources", route("save channel sources", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<SourcesBody>>(req, res);

    if(!body) {

      return;
    }

    const { anchors, automaticRanking, off, order } = body;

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

    if((anchors !== undefined) && !isAnchorRecord(anchors)) {

      sendValidationError(res, ANCHORS_MESSAGE);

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
      const refusal = refuseSourceNames(sources, { ...names, ...(anchors ? { anchors: Object.keys(anchors) } : {}) });

      if(refusal) {

        throw new ConfigurationRejectedError(refusal);
      }

      applySourceOrder(data, canonicalKey, { ...(anchors ? { anchors } : {}), ...names, ...((automaticRanking === undefined) ? {} : { automaticRanking }), sources });
    });

    LOG.info("The sources of %s were saved.", getResolvedChannel(canonicalKey)?.name ?? canonicalKey);

    // A channel that gains or loses its last eligible source joins or leaves the playlist Channels DVR holds, so the answer carries the hint alone as its message.
    sendSuccess(res, { affectedKeys: [canonicalKey], ...((getChannelAvailability(canonicalKey) === before) ? {} : { message: PLAYLIST_HINT.trim() }) });
  }));

  /* POST /config/channels/reset-sources - Clear every channel's own order, switches and anchors, so each follows the list, names of unlisted sources included. A
   * channel's automatic-ranking choice stands. Every choice that names a source is cleared, an anchor equal to its service's among them, because such an anchor
   * reads as following only until its service's anchor moves, and the count and the message name the channels that held an order of their own. The answer
   * carries the signed record of what the reset cleared, which the page posts back for an Undo, because only the page knows the Undo was asked.
   */
  app.post("/config/channels/reset-sources", route("reset the channel orders", async (_req: Request, res: Response) => {

    const before = new Map<string, ChannelAvailability>();

    const record = await mutateChannelsRecorded((data) => {

      for(const [ key, choice ] of Object.entries(data.channelSources)) {

        if(choiceNames(choice).size === 0) {

          continue;
        }

        // A channel that held an order of its own is one whose rows and playlist place the reset can move, so the count and the patch read those alone.
        if(hasOwnOrder(choice)) {

          before.set(key, getChannelAvailability(key));
        }

        applySourceOrder(data, key, { reset: true, sources: [] });
      }
    });

    LOG.info("The own orders of %d channels were reset.", before.size);

    // The answer carries the builder's patch even when no channel held an order of its own, so the page's counts are never older than the Services panel and
    // link beside them.
    sendSuccess(res, {

      data: { count: before.size, linkHtml: generateServicesLink(), panelHtml: generateServicesPanel(), ...channelsPrevious(record) } satisfies SourceOrdersReset,
      message: followingMessage(before.size),
      patch: buildChannelTablePatch(Array.from(before.keys())),
      playlistHint: availabilityMoved(before)
    });
  }));

  /* POST /config/channels/restore-sources - Put back the orders a reset answered with: the signed record its answer carried in previous, put back through the
   * channel restore, so each choice merges over what its channel holds, an anchor equal to its service's among them, and a channel a write has since removed is
   * passed over. The count names the channels it gives an order of their own again, and a name of a source since gone prunes at the rebuild as any stale name
   * does.
   */
  app.post("/config/channels/restore-sources", route("restore the channel orders", async (req: Request, res: Response) => {

    const record = readSignedRecord<ChannelsWriteRecord>(req, res, "channels");

    if(!record) {

      return;
    }

    const before = readAvailability(Object.keys(record.channelSources));
    const { choices } = await restoreChannelsWrite(record);

    // A record's choice holds what the reset cleared of it, read as the choice it was.
    const ordered = choices.filter((key) => hasOwnOrder(ownEntry(record.channelSources, key)?.fields as ChannelSourceChoice | undefined));

    LOG.info("The own orders of %d channels were restored.", ordered.length);

    // The answer carries the builder's patch even when nothing was restored, as the reset's does.
    sendSuccess(res, { data: { count: ordered.length, linkHtml: generateServicesLink(), panelHtml: generateServicesPanel() } satisfies SourceOrdersRestore,
      message: ownOrderMessage(ordered.length), patch: buildChannelTablePatch(ordered), playlistHint: availabilityMoved(before) });
  }));

  // POST /config/service-order - Save the ranked service list. An empty array is the list a user has not chosen (all services visible).
  app.post("/config/service-order", route("save your services", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<ServiceOrderBody>>(req, res);

    if(!body) {

      return;
    }

    const given = body.services;

    if(!Array.isArray(given)) {

      sendValidationError(res, "services must be an array.");

      return;
    }

    // The list's tags are read against the writable set through a ReadonlySet<unknown> view, which the assignment widens to without a cast, so a tag of any type
    // is checked and one that is no string is refused as an unknown service is.
    const writable: ReadonlySet<unknown> = readWritableTags();

    for(const tag of given) {

      if(!writable.has(tag)) {

        sendValidationError(res, UNKNOWN_SERVICE_MESSAGE);

        return;
      }
    }

    if(new Set(given).size !== given.length) {

      sendValidationError(res, REPEATED_SERVICE_MESSAGE);

      return;
    }

    // Channel Website is always on a chosen list, and an empty body is the list a user has not chosen.
    const tags = (given.length === 0) ? given : rankChannelWebsite(given);
    const before = readRowWalks();
    const { persisted } = await mutateServiceOrder(tags);

    LOG.info("Service order updated: %s.", tags.length > 0 ? tags.join(", ") : "all services");

    // Every row whose walk moved re-renders from the server, a source behind the head included, so the table follows the list. The answer carries the list as written,
    // which is the record the page keeps, and the Services panel and link that list renders.
    sendSuccess(res, { data: { linkHtml: generateServicesLink(), panelHtml: generateServicesPanel(), services: tags } satisfies ServiceOrderSave,
      patch: buildChannelTablePatch(movedRowKeys(before)), persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  // POST /config/automatic-ranking - Turn automatic ranking on or off for every channel that follows the Services tab's switch. A channel's own choice stands.
  app.post("/config/automatic-ranking", route("save automatic ranking", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<AutomaticRankingBody>>(req, res);

    if(!body) {

      return;
    }

    const { enabled } = body;

    if(typeof enabled !== "boolean") {

      sendValidationError(res, ENABLED_NOT_BOOLEAN_MESSAGE);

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
    sendSuccess(res, { data: { enabled, linkHtml: generateServicesLink(), panelHtml: generateServicesPanel() } satisfies AutomaticRankingSave,
      patch: buildChannelTablePatch(movedRowKeys(before)),
      persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  // POST /config/service-anchors - Anchor or release one service on the Services tab, for every channel's source on it that holds no anchor of its own. A channel's
  // own anchor stands.
  app.post("/config/service-anchors", route("save the service anchor", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<ServiceAnchorBody>>(req, res);

    if(!body) {

      return;
    }

    const { anchored } = body;
    const service = readTextField(body.service);

    if(typeof anchored !== "boolean") {

      sendValidationError(res, ANCHORED_NOT_BOOLEAN_MESSAGE);

      return;
    }

    if(!readWritableTags().has(service)) {

      sendValidationError(res, UNKNOWN_SERVICE_MESSAGE);

      return;
    }

    if(getServiceOrder().length === 0) {

      sendValidationError(res, ANCHOR_NEEDS_LIST_MESSAGE);

      return;
    }

    const before = readRowWalks();
    const { persisted } = await mutateServiceAnchor(service, anchored);

    LOG.info("Service anchors were saved.");

    // Every row whose walk or Own order badge the anchor moved re-renders from the server, as a switch save's do, and the Services panel and link take the anchor.
    sendSuccess(res, { data: { anchored, linkHtml: generateServicesLink(), panelHtml: generateServicesPanel() } satisfies ServiceAnchorSave,
      patch: buildChannelTablePatch(movedRowKeys(before)),
      persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  // POST /config/automatic-login - Turn one service's automatic login on or off from its switch on the Services tab. The switch saves whether or not a service
  // list is saved, and a service off the list keeps its saved switch, which acts again once the service is enabled.
  app.post("/config/automatic-login", route("save the automatic login switch", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<AutomaticLoginBody>>(req, res);

    if(!body) {

      return;
    }

    const { enabled } = body;
    const service = readTextField(body.service);

    if(typeof enabled !== "boolean") {

      sendValidationError(res, ENABLED_NOT_BOOLEAN_MESSAGE);

      return;
    }

    if(!offersAutomaticLogin(service)) {

      sendValidationError(res, AUTOMATIC_LOGIN_UNOFFERED_MESSAGE);

      return;
    }

    // A throw once the service is read names the switch in its row's form, so the failure reads as the Services tab's own words for it do.
    try {

      const { persisted } = await mutateAutomaticLoginService(service, enabled);

      // The line names the service as its row on the Services tab does, so Channel Website's names it as no sign-in record could.
      LOG.info("%s was turned %s for %s.", automaticLoginLabel(service), enabled ? "on" : "off", getServiceMeta().get(service)?.displayName ?? service);

      // The answer carries the builder's patch however many rows moved, none here since no channel's walk reads the switch, as every answer carrying the
      // Services panel does, so the page's counts are never older than the panel beside them.
      sendSuccess(res, { data: { enabled, panelHtml: generateServicesPanel(), service } satisfies AutomaticLoginSave,
        patch: buildChannelTablePatch([]),
        persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
    } catch(error) {

      sendErrorResponse(res, error, "save the " + automaticLoginLabel(service) + " switch");
    }
  }));

  // GET /config/services-panel - The Services panel, which the Services tab reads afresh after a save whose request failed, since the server may have taken that
  // save. It holds each switch as the writes the server had begun before this request leave it, so the answer is never stored: a cache answering a later read
  // would show a switch as it stood before a later save.
  app.get("/config/services-panel", route("load the Services panel", async (_req: Request, res: Response) => {

    res.setHeader("Cache-Control", "no-store");

    // The read waits for the writes the server had begun before it arrived, a save whose request the page saw fail among them, and for none begun after, so a
    // run of saves never holds it.
    await settleProcessWrites();

    // The read cannot know which rows the failed save moved, so the answer's patch renders every listed row, and the page's rows and counts are never older than
    // the panel beside them.
    sendSuccess(res, { data: { panelHtml: generateServicesPanel() } satisfies ServicesPanelRead,
      patch: buildChannelTablePatch(getChannelListing().map((entry) => entry.key)) });
  }));
}
