/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.shared.ts: The answers of the Services tab's routes as they cross the wire, which the routes send and the page reads, and the bodies the service list's
 * save and the Services tab's switch routes read untrusted as the page's Services tab posts them.
 */

import type { Markup } from "../../../../utils/rules/markup.shared.ts";
import type { UndoableAnswer } from "../../http/envelope.shared.ts";

/**
 * What a save of the service list answers with beside its patch and its warning: the list as written, which the page keeps as its record, and the Services panel
 * and its link that list renders.
 */
export interface ServiceOrderSave {

  readonly linkHtml: Markup;
  readonly panelHtml: Markup;
  readonly services: readonly string[];
}

/**
 * What a channel's login panel answers with: the panel, which shows each source's login as it stands.
 */
export interface LoginPanel {

  readonly panelHtml: Markup;
}

/**
 * What a reset of every channel's own order answers with beside its patch and its message: how many channels held an order of their own, the Services panel and
 * its link, and in previous the signed record of what the reset cleared, which the page hands back whole to put the orders back, none when it cleared nothing.
 */
export interface SourceOrdersReset extends UndoableAnswer {

  readonly count: number;
  readonly linkHtml: Markup;
  readonly panelHtml: Markup;
}

/**
 * What a restore of the channels' own orders answers with beside its patch and its message: how many channels it gave an order of their own again, and the
 * Services panel and its link.
 */
export interface SourceOrdersRestore {

  readonly count: number;
  readonly linkHtml: Markup;
  readonly panelHtml: Markup;
}

/**
 * What a save of the automatic-ranking switch answers with beside its patch: the switch's state, and the Services panel and its link.
 */
export interface AutomaticRankingSave {

  readonly enabled: boolean;
  readonly linkHtml: Markup;
  readonly panelHtml: Markup;
}

/**
 * What a save of a service's anchor answers with beside its patch: the anchor's state, and the Services panel and its link.
 */
export interface ServiceAnchorSave {

  readonly anchored: boolean;
  readonly linkHtml: Markup;
  readonly panelHtml: Markup;
}

/**
 * What a save of a service's automatic login switch answers with beside its patch: the switch's state, the Services panel and the service.
 */
export interface AutomaticLoginSave {

  readonly enabled: boolean;
  readonly panelHtml: Markup;
  readonly service: string;
}

/**
 * What a read of the Services panel answers with beside its patch: the panel.
 */
export interface ServicesPanelRead {

  readonly panelHtml: Markup;
}

/**
 * What a save of the service list posts: the list, each service by its tag in the order the user ranked it, empty for the list a user has not chosen.
 */
export interface ServiceOrderBody {

  readonly services: readonly string[];
}

/**
 * What a change of the automatic-ranking switch posts: the switch's state.
 */
export interface AutomaticRankingBody {

  readonly enabled: boolean;
}

/**
 * What a change of a service's anchor posts: the anchor's state, and the service by its tag.
 */
export interface ServiceAnchorBody {

  readonly anchored: boolean;
  readonly service: string;
}

/**
 * What a change of a service's automatic login switch posts: the switch's state, and the service by its tag.
 */
export interface AutomaticLoginBody {

  readonly enabled: boolean;
  readonly service: string;
}
