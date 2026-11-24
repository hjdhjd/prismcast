/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stream.ts: The status display's start-up: the status stream it opens and reads, the timers that keep its durations and its connection current, the reconnect
 * of a page shown again, the stream's close as the page is left and its reopen as the browser restores the page, the actions of the header's controls and the
 * stream table, and the stream count the restart dialog and the upgrade read.
 */
import type { LoginAlertView, LoginCheckView } from "../../routes/root/loginAlert.shared.ts";
import type { StatusEventType, StreamRemoval, StreamStatus, SystemStatus } from "../../streaming/statusEmitter.shared.ts";
import { armStalenessCheck, closeWhileLeft, readStreamEvent } from "../kit/eventStream.ts";
import { channelDisplayHtml, processServiceDisplays, serviceIconHtml } from "../kit/render.ts";
import { copyOverviewPlaylistUrl, createInitialState, handleChannelUpdate, handleLoginAlert, handleLoginCheck, handleSnapshot, handleSseError, handleStreamAdded,
  handleStreamHealthChanged, handleStreamRemoved, handleSystemStatusChanged, handleVisibilityChange, initIPadTooltips, toggleHealthPopover, toggleLoginAlert,
  toggleStreamDetails, toggleStreamPopover, updateDurations } from "./handlers.ts";
import { dismissToast, showToast } from "../kit/toast.ts";
import { registerStreamCount, updateRestartDialogStatus } from "../system/restart.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ChannelUpdate } from "../../routes/config/channels/table.shared.ts";
import type { HandlerContext } from "./handlers.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { SnapshotEvent } from "../../routes/streams.shared.ts";
import { attributeOf } from "../kit/dom.ts";
import { channelTable } from "../kit/channelTable.ts";
import { copyToClipboard } from "../kit/clipboard.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { updateBrowseLoginCard } from "../channels/browse.ts";

/* The status display builds one context as it starts, the kit's collaborators and the Browse window's login card and the restart dialog wired as what the
 * handlers reach, and hands it to each handler as an event arrives or a control is pressed. The status stream's every event, a heartbeat among them, marks the
 * stream live for the staleness check, which opens the stream again once it has stayed quiet, and so does a page shown again after a long while hidden.
 *
 * The stream closes as the page is left, so a page the browser keeps in its back-forward cache holds no connection, and opens again as the browser restores the
 * page. A restore opens one stream whichever of its pageshow and its visibility change arrives first: the reopen clears the time the page went hidden, so the
 * visibility change after it runs no long-hidden reconnect, and opens the stream only while none stands, so a long-hidden reconnect that ran first stands alone.
 *
 * The stream count the restart dialog and the upgrade read is the count of the streams the display tracks, registered as the start-up's last act, so a start-up
 * that fails leaves the count unknown, never zero: zero is the count that starts a restart deferred for running streams.
 */

// How often the stream durations tick, in milliseconds.
const DURATION_TICK_MS = 1000;

// The status stream, or null until the display opens it and while the page is left.
let statusStream: Nullable<EventSource> = null;

// Opens the status stream, closing the one it replaces, and hands each event's data to its handler, read as the wire type the stream sends it as.
function connect(ctx: HandlerContext): void {

  statusStream?.close();

  const stream = new EventSource("/streams/status");

  statusStream = stream;
  ctx.state.lastStatusEventTime = Date.now();

  const listen = (type: "heartbeat" | StatusEventType, handle?: (event: MessageEvent<string>) => void): void => {

    stream.addEventListener(type, (event: MessageEvent<string>) => {

      ctx.state.lastStatusEventTime = Date.now();
      handle?.(event);
    });
  };

  listen("heartbeat");
  listen("snapshot", (event) => {

    handleSnapshot(readStreamEvent<SnapshotEvent>(event), ctx);
  });
  listen("streamAdded", (event) => {

    handleStreamAdded(readStreamEvent<StreamStatus>(event), ctx);
  });
  listen("streamRemoved", (event) => {

    handleStreamRemoved(readStreamEvent<StreamRemoval>(event), ctx);
  });
  listen("streamHealthChanged", (event) => {

    handleStreamHealthChanged(readStreamEvent<StreamStatus>(event), ctx);
  });
  listen("systemStatusChanged", (event) => {

    handleSystemStatusChanged(readStreamEvent<SystemStatus>(event), ctx);
  });
  listen("channelUpdate", (event) => {

    handleChannelUpdate(readStreamEvent<ChannelUpdate>(event), ctx);
  });
  listen("loginAlert", (event) => {

    handleLoginAlert(readStreamEvent<LoginAlertView>(event), ctx);
  });
  listen("loginCheck", (event) => {

    handleLoginCheck(readStreamEvent<LoginCheckView>(event), ctx);
  });

  stream.onerror = (): void => {

    handleSseError(ctx);
  };
}

/**
 * Starts the status display: opens the status stream, ticks the stream durations each second, arms the stream's staleness check and the reconnect of a page shown
 * again, closes the stream as the page is left and opens it again as the browser restores the page, draws the iPad's tooltips, registers the actions of the
 * Overview's Copy, the header's health indicator, login alert badge and stream count, and each stream's details, and last registers the stream count.
 * @param signal - The page's signal, which owns the display's listeners on the document and the window.
 */
export function startStatusDisplay(signal: AbortSignal): void {

  const ctx: HandlerContext = {

    document,
    externals: { channelDisplayHtml, channelTable, copyToClipboard, dismissToast, dropdowns, processServiceDisplays, serviceIconHtml, showToast, updateBrowseLoginCard,
      updateRestartDialogStatus },
    state: createInitialState()
  };

  const reconnect = (): void => {

    connect(ctx);
  };

  reconnect();

  window.setInterval(() => {

    updateDurations(ctx);
  }, DURATION_TICK_MS);

  armStalenessCheck({ lastEventTime: () => ctx.state.lastStatusEventTime, reconnect });

  document.addEventListener("visibilitychange", () => {

    handleVisibilityChange(ctx, reconnect);
  }, { signal });

  closeWhileLeft({

    close: () => {

      statusStream?.close();
      statusStream = null;
    },
    reopen: () => {

      ctx.state.hiddenSince = 0;

      if(!statusStream) {

        reconnect();
      }
    },
    signal
  });

  initIPadTooltips(ctx, signal);

  registerAction(ACTIONS.copyOverviewPlaylistUrl, () => {

    copyOverviewPlaylistUrl(ctx);
  });

  registerAction(ACTIONS.toggleHealthPopover, () => {

    toggleHealthPopover(ctx);
  });

  registerAction(ACTIONS.toggleLoginAlert, () => {

    toggleLoginAlert(ctx);
  });

  registerAction(ACTIONS.toggleStreamDetails, (target) => {

    toggleStreamDetails(Number(attributeOf(target, "data-stream-id")), ctx);
  });

  registerAction(ACTIONS.toggleStreamPopover, () => {

    toggleStreamPopover(ctx);
  });

  registerStreamCount(() => Object.keys(ctx.state.streamData).length);
}
