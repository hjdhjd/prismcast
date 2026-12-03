/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stream.ts: The status display's start-up: the status stream it opens and reads, the timers that keep its durations and its connection current, the reconnect
 * of a page shown again, the stream's close as the page is left and its reopen as the browser restores the page, the stream list's rows drawn as its menu shows,
 * the actions of the Overview's Copy, its Hide of Get started and the stream table, and the stream count the restart dialog and the upgrade read.
 */
import type { LoginAlertView, LoginCheckView } from "../../routes/root/loginAlert.shared.ts";
import type { StatusEventType, StreamRemoval, StreamStatus, SystemStatus } from "../../streaming/statusEmitter.shared.ts";
import { applyGetStartedHidden, hideGetStarted } from "./overview.ts";
import { armStalenessCheck, closeWhileLeft, readStreamEvent } from "../kit/eventStream.ts";
import { buildStreamPopoverContent, copyOverviewAddress, createInitialState, handleChannelUpdate, handleLoginAlert, handleLoginCheck, handleOverviewFacts,
  handleSnapshot, handleSseError, handleStreamAdded, handleStreamHealthChanged, handleStreamRemoved, handleSystemStatusChanged, handleVisibilityChange,
  initIPadTooltips, streamChannelText, toggleStreamDetails, updateDurations } from "./handlers.ts";
import { channelDisplayHtml, processServiceDisplays, serviceIconHtml } from "../kit/render.ts";
import { dismissToast, showToast } from "../kit/toast.ts";
import { registerStreamCount, updateRestartDialogStatus } from "../system/restart.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ChannelUpdate } from "../../routes/config/channels/table.shared.ts";
import type { HandlerContext } from "./handlers.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { OverviewFacts } from "../../routes/root/overviewFacts.shared.ts";
import { STREAM_MENU } from "../../routes/root/streamMenu.shared.ts";
import type { SnapshotEvent } from "../../routes/streams.shared.ts";
import { announce } from "../kit/announce.ts";
import { attributeOf } from "../kit/dom.ts";
import { channelTable } from "../kit/channelTable.ts";
import { copyToClipboard } from "../kit/clipboard.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { stopStream } from "./stop.ts";
import { updateBrowseLoginCard } from "../channels/browse.ts";

/* The status display builds one context as it starts, the kit's collaborators and the Browse window's login card and the restart dialog wired as what the
 * handlers reach, and hands it to each handler as an event arrives or a control is pressed. A connect leaves the context's last status and login view standing,
 * so a reconnect's snapshot is read against what the page applied before the drop. The status stream's every event, a heartbeat among them, marks the
 * stream live for the staleness check, which opens the stream again once it has stayed quiet, and so does a page shown again after a long while hidden.
 *
 * The stream closes as the page is left, so a page the browser keeps in its back-forward cache holds no connection, and opens again as the browser restores the
 * page. A restore opens one stream whichever of its pageshow and its visibility change arrives first: the reopen clears the time the page went hidden, so the
 * visibility change after it runs no long-hidden reconnect, and opens the stream only while none stands, so a long-hidden reconnect that ran first stands alone.
 *
 * The stream count the restart dialog and the upgrade read is the count of the streams the display tracks, registered as the start-up's last act, so a start-up
 * that fails leaves the count unknown, never zero: zero is the count that starts a restart deferred for running streams. The count stays unknown until the status
 * stream's next snapshot has landed, from the display's start, the stream's error and each stream the display opens, because the display tracks only the
 * streams an event has named, and the snapshot alone names every stream running.
 */

// How often the stream durations tick, in milliseconds.
const DURATION_TICK_MS = 1000;

// The status stream, or null until the display opens it and while the page is left.
let statusStream: Nullable<EventSource> = null;

// Opens the status stream, closing the one it replaces, and hands each event's data to its handler, read as the wire type the stream sends it as. The stream
// count stands unknown until the new stream's snapshot lands.
function connect(ctx: HandlerContext): void {

  statusStream?.close();

  const stream = new EventSource("/streams/status");

  statusStream = stream;
  ctx.state.lastStatusEventTime = Date.now();
  ctx.state.streamsKnown = false;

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
  listen("overviewFacts", (event) => {

    handleOverviewFacts(readStreamEvent<OverviewFacts>(event), ctx);
  });

  stream.onerror = (): void => {

    handleSseError(ctx);
  };
}

/**
 * Starts the status display: removes Get started where this browser hid it, opens the status stream, ticks the stream durations and the Overview's running time
 * each second, arms the stream's staleness check and the reconnect of a page shown again, closes the stream as the page is left and opens it again as the
 * browser restores the page, draws the iPad's tooltips, draws the stream list's rows as its menu shows, registers the actions of the Overview's Copy, its Hide
 * and each stream's details, and last registers the stream count.
 * @param signal - The page's signal, which owns the display's listeners on the document and the window.
 */
export function startStatusDisplay(signal: AbortSignal): void {

  const ctx: HandlerContext = {

    document,
    externals: { announce, channelDisplayHtml, channelTable, copyToClipboard, dismissToast, dropdowns, processServiceDisplays, serviceIconHtml, showToast,
      updateBrowseLoginCard, updateRestartDialogStatus },
    state: createInitialState()
  };

  const reconnect = (): void => {

    connect(ctx);
  };

  applyGetStartedHidden(document);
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

  dropdowns.register(STREAM_MENU, {

    beforeShow: (menu) => {

      buildStreamPopoverContent(menu, ctx);
    }
  });

  registerAction(ACTIONS.copyOverviewAddress, (target) => {

    copyOverviewAddress(attributeOf(target, "data-address"), ctx);
  });

  registerAction(ACTIONS.hideGetStarted, () => {

    hideGetStarted(document);
  });

  registerAction(ACTIONS.toggleStreamDetails, (target) => {

    toggleStreamDetails(Number(attributeOf(target, "data-stream-id")), ctx);
  });

  // A stream's Stop asks about the stream as the display holds it, and a press on the row of a stream that has just ended asks nothing.
  registerAction(ACTIONS.stopStream, (target) => {

    const id = attributeOf(target, "data-stream-id");
    const stream = ctx.state.streamData[id];

    if(stream) {

      void stopStream({ clients: stream.clientCount, id, name: streamChannelText(stream), opener: target });
    }
  });

  registerStreamCount(() => {

    if(!ctx.state.streamsKnown) {

      throw new Error("The stream count is unknown until the status stream's next snapshot lands.");
    }

    return Object.keys(ctx.state.streamData).length;
  });
}
