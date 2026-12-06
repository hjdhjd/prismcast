/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * systemStatus.ts: The system status the SSE bus carries, composed from the browser, process and registry readings, and its emit.
 */

import { BYTES_PER_MEGABYTE, getProcessUptime } from "../utils/index.ts";
import { getBrowserInstance, getCaptureImpairment } from "../browser/chrome/browserAccess.ts";
import type { Browser } from "puppeteer-core";
import { CONFIG } from "../config/settings/configuration.ts";
import type { Nullable } from "../types/index.ts";
import type { SystemStatus } from "./statusEmitter.shared.ts";
import { emitSystemStatusChanged } from "./statusEmitter.ts";
import { getStreamCount } from "./registry.ts";

/**
 * Reads the process's own figures a system status carries: its resident memory in whole megabytes and how long it has run, in seconds. Neither moves the status
 * dedupe on its own beyond a whole megabyte, so the status a connecting page receives overlays a fresh reading of each on the one the dedupe last let through.
 * @returns The memory and the uptime.
 */
export function readProcessStatus(): Pick<SystemStatus, "memory" | "uptime"> {

  return { memory: Math.round(process.memoryUsage().rss / BYTES_PER_MEGABYTE), uptime: getProcessUptime() };
}

/**
 * The facts a system status is composed from: the browser and capture state, and the process and registry readings taken beside them. One shape, read by
 * emitCurrentSystemStatus and composed by composeSystemStatus, so the payload is a pure function of stated facts.
 */
interface SystemStatusFacts {

  // The published browser, or null when the supervisor is not in its ready state. Its connectivity is read when the status is composed.
  readonly browser: Nullable<Pick<Browser, "connected">>;

  // Whether the published browser carries the capture-impairment mark.
  readonly captureImpaired: boolean;

  // The process's resident memory, in whole megabytes.
  readonly memory: number;

  // How many pages the browser has open, zero when it was not connected or the count could not be read.
  readonly pageCount: number;

  // How many streams the registry holds, and how many it admits.
  readonly streams: SystemStatus["streams"];

  // The process's uptime, in seconds.
  readonly uptime: number;
}

/**
 * Composes the system status the SSE bus carries. A browser reads as connected only when one is published and its connection is live.
 * @param facts - The browser and capture state and the process and registry readings, read at the moment the status is composed.
 * @returns The system status.
 */
export function composeSystemStatus(facts: SystemStatusFacts): SystemStatus {

  return {

    browser: { captureImpaired: facts.captureImpaired, connected: facts.browser?.connected ?? false, pageCount: facts.pageCount },
    memory: facts.memory,
    streams: { active: facts.streams.active, limit: facts.streams.limit },
    uptime: facts.uptime
  };
}

/**
 * Computes the current system status and emits it to SSE subscribers. Called when browser state changes significantly or when streams are added/removed.
 */
export async function emitCurrentSystemStatus(): Promise<void> {

  let pageCount = 0;

  // The published browser, or null when no adapter is installed or its supervisor is not in its ready state. Connectivity and page count derive from it - there
  // is no separate browser reference to consult.
  const browser = getBrowserInstance();

  try {

    if(browser?.connected) {

      const pages = await browser.pages();

      pageCount = pages.length;
    }
  } catch(_error) {

    // Ignore errors getting page count.
  }

  /* The capture-impairment mark is read here, at compose time, beside the connectivity the composer reads, rather than as a snapshot taken before the page-count
   * await. This function is called un-awaited from many sites, so two calls can be in flight around the instant a mark lands; a pre-mark snapshot settling after
   * the mark's own emit would broadcast false over the cached true and the dedupe would honor it. Reading here makes every emit describe the state at the moment
   * consumers receive it, so the later of two racing emits is also the truer one.
   */
  emitSystemStatusChanged(composeSystemStatus({ ...readProcessStatus(), browser, captureImpaired: getCaptureImpairment() !== null, pageCount,
    streams: { active: getStreamCount(), limit: CONFIG.streaming.maxConcurrentStreams } }));
}
