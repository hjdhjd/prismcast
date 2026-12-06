/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * testing.helpers.ts: Barrel re-export for the cross-cutting testing helper modules under src/testing/. Test files import from this single entry to keep
 * import paths stable as the implementation modules evolve. The thematic submodules under src/testing/ each own one concern:
 *
 *   - browser.helpers.ts      PUPPETEER_TARGET_WAIT_TIMEOUT_MS, makeTargetWait (a Puppeteer target-wait double, shaped as Browser.waitForTarget),
 *                             CaptureBrowserDouble, makeCaptureBrowserDouble (a browser launched with the capture extension, as doubles a row drives)
 *   - capture.helpers.ts      CaptureStreamDouble, CaptureStreamDoubleOptions, makeCaptureStreamDouble (the capture stream double a real capture session owns,
 *                             a real stream answering as a healthy capture unless a row states otherwise), CaptureSessionDouble, CaptureSessionDoubleOptions,
 *                             makeCaptureSessionDouble (the capture session double every suite stands in for a real session, a healthy capture unless a row
 *                             states otherwise, recording what was wired to it and each disposal)
 *   - cdp.helpers.ts          FakeCdpSession, FakeConnection, makeFakeCdpPage, CapturedCdpCommand, CdpAnswer, CdpSessionListenerOp (puppeteer CDP stubs),
 *                             driveProtocolTimeout (Puppeteer's own protocol timeout, driven with no Chrome)
 *   - clock.helpers.ts        RowClock, rowClock (a row's test clock, seeded at an ordinary time of day, and the settle that steps it from deadline to deadline
 *                             until a provider call answers)
 *   - configLeaves.helpers.ts listConfigLeafPaths (the configuration's leaf paths, for the reactivity drift tests)
 *   - document.helpers.ts     withDocument (a happy-dom document and window installed as the process globals for a body's duration, through the settling of
 *                             the promise an async body returns), seedVideoSelector, selectedVideoId (the id of the video the page-side selection answers),
 *                             installTopLayerShim, TopLayerCall, TopLayerShim (a stand-in for the top layer happy-dom does not render),
 *                             assertTopLayerShowing (what that top layer shows, read by identity), requireElement, stubRect, toDomRect (a fixture element and
 *                             the layout rectangle happy-dom does not compute)
 *   - exec.helpers.ts         FakeExecFileResult, FakeExecFile, bufferOrStringToString, makeExecFileError, execFileFromMap, execFileAlwaysSucceeds
 *   - fetch.helpers.ts        pendingBodyFetch (a Response whose headers land at once and whose body ends only on the request signal's abort)
 *   - fn.helpers.ts           noop, flushMicrotasks
 *   - frameChain.helpers.ts   FrameChain, FrameChainLevel, FrameEvaluate, makeFrameChain (a video in a frame in a frame in the page, each frame a double
 *                             whose evaluate runs in a document of its own and whose element lookup answers the iframe element holding it)
 *   - fs.helpers.ts           TMPDIR_PREFIX, withTempDir
 *   - loggers.helpers.ts      TestLogger, CapturedLogLine, silentLog, capturingLog
 *   - mockTimers.helpers.ts   settleOnMockTimers, SettleOnMockTimersOptions (a promise settled under the runner's mock timers, the clock moved in small steps),
 *                             mockPagePauses, PauseSettle (a row's page pauses put on those timers from a fixed instant, and the settle each of its calls goes through)
 *   - mp4.helpers.ts          makeBox (one MP4 box: its exact size, its type and its payload)
 *   - narrowing.helpers.ts    firstOf, nthOf
 *   - page.helpers.ts         FakePage, FakePageOptions, PendingPageCall, makeDocumentResponse, makeFakePage (general Page surface double, its frames'
 *                             document lifecycle among it), DocumentLifecycleEvent, loadedUrlsOf (the URL of every document load a page double received),
 *                             PageRequestOptions, makePageRequest (a request double for a page's request events), PageResponseOptions, makePageResponse (a
 *                             response double for a page's response events, its body among it), isDocumentReadinessRead (whether a page function is the
 *                             page wait's read of the document's readiness), registeredScript (the script a registration hands a page's evaluateOnNewDocument)
 *   - parity.helpers.ts       assertSameShape, declareKeysOf (factory parity checks)
 *   - process.helpers.ts      assertNoUnhandledRejections, expectAt, ChildProcessDouble, ChildProcessDoubleOptions, makeChildProcessDouble (a child process a
 *                             teardown signals and waits on, recording each signal and exiting on the ones it is told to)
 *   - server.helpers.ts       closeServer (a test server's close, every open connection ended first)
 *   - status.helpers.ts       collectStreamStatuses, StreamStatusCollector (one stream's health statuses, collected until the collector is disposed)
 *   - stylesheet.helpers.ts   readStylesheetBlocks, StylesheetBlock (a stylesheet's blocks read by their braces, and the faults its braces show)
 *   - topLayer.helpers.ts     installTopLayer (the top layer stand-in the DOM tier installs on every window it builds), readTopLayer, TopLayerAnnouncement,
 *                             TopLayerReading (what a document's stand-in recorded of its announcements and holds in its top layer)
 *   - tune.helpers.ts         makeAfterSetupDeps (the collaborators a tune reaches after its setup returns), makePlayedSetupResult (the result a played
 *                             attempt's setup answers with, and its unwinding)
 *
 * Tests can import from this barrel for the common case, or from a specific submodule when they want to advertise the narrower dependency. Both styles work
 * because the barrel re-exports verbatim.
 */

export type { CaptureBrowserDouble } from "./testing/browser.helpers.ts";
export type { CaptureSessionDouble, CaptureSessionDoubleOptions, CaptureStreamDouble, CaptureStreamDoubleOptions } from "./testing/capture.helpers.ts";
export type { CapturedCdpCommand, CdpAnswer, CdpSessionListenerOp } from "./testing/cdp.helpers.ts";
export type { CapturedLogLine, TestLogger } from "./testing/loggers.helpers.ts";
export type { ChildProcessDouble, ChildProcessDoubleOptions } from "./testing/process.helpers.ts";
export type { DocumentLifecycleEvent, FakePage, FakePageOptions, PageRequestOptions, PageResponseOptions, PendingPageCall } from "./testing/page.helpers.ts";
export type { FakeExecFile, FakeExecFileResult } from "./testing/exec.helpers.ts";
export type { FrameChain, FrameChainLevel, FrameEvaluate } from "./testing/frameChain.helpers.ts";
export type { PauseSettle, SettleOnMockTimersOptions } from "./testing/mockTimers.helpers.ts";
export type { RowClock } from "./testing/clock.helpers.ts";
export type { StreamStatusCollector } from "./testing/status.helpers.ts";
export type { StylesheetBlock } from "./testing/stylesheet.helpers.ts";
export type { TopLayerAnnouncement, TopLayerReading } from "./testing/topLayer.helpers.ts";
export type { TopLayerCall, TopLayerShim } from "./testing/document.helpers.ts";
export { FakeCdpSession, FakeConnection } from "./testing/cdp.helpers.ts";
export { PUPPETEER_TARGET_WAIT_TIMEOUT_MS, makeCaptureBrowserDouble, makeTargetWait } from "./testing/browser.helpers.ts";
export { TMPDIR_PREFIX, withTempDir } from "./testing/fs.helpers.ts";
export { assertNoUnhandledRejections, expectAt, makeChildProcessDouble } from "./testing/process.helpers.ts";
export { assertSameShape, declareKeysOf } from "./testing/parity.helpers.ts";
export { assertTopLayerShowing, installTopLayerShim, requireElement, seedVideoSelector, selectedVideoId, stubRect, toDomRect,
  withDocument } from "./testing/document.helpers.ts";
export { bufferOrStringToString, execFileAlwaysSucceeds, execFileFromMap, makeExecFileError } from "./testing/exec.helpers.ts";
export { capturingLog, silentLog } from "./testing/loggers.helpers.ts";
export { collectStreamStatuses } from "./testing/status.helpers.ts";
export { firstOf, nthOf } from "./testing/narrowing.helpers.ts";
export { flushMicrotasks, noop } from "./testing/fn.helpers.ts";
export { installTopLayer, readTopLayer } from "./testing/topLayer.helpers.ts";
export { isDocumentReadinessRead, loadedUrlsOf, makeDocumentResponse, makeFakePage, makePageRequest, makePageResponse, registeredScript } from
  "./testing/page.helpers.ts";
export { closeServer } from "./testing/server.helpers.ts";
export { listConfigLeafPaths } from "./testing/configLeaves.helpers.ts";
export { makeBox } from "./testing/mp4.helpers.ts";
export { makeCaptureSessionDouble, makeCaptureStreamDouble } from "./testing/capture.helpers.ts";
export { makeFrameChain } from "./testing/frameChain.helpers.ts";
export { driveProtocolTimeout, makeFakeCdpPage } from "./testing/cdp.helpers.ts";
export { pendingBodyFetch } from "./testing/fetch.helpers.ts";
export { mockPagePauses, settleOnMockTimers } from "./testing/mockTimers.helpers.ts";
export { makeAfterSetupDeps, makePlayedSetupResult } from "./testing/tune.helpers.ts";
export { readStylesheetBlocks } from "./testing/stylesheet.helpers.ts";
export { rowClock } from "./testing/clock.helpers.ts";
