/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * worker.ts: The service worker of PrismCast's capture extension, the one extension context the host evaluates in.
 *
 * This extension's recording sequence derives from puppeteer-stream by Samuel Scheit, used under the MIT license.
 *
 * The worker holds nothing the host depends on. Chrome stops an idle service worker and starts it again on the next event, so everything that has to outlive one
 * worker - the host's address, the control connection, every recording - lives in the offscreen document, which the worker creates once and hands the address
 * to in the document's own URL. What the worker does itself is what only a worker can do: chrome.tabCapture.getMediaStreamId, which names the tab to capture by
 * its id, and the relay of each start and stop to the document. Every chrome.tabs call the host makes runs here too, through the same evaluate, so the host
 * needs no extension page to speak through.
 */
import type { CaptureWorker, DocumentReply, DocumentRequest, HostAddress, RecordingSettings } from "../protocol.ts";

// The offscreen document's page, relative to the extension's root.
const OFFSCREEN_DOCUMENT = "offscreen.html";

// The failures this worker raises itself. Each carries the phrase "capture extension", because the host classifies a capture failure as capture infrastructure by
// that phrase, which earns the browser a re-verification rather than blaming the stream.
const DOCUMENT_ABSENT_MESSAGE = "The capture extension's offscreen document is not open.";
const DOCUMENT_SILENT_MESSAGE = "The capture extension's offscreen document did not answer.";
const TAB_CAPTURE_REFUSED_MESSAGE = "Chrome refused the capture extension's tab capture without saying why.";

// The creation in flight, held so concurrent connects share one createDocument call, since Chrome refuses a second document.
let creating: Promise<void> | null = null;

/**
 * Reports whether the offscreen document is open, read through the runtime's own registry of the extension's contexts.
 * @returns True when the document is open.
 */
async function documentOpen(): Promise<boolean> {

  return (await chrome.runtime.getContexts({ contextTypes: ["OFFSCREEN_DOCUMENT"] })).length > 0;
}

/**
 * Creates the offscreen document pointed at the host, unless it is already open.
 * @param host - The host's port and the launch's token, carried into the document through its URL.
 */
async function connectHost(host: HostAddress): Promise<void> {

  creating ??= (async (): Promise<void> => {

    if(await documentOpen()) {

      return;
    }

    await chrome.offscreen.createDocument({

      justification: "PrismCast records a tab's media stream and sends it to its own server on this machine.",
      reasons: ["USER_MEDIA"],
      url: OFFSCREEN_DOCUMENT + "?" + new URLSearchParams({ port: String(host.port), token: host.token }).toString()
    });
  })();

  try {

    await creating;
  } finally {

    creating = null;
  }
}

/**
 * Asks Chrome for the stream id of one tab. The callback form is the one measured against this Chrome, and it reports a refusal through
 * chrome.runtime.lastError, whose text is passed on unchanged so the host reads Chrome's own words.
 * @param targetTabId - The tab to capture.
 * @returns The stream id the offscreen document opens the capture with.
 */
async function mediaStreamId(targetTabId: number): Promise<string> {

  const { promise, reject, resolve } = Promise.withResolvers<string>();

  chrome.tabCapture.getMediaStreamId({ targetTabId }, (streamId: string) => {

    const failure = chrome.runtime.lastError;

    if(failure) {

      reject(new Error(failure.message ?? TAB_CAPTURE_REFUSED_MESSAGE));

      return;
    }

    resolve(streamId);
  });

  return promise;
}

/**
 * Relays one request to the offscreen document and turns its answer into an outcome: a reply carrying an error rejects with that error's text unchanged.
 * @param request - The request to relay.
 */
async function relay(request: DocumentRequest): Promise<void> {

  const reply = await chrome.runtime.sendMessage<DocumentRequest, DocumentReply | undefined>(request);

  if(!reply) {

    throw new Error(DOCUMENT_SILENT_MESSAGE);
  }

  if(!reply.ok) {

    throw new Error(reply.error);
  }
}

/**
 * Starts a recording: the stream id for the tab, then the document's capture of it.
 * @param settings - The recording's settings.
 */
async function startCapture(settings: RecordingSettings): Promise<void> {

  if(!(await documentOpen())) {

    throw new Error(DOCUMENT_ABSENT_MESSAGE);
  }

  await relay({ settings, streamId: await mediaStreamId(settings.tabId), target: "offscreen", type: "start" });
}

/**
 * Stops a recording. With no document open there is no recording left to stop, so the stop succeeds.
 * @param index - The recording to stop.
 */
async function stopCapture(index: number): Promise<void> {

  if(!(await documentOpen())) {

    return;
  }

  await relay({ index, target: "offscreen", type: "stop" });
}

const worker: CaptureWorker = { connectHost, startCapture, stopCapture };

Object.assign(globalThis, worker);
