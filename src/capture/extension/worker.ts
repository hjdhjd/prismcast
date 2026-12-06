/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * worker.ts: The service worker of PrismCast's capture extension, the one extension context the host evaluates in.
 *
 * This extension's recording sequence derives from puppeteer-stream by Samuel Scheit, used under the MIT license.
 *
 * The worker holds nothing the host depends on. Chrome stops an idle service worker and starts it again on the next event, so everything that has to outlive one
 * worker - the host's address, the control connection, every recording - lives in the offscreen document, which the worker creates once and hands the address
 * to in the document's own URL. What the worker does itself is what only a worker can do: chrome.tabCapture.getMediaStreamId, which names the tab to capture by
 * its id, and the relay of each start, each stop and each capability question to the document. Every chrome.tabs and chrome.windows call the host makes runs
 * here too, through the same evaluate, so the host needs no extension page to speak through.
 */

import type { CaptureWorker, DocumentReply, DocumentRequest, HardwareSupportQuery, HostAddress, RecordingSettings, ResolvedEncoder, StartReply,
  SupportReply } from "../protocol.ts";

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
 * Asks Chrome for the stream id of one tab. A refusal's text is passed on unchanged, so the host reads Chrome's own words, and a refusal that carries no text
 * is given this worker's own, which names the capture extension.
 * @param targetTabId - The tab to capture.
 * @returns The stream id the offscreen document opens the capture with.
 */
async function mediaStreamId(targetTabId: number): Promise<string> {

  try {

    return await chrome.tabCapture.getMediaStreamId({ targetTabId });
  } catch(error) {

    const message = (error instanceof Error) ? error.message : "";

    throw new Error((message.length > 0) ? message : TAB_CAPTURE_REFUSED_MESSAGE);
  }
}

/**
 * Relays one request to the offscreen document and hands back the document's reply.
 * @param request - The request to relay.
 * @returns The document's reply.
 * @throws When the document did not answer.
 */
async function relay<Reply extends DocumentReply | StartReply | SupportReply>(request: DocumentRequest): Promise<Reply> {

  const reply = await chrome.runtime.sendMessage<DocumentRequest, Reply | undefined>(request);

  if(!reply) {

    throw new Error(DOCUMENT_SILENT_MESSAGE);
  }

  return reply;
}

/**
 * Relays a start and turns the document's reply into its outcome: the encoder the document resolved, or a rejection carrying the reply's error text unchanged.
 * @param request - The start to relay.
 * @returns The encoder the document resolved for the recording's video.
 */
async function relayStart(request: Extract<DocumentRequest, { type: "start" }>): Promise<ResolvedEncoder> {

  const reply = await relay<StartReply>(request);

  if(!reply.ok) {

    throw new Error(reply.error);
  }

  return reply.encoder;
}

/**
 * Relays a stop and turns the document's reply into its outcome: a reply carrying an error rejects with that error's text unchanged.
 * @param request - The stop to relay.
 */
async function relayStop(request: Extract<DocumentRequest, { type: "stop" }>): Promise<void> {

  const reply = await relay<DocumentReply>(request);

  if(!reply.ok) {

    throw new Error(reply.error);
  }
}

/**
 * Asks the offscreen document the capability question, and hands its reply back to the host unchanged.
 * @param query - The codec string and the capture it would encode.
 * @returns The document's reply.
 */
async function hardwareSupport(query: HardwareSupportQuery): Promise<SupportReply> {

  if(!(await documentOpen())) {

    throw new Error(DOCUMENT_ABSENT_MESSAGE);
  }

  return relay<SupportReply>({ ...query, target: "offscreen", type: "hardwareSupport" });
}

/**
 * Starts a recording: the stream id for the tab, then the document's capture of it.
 * @param settings - The recording's settings.
 * @returns The encoder the document resolved for the recording's video.
 */
async function startCapture(settings: RecordingSettings): Promise<ResolvedEncoder> {

  if(!(await documentOpen())) {

    throw new Error(DOCUMENT_ABSENT_MESSAGE);
  }

  return relayStart({ settings, streamId: await mediaStreamId(settings.tabId), target: "offscreen", type: "start" });
}

/**
 * Stops a recording. With no document open there is no recording left to stop, so the stop succeeds.
 * @param index - The recording to stop.
 */
async function stopCapture(index: number): Promise<void> {

  if(!(await documentOpen())) {

    return;
  }

  await relayStop({ index, target: "offscreen", type: "stop" });
}

const worker: CaptureWorker = { connectHost, hardwareSupport, startCapture, stopCapture };

Object.assign(globalThis, worker);
