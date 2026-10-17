/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * offscreen.ts: The offscreen document of PrismCast's capture extension, where every recording runs.
 *
 * This extension's recording sequence derives from puppeteer-stream by Samuel Scheit, used under the MIT license.
 *
 * The document is the extension's one long-lived context. It reads its host's address from its own URL, opens the control connection and says hello with the
 * launch's token, and then records whichever tabs the worker relays starts for. A recording's parts start and end together: the tab's media stream,
 * the socket its chunks travel on, and the MediaRecorder between them. The start's order is what lets a refused start leave nothing behind - the capture comes
 * first, the socket opens only once there is something to send on it, and the recorder starts only once the socket is open. The ending runs the same way
 * whatever ends the recording - the host's stop, the tab closing under the capture, the host closing the socket, or the recorder failing: the recorder stops,
 * every track stops, and the socket closes once every chunk has been sent, which is the host's signal that the recording is complete.
 */
import type { CaptureHost, DocumentReply, DocumentRequest, Hello, RecordingSettings } from "../protocol.ts";

// The loopback address the host's server binds, held to the protocol's literal.
const CAPTURE_HOST: CaptureHost = "127.0.0.1";

// The recorder's timeslice in milliseconds: how often the MediaRecorder hands a chunk to its socket. A recorder setting rather than a wait, at the value the
// host's capture pipeline was tuned against.
const RECORDER_TIMESLICE_MS = 20;

// The failure when a recording's socket closes or errors before it opens. It carries the phrase "capture extension", because the host classifies a capture failure
// as capture infrastructure by that phrase.
const SOCKET_REFUSED_MESSAGE = "The capture extension could not open its recording socket.";

/* Chrome's legacy constraint form, the one it reads a tab source from: the source and the track's bounds side by side under mandatory. The platform's own
 * constraint types describe only the standard form, which is why the request is built in this shape and handed over as the platform type.
 */
interface TabTrackConstraints {

  readonly mandatory: Readonly<Record<string, number | string>>;
}

// The host this document belongs to, read from the URL the worker created the document at.
const address = new URLSearchParams(location.search);
const port = address.get("port") ?? "";
const token = address.get("token") ?? "";

// The recorders still running, by index. Each leaves the map when its recording stops, so a document that lives as long as the browser holds only the
// recordings that are live.
const recorders = new Map<number, MediaRecorder>();

/* The control connection, opened as the document loads and held for the document's life. Its hello proves to the host that this launch's extension is running
 * and reached this launch's server, which is the whole of what the host's readiness gate waits on.
 */
const control = new WebSocket("ws://" + CAPTURE_HOST + ":" + port + "/");

control.addEventListener("open", () => {

  const hello: Hello = { token, type: "hello" };

  control.send(JSON.stringify(hello));
});

/**
 * Reads a failure's text, whichever shape it arrives in, so the host receives Chrome's own words.
 * @param failure - The failure.
 * @returns Its text.
 */
function failureText(failure: unknown): string {

  return (failure instanceof Error) ? failure.message : String(failure);
}

/**
 * Stops every track of a stream, which releases the tab's capture.
 * @param stream - The stream to stop.
 */
function stopTracks(stream: MediaStream): void {

  for(const track of stream.getTracks()) {

    track.stop();
  }
}

/**
 * Opens one recording's socket to the host and waits for it to open.
 * @param index - The recording the socket carries.
 * @returns The open socket.
 * @throws When the socket errors or closes before it opens.
 */
async function openSocket(index: number): Promise<WebSocket> {

  const socket = new WebSocket("ws://" + CAPTURE_HOST + ":" + port + "/?" + new URLSearchParams({ index: String(index), token }).toString());
  const { promise, reject, resolve } = Promise.withResolvers<WebSocket>();

  // A settled promise ignores what comes after, so the refusal listeners can stay for the socket's life without turning a later close into a second answer.
  const refuse = (): void => {

    reject(new Error(SOCKET_REFUSED_MESSAGE));
  };

  socket.addEventListener("close", refuse);
  socket.addEventListener("error", refuse);
  socket.addEventListener("open", () => { resolve(socket); });

  return promise;
}

/**
 * Starts one recording: the tab's stream, then its socket, then the recorder between them.
 * @param settings - The recording's settings.
 * @param streamId - The stream id the worker obtained for the recording's tab.
 * @throws Chrome's own refusal of the capture, a refused socket, or the recorder's own failure, with every track stopped in each case.
 */
async function start(settings: RecordingSettings, streamId: string): Promise<void> {

  const source = { chromeMediaSource: "tab", chromeMediaSourceId: streamId };
  const audio: TabTrackConstraints | false = settings.audio ? { mandatory: source } : false;
  const video: TabTrackConstraints | false = settings.video ? { mandatory: { ...source, ...settings.videoConstraints.mandatory } } : false;
  const stream = await navigator.mediaDevices.getUserMedia({ audio, video } as unknown as MediaStreamConstraints);

  let socket: WebSocket;

  try {

    socket = await openSocket(settings.index);
  } catch(error) {

    stopTracks(stream);

    throw error;
  }

  let recorder: MediaRecorder;

  try {

    recorder = new MediaRecorder(stream, { audioBitsPerSecond: settings.audioBitsPerSecond, mimeType: settings.mimeType,
      videoBitsPerSecond: settings.videoBitsPerSecond });
  } catch(error) {

    stopTracks(stream);
    socket.close();

    throw error;
  }

  // Every ending goes through one stop of the recorder, and the recorder's own stop event does the rest, so the ending runs the same way whatever asked for it.
  const end = (): void => {

    if(recorder.state !== "inactive") {

      recorder.stop();
    }
  };

  /* The chunks go out one at a time and in order: each send waits for the one before it, so a slow read of one chunk never lets a later chunk overtake it. A
   * chunk that cannot be read is dropped rather than allowed to stall the chunks behind it.
   */
  let sending = Promise.resolve();

  recorder.addEventListener("dataavailable", (event: BlobEvent) => {

    if(event.data.size === 0) {

      return;
    }

    const chunk = event.data;

    sending = sending.then(async (): Promise<void> => {

      const buffer = await chunk.arrayBuffer();

      if(socket.readyState === WebSocket.OPEN) {

        socket.send(buffer);
      }
    }).catch(() => {

      // The chunk is lost and the recording goes on, which is all a failed read can still be.
    });
  });

  // The recorder fires its last chunk before its stop event, so the close queued here follows every send, and the host reads the close as the recording's end.
  recorder.addEventListener("stop", () => {

    recorders.delete(settings.index);
    stopTracks(stream);

    void sending.then(() => { socket.close(); });
  });

  recorder.addEventListener("error", end);
  socket.addEventListener("close", end);

  for(const track of stream.getTracks()) {

    track.addEventListener("ended", end);
  }

  try {

    recorder.start(RECORDER_TIMESLICE_MS);
  } catch(error) {

    stopTracks(stream);
    socket.close();

    throw error;
  }

  recorders.set(settings.index, recorder);
}

/**
 * Stops one recording. A recording this document no longer holds has already stopped, which is the answer the host wanted.
 * @param index - The recording to stop.
 */
function stop(index: number): void {

  const recorder = recorders.get(index);

  if(recorder && (recorder.state !== "inactive")) {

    recorder.stop();
  }
}

/**
 * Carries out one request the worker relayed.
 * @param request - The request.
 */
async function handle(request: DocumentRequest): Promise<void> {

  switch(request.type) {

    case "start": {

      await start(request.settings, request.streamId);

      return;
    }

    case "stop": {

      stop(request.index);

      return;
    }
  }
}

chrome.runtime.onMessage.addListener((message: DocumentRequest | undefined, _sender: chrome.runtime.MessageSender,
  sendResponse: (reply: DocumentReply) => void): boolean => {

  if(message?.target !== "offscreen") {

    return false;
  }

  void handle(message).then(() => { sendResponse({ ok: true }); }, (error: unknown) => { sendResponse({ error: failureText(error), ok: false }); });

  // The answer is sent once the request settles, which Chrome allows only for a listener that says so by returning true.
  return true;
});
