/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * protocol.ts: The messages PrismCast's capture extension and its host exchange, stated once as types that the host's program and the extension's program each
 * compile - the host running in Node and the extension running in Chrome.
 *
 * The conversation runs over separate channels. The host calls the extension's service worker through Puppeteer's evaluate, reaching the functions CaptureWorker
 * names. The worker relays a recording's start and stop to the offscreen document as a DocumentRequest and answers with the DocumentReply that comes back. The offscreen
 * document talks to the host's WebSocket server itself: a control connection to ws://<host>:<port>/ whose first message is the Hello carrying the launch's token,
 * and one recording socket per recording at ws://<host>:<port>/?index=<index>&token=<token>, on which every binary message is one chunk of that recording.
 *
 * Nothing here has a runtime form, because the programs share no runtime code: the extension compiles against Chrome's DOM and the host against Node, and each
 * carries the values it needs. The loopback address is the one value each side spells, so it is typed here as a literal and each side's constant is held to it by
 * its own compiler.
 */

// The address the host's server binds and the offscreen document dials. Loopback alone, so nothing beyond this machine can reach a recording.
export type CaptureHost = "127.0.0.1";

/**
 * Where the offscreen document finds its host: the port the launch's server was given, and the token every connection to that server carries.
 */
export interface HostAddress {

  readonly port: number;
  readonly token: string;
}

/**
 * The bounds a capture track is held to, in the mandatory form Chrome reads for a tab source. Holding each minimum and maximum to one value is what keeps the
 * encoder at the surface the page was emulated at rather than at whatever the window happens to be showing.
 */
export interface VideoConstraints {

  readonly mandatory: {

    readonly maxFrameRate: number;
    readonly maxHeight: number;
    readonly maxWidth: number;
    readonly minFrameRate: number;
    readonly minHeight: number;
    readonly minWidth: number;
  };
}

/**
 * One recording's settings. The index names the recording on the host's server and in the offscreen document, the tab id names the tab Chrome captures, and the
 * rest configure the recorder. The bitrates are optional because an absent value selects the recorder's own default. videoConstraints is required because it is
 * the only thing tying the encoder to the emulated surface, and a recording made without it would compose whatever the window was presenting.
 */
export interface RecordingSettings {

  readonly audio: boolean;
  readonly audioBitsPerSecond?: number;
  readonly index: number;
  readonly mimeType: string;
  readonly tabId: number;
  readonly video: boolean;
  readonly videoBitsPerSecond?: number;
  readonly videoConstraints: VideoConstraints;
}

/**
 * The first message on the control connection. It carries the launch's token, so it proves the document reached this launch's server rather than merely some
 * server listening on the port.
 */
export interface Hello {

  readonly token: string;
  readonly type: "hello";
}

/**
 * A request the worker relays to the offscreen document. The target field is what the document's listener answers to, so no other extension context takes the
 * request for its own.
 */
export type DocumentRequest = { readonly index: number; readonly target: "offscreen"; readonly type: "stop" } |
  { readonly settings: RecordingSettings; readonly streamId: string; readonly target: "offscreen"; readonly type: "start" };

/**
 * The document's answer to a request: success, or the text of the failure exactly as Chrome raised it.
 */
export type DocumentReply = { readonly error: string; readonly ok: false } | { readonly ok: true };

/**
 * The functions the service worker publishes on its global scope, which the host reaches through Puppeteer's evaluate on the worker.
 */
export interface CaptureWorker {

  // Creates the offscreen document, once, pointed at the host's server.
  connectHost(host: HostAddress): Promise<void>;

  // Starts a recording: asks Chrome for the tab's stream id, and has the offscreen document record that stream.
  startCapture(settings: RecordingSettings): Promise<void>;

  // Stops the recording an index names. A recording the document no longer holds has already stopped, so its stop succeeds.
  stopCapture(index: number): Promise<void>;
}
