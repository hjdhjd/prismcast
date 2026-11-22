/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * status.test.ts: Unit tests for the client-side status display script generator. The module exports a single function that returns an HTML <script> block
 * containing the SSE handlers for stream and system status, the streams table renderer, and the popover/tooltip support code. We test the generated string for
 * structural properties - presence of expected SSE event handlers, render functions, and helpers - without executing the script in any DOM runtime.
 */
import { BITRATE_MODE_LABELS, BITS_PER_MEGABIT } from "../../../utils/index.ts";
import { HARDWARE_ACCELERATION_GLYPH, HARDWARE_ACCELERATION_TITLE, formatCaptureCodecLabel } from "../../../streaming/codec.ts";
import { describe, test } from "node:test";
import { HANDLER_FUNCTIONS } from "./status.handlers.ts";
import assert from "node:assert/strict";
import { clientEscapeHtml } from "./clientEscape.ts";
import { generateBadge } from "../../components.ts";
import { generateStatusScript } from "./status.ts";
import vm from "node:vm";

// The line of an emitted script that declares a registered constant, asserted present so a constant the registry stopped emitting fails here by its name.
function declarationOf(script: string, name: string): string {

  const declaration = script.split("\n").find((line) => line.startsWith("const " + name + " = "));

  assert.ok(declaration, "the emitted script declares " + name);

  return declaration;
}

describe("generateStatusScript", () => {

  test("returns a non-empty <script>...</script> block", () => {

    const script = generateStatusScript();

    assert.equal(typeof script, "string");
    assert.ok(script.length > 1000, "script should be substantial; got " + String(script.length));
    assert.match(script, /^<script>/);
    assert.match(script, /<\/script>$/);
  });

  test("does not produce template-literal artifacts", () => {

    const script = generateStatusScript();

    assert.doesNotMatch(script, /\$\{undefined\}/);
    assert.doesNotMatch(script, /\[object Object\]/);
  });

  test("declares the SSE EventSource for /streams/status", () => {

    // The status script subscribes to /streams/status. The EventSource construction is the binding point that drives every subsequent stream/system update.
    const script = generateStatusScript();

    assert.match(script, /new EventSource\(['"]\/streams\/status['"]\)/);
    assert.match(script, /function connectStatusSSE\(/);
  });

  test("registers handlers for the documented SSE event types", () => {

    // Each event the page reacts to must have a handler wired, or the page never hears it. A channel row's health and sign-in state changes reach the page as
    // channelUpdate patches built by healthBridge rather than as an event of their own.
    const script = generateStatusScript();
    const events = [ "heartbeat", "snapshot", "streamAdded", "streamRemoved", "streamHealthChanged", "systemStatusChanged", "channelUpdate", "loginAlert",
      "loginCheck" ];

    for(const event of events) {

      const re = new RegExp("on\\(['\"]" + event + "['\"]");

      assert.match(script, re, "should register handler for SSE event " + event);
    }
  });

  test("renders streams via renderStreamsTable and provides scheduling wrappers", () => {

    // renderStreamsTable does the full rebuild path. scheduleTableRender / schedulePopoverRender batch updates within a single rAF so multiple SSE events in
    // rapid succession produce one DOM write rather than back-to-back rebuilds.
    const script = generateStatusScript();

    assert.match(script, /function renderStreamsTable\(/);
    assert.match(script, /function scheduleTableRender\(/);
    assert.match(script, /function schedulePopoverRender\(/);
    assert.match(script, /requestAnimationFrame/);
  });

  test("provides updateStreamRow as the targeted-update path", () => {

    // updateStreamRow is the targeted update path that avoids destroying image elements between health ticks. It must coexist with renderStreamsTable.
    const script = generateStatusScript();

    assert.match(script, /function updateStreamRow\(/);
  });

  test("declares helper formatters for duration, bytes, time, time-ago, and last-issue", () => {

    // formatClients reuses the module-scope clientTypeLabels map; the remaining formatters are pure numeric and string transforms. Their presence locks the
    // public surface that the SSE handlers depend on. Patterns are loose on the parameter close-paren because Node's strip-types replaces TypeScript annotations
    // with whitespace, so the emitted-script source has padding between the parameter name and ")".
    const script = generateStatusScript();

    assert.match(script, /function formatDuration\(seconds\b/);
    assert.match(script, /function formatBytes\(bytes\b/);
    assert.match(script, /function formatTime\(isoString\b/);
    assert.match(script, /function formatTimeAgo\(ts\b/);
    assert.match(script, /function formatLastIssue\(s\b/);
    assert.match(script, /function formatAutoRecovery\(s\b/);
    assert.match(script, /function formatClients\(s\b/);
  });

  test("declares the recovering-level label resolver with a case arm per ladder level and the level >= 4 branch", () => {

    // getRecoveringLabel is the level-based mapping for in-progress recovery. Its switch has a case arm for each of the escalation ladder's levels 1, 2, and 3,
    // and its default holds a level >= 4 branch for levels past the ladder's maximum. We confirm each case arm and the level >= 4 branch are present in source.
    // The parameter regex is loose to tolerate the type-annotation-to-whitespace substitution Node's strip-types performs.
    const script = generateStatusScript();

    assert.match(script, /function getRecoveringLabel\(level\b/);
    assert.match(script, /case 1:/);
    assert.match(script, /case 2:/);
    assert.match(script, /case 3:/);
    assert.match(script, /level >= 4/);
  });

  test("exposes the popover toggles, copy URL helper, and restart status callback on window", () => {

    // toggleStreamPopover is triggered by the project-wide action dispatcher via data-click-action on the header stream-count button, toggleHealthPopover from
    // the header's health indicator, and copyOverviewPlaylistUrl is dispatched the same way from the Quick Start copy button. updateRestartDialogStatus is
    // referenced by the streamRemoved handler to advance a deferred restart, via ctx.externals.updateRestartDialogStatus?.(). The optional-chain expression
    // encodes "call only if present" semantics.
    const script = generateStatusScript();

    assert.match(script, /window\.toggleStreamPopover\s*=/);
    assert.match(script, /window\.toggleHealthPopover\s*=/);
    assert.match(script, /window\.copyOverviewPlaylistUrl\s*=/);
    assert.match(script, /externals\.updateRestartDialogStatus\?\.\(\)/);
  });

  test("reads the Browse window's login card hook through a guarded getter and hands it each login check view", () => {

    // channels.ts binds updateBrowseLoginCard on window, and the loginCheck handler hands it each view through ctx.externals.updateBrowseLoginCard?.(data). The
    // getter reads the binding each time the handler reaches for the hook, and its typeof guard answers undefined on a page without the channels script, so
    // the optional call skips it there.
    const script = generateStatusScript();

    assert.match(script, /get updateBrowseLoginCard\(\) \{ return \(typeof updateBrowseLoginCard !== 'undefined'\) \? updateBrowseLoginCard : undefined; \}/);
    assert.match(script, /externals\.updateBrowseLoginCard\?\.\(data\)/);
  });

  test("publishes the active stream count on window as a getter over the live state", () => {

    /* config.ts's restart dialog and upgrade flow both read the active stream count from this channel, and config.ts's script is emitted first on the page, so
     * the channel has to exist by the time either of them runs. A substring assertion proves the channel is emitted and that it is defined as a getter over
     * state.streamData rather than a value captured once; it cannot prove the number it yields is right, which is what the dom-runtime consumption assertions cover
     * from the other side.
     */
    const script = generateStatusScript();

    assert.match(script, /Object\.defineProperty\(window, ['"]activeStreamCount['"]/);
    assert.match(script, /get: \(\) => Object\.keys\(state\.streamData\)\.length/);
  });

  test("registers the staleness watchdog at 45-second intervals for SSE reconnect", () => {

    // The status SSE has a 45-second staleness check that reconnects if no event arrives within the window. The interval must be present.
    const script = generateStatusScript();

    assert.match(script, /lastStatusEventTime/);
    assert.match(script, /45000/, "45-second staleness interval");
    assert.match(script, /setInterval\(/);
  });

  test("registers the visibilitychange listener for hidden-page reconnection", () => {

    // When the page returns from being hidden for >30s, the script reconnects to status SSE and re-activates the current tab.
    const script = generateStatusScript();

    assert.match(script, /document\.addEventListener\(['"]visibilitychange['"]/);
    assert.match(script, /document\.hidden/);
  });

  test("routes channelUpdate patches through the channelTable namespace", () => {

    // handleChannelUpdate is the sole client entry point for channel row changes - both snapshot catch-up (data.channelPatch) and live events flow through
    // channelTable.applyPatch. There are no client-side composers of row state to assert; that is the rule healthBridge enforces server-side.
    const script = generateStatusScript();

    assert.match(script, /function handleChannelUpdate\(/);
    assert.match(script, /channelTable\.applyPatch/);
  });

  test("starts the 1-second duration update interval at the bottom of the script", () => {

    // updateDurations is invoked every second to refresh on-screen stream durations. The setInterval call is required for the live counter to advance.
    // The call passes the context explicitly via an arrow trampoline (setInterval(() => updateDurations(ctx), 1000)) because the handler takes ctx rather than
    // reading from module-scope state.
    const script = generateStatusScript();

    assert.match(script, /setInterval\(\(\) => updateDurations\(ctx\),\s*1000\)/);
  });

  test("ships the badge builder and its serializer, which run in the browser with the client escaper alone", () => {

    /* The stream table draws its badges through the server's own builder, which the registry ships with the serializer it calls. Their sources run here in a bare
     * context holding the client escaper as escapeHtml and nothing else - the one binding the browser lends them - so a builder that reached for any other
     * helper would throw here as it would in the browser, while a Node row calling the imported builder would pass.
     */
    const sourceOf = (name: string): string => {

      const fn = HANDLER_FUNCTIONS.find((candidate) => candidate.name === name);

      assert.ok(fn, "the registry ships " + name);

      return fn.toString();
    };
    const run = (call: string): unknown => vm.runInNewContext(sourceOf("serializeAttrs") + "\n" + sourceOf("generateBadge") + "\n" + call,
      { escapeHtml: clientEscapeHtml });

    assert.equal(run("generateBadge('Native', { title: 'Native HLS', variant: 'flag' })"), generateBadge("Native", { title: "Native HLS", variant: "flag" }),
      "the shipped builder draws the native badge the server's builder draws");
    assert.equal(run("generateBadge('⚡ <h264>', { title: 'Hardware accelerated', variant: 'flag' })"),
      generateBadge("⚡ <h264>", { title: "Hardware accelerated", variant: "flag" }), "the shipped builder draws and escapes the hardware badge as the server does");

    const script = generateStatusScript();

    assert.match(script, /function generateBadge\(/, "the emitted script declares the badge builder");
    assert.match(script, /function serializeAttrs\(/, "the emitted script declares the attribute serializer");
  });

  test("ships the codec label composer and declares the hardware-acceleration constants it and the badges read, from the server's own values", () => {

    /* The capture codec label's composer ships by its source and reads the glyph by its exported name, so the emitted script has to declare that name ahead of
     * it. The composer runs here in a bare context holding only the declarations the emitted script carries, so a constant the registry stopped emitting throws
     * here as it would at the browser's first render, while a Node row calling the imported composer would pass.
     */
    const script = generateStatusScript();
    const composer = HANDLER_FUNCTIONS.find((candidate) => candidate.name === "formatCaptureCodecLabel");

    assert.ok(composer, "the registry ships formatCaptureCodecLabel");
    assert.match(script, /function formatCaptureCodecLabel\(/, "the emitted script declares the codec label composer");
    assert.equal(declarationOf(script, "HARDWARE_ACCELERATION_GLYPH"), "const HARDWARE_ACCELERATION_GLYPH = " + JSON.stringify(HARDWARE_ACCELERATION_GLYPH) + ";",
      "the emitted glyph is the server's");
    assert.equal(declarationOf(script, "HARDWARE_ACCELERATION_TITLE"), "const HARDWARE_ACCELERATION_TITLE = " + JSON.stringify(HARDWARE_ACCELERATION_TITLE) + ";",
      "the emitted title is the server's");

    const run = (call: string): unknown => vm.runInNewContext([ declarationOf(script, "HARDWARE_ACCELERATION_GLYPH"),
      declarationOf(script, "HARDWARE_ACCELERATION_TITLE"), composer.toString(), call ].join("\n"));

    assert.equal(run("formatCaptureCodecLabel('HEVC', true)"), formatCaptureCodecLabel("HEVC", true),
      "the shipped composer marks an accelerated codec as the server's does");
    assert.equal(run("formatCaptureCodecLabel('H264', false)"), formatCaptureCodecLabel("H264", false),
      "and names a codec encoded in software as the server's does");
  });

  test("ships the megabit formatter and declares the constant its body reads, so the stream detail's rate reads in the browser as the log's does", () => {

    /* The stream detail's native suffix formats its rate through the server's own formatter, which ships by its source and reads BITS_PER_MEGABIT by its exported
     * name. The source run here is the text the emitted script carries, in a bare context holding only the declaration the emitted script makes for it, so a
     * constant the registry stopped emitting or a body reaching for a binding the browser lacks throws here as it would at the browser's first render.
     */
    const script = generateStatusScript();
    const formatter = HANDLER_FUNCTIONS.find((candidate) => candidate.name === "formatMegabits");

    assert.ok(formatter, "the registry ships formatMegabits");
    assert.ok(script.includes(formatter.toString()), "the emitted script carries the formatter's source");
    assert.equal(declarationOf(script, "BITS_PER_MEGABIT"), "const BITS_PER_MEGABIT = " + JSON.stringify(BITS_PER_MEGABIT) + ";",
      "the emitted unit is the server's");

    const run = (call: string): unknown => vm.runInNewContext([ declarationOf(script, "BITS_PER_MEGABIT"), formatter.toString(), call ].join("\n"));

    assert.equal(run("formatMegabits(5000000)"), "5 Mbps", "the shipped formatter reads a whole rate without a decimal");
    assert.equal(run("formatMegabits(12500000)"), "12.5 Mbps", "and any other rate with one");
  });

  test("ships the capture rate formatter and declares the labels its body reads, so the stream detail names a capture's rate in the browser as the log does", () => {

    /* The stream detail's capture codec names the capture's rate through the server's own formatter, which ships by its source, calls the shipped megabit
     * formatter and reads BITRATE_MODE_LABELS by its exported name. The sources run here are the texts the emitted script carries, in a bare context holding only
     * the declarations the emitted script makes for them, so a label map the registry stopped emitting or a body reaching for a binding the browser lacks throws
     * here as it would at the browser's first render.
     */
    const script = generateStatusScript();
    const formatter = HANDLER_FUNCTIONS.find((candidate) => candidate.name === "formatCaptureRate");
    const megabits = HANDLER_FUNCTIONS.find((candidate) => candidate.name === "formatMegabits");

    assert.ok(formatter, "the registry ships formatCaptureRate");
    assert.ok(megabits, "beside the megabit formatter its body calls");
    assert.ok(script.includes(formatter.toString()), "the emitted script carries the formatter's source");
    assert.equal(declarationOf(script, "BITRATE_MODE_LABELS"), "const BITRATE_MODE_LABELS = " + JSON.stringify(BITRATE_MODE_LABELS) + ";",
      "the emitted labels are the server's");

    const run = (call: string): unknown => vm.runInNewContext([ declarationOf(script, "BITRATE_MODE_LABELS"), declarationOf(script, "BITS_PER_MEGABIT"),
      megabits.toString(), formatter.toString(), call ].join("\n"));

    assert.equal(run("formatCaptureRate(12000000, 'constant')"), "12 Mbps CBR", "the shipped formatter names a constant rate as the log does");
    assert.equal(run("formatCaptureRate(12500000, 'variable')"), "12.5 Mbps VBR", "and a variable one");
  });

  test("returns identical output across calls (pure derivation)", () => {

    assert.equal(generateStatusScript(), generateStatusScript());
  });

  test("balances parentheses across the entire generated script", () => {

    const script = generateStatusScript();
    const opens = (script.match(/\(/g) ?? []).length;
    const closes = (script.match(/\)/g) ?? []).length;

    assert.equal(opens, closes, "paren balance (opens=" + String(opens) + ", closes=" + String(closes) + ")");
  });
});
