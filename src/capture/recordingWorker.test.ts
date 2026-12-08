/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * recordingWorker.test.ts: Unit tests for the pure functions and the texts of the contract the capture extension's offscreen document and its recording workers share:
 * the text a recording worker's error event rejects with, the texts a message the other realm could not read fails with, the reading of a failure's text whichever shape
 * it arrives in, and the encoders a started reply carries. The error event's text is read for a message with no trailing period, for one that already ends in one, as
 * Chrome's text for an uncaught exception does, and for an event that carries no message, as an event for a worker whose script failed to load carries none.
 *
 * The suite sits at the capture module's root beside encoder.test.ts, for the reason that suite gives: the host's program excludes the extension's directory and
 * the extension's programs include only the sources Chrome runs. The contract imports nothing but the protocol's types and reads no global of either realm, so
 * every row runs with no document and no worker.
 */

import { DOCUMENT_UNREADABLE_REQUEST_MESSAGE, RECORDING_WORKER_UNREADABLE_REPLY_MESSAGE, failureText, recordingWorkerFailureText,
  startedEncoder } from "./extension/recordingWorker/contract.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

describe("recordingWorkerFailureText", () => {

  test("composes the prefix, the message and one period for a message with no trailing period", () => {

    assert.equal(recordingWorkerFailureText("Uncaught TypeError: socket is null"), "The capture extension's recording worker failed: Uncaught TypeError: socket is null.",
      "the message closes with the period the text adds");
  });

  test("adds no second period for a message that already ends in one", () => {

    assert.equal(recordingWorkerFailureText("Uncaught Error: The capture extension could not open its recording socket."),
      "The capture extension's recording worker failed: Uncaught Error: The capture extension could not open its recording socket.",
      "the message's own period closes the text");
  });

  test("answers the silent text for an event whose message is empty", () => {

    assert.equal(recordingWorkerFailureText(""), "The capture extension's recording worker failed without a message.", "an empty message reads as none");
  });

  test("answers the silent text for an event that carries no message", () => {

    assert.equal(recordingWorkerFailureText(undefined), "The capture extension's recording worker failed without a message.", "an absent message reads as none");
  });
});

describe("the unreadable-message texts", () => {

  test("carry the phrase the host classifies a capture failure by", () => {

    // A recording or a capability question that fails on a message the other realm could not read reaches the host with one of these texts, so each must read
    // as capture infrastructure to the host's classifier.
    for(const text of [ RECORDING_WORKER_UNREADABLE_REPLY_MESSAGE, DOCUMENT_UNREADABLE_REQUEST_MESSAGE ]) {

      assert.ok(text.includes("capture extension"), "the text carries the phrase \"capture extension\": " + text);
    }
  });
});

describe("failureText", () => {

  test("reads an Error's message", () => {

    assert.equal(failureText(new Error("The capture extension's encoder refused hvc1.1.6.L153.B0.")), "The capture extension's encoder refused hvc1.1.6.L153.B0.",
      "an Error's message, unchanged");
  });

  test("stringifies anything else", () => {

    assert.equal(failureText("a thrown string"), "a thrown string", "a thrown string, as it was thrown");
    assert.equal(failureText(42), "42", "and any other value stringified");
  });
});

describe("startedEncoder", () => {

  test("carries the accepted step's bitrate mode, a hardware preference as hardware, and the audio plan unchanged", () => {

    assert.deepEqual(startedEncoder({ audio: { bitsPerSecond: 128000, encoder: "chrome" }, step: { acceleration: "prefer-hardware", bitrateMode: "constant" } }),
      { audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "constant", hardware: true });
  });

  test("reads a step with no preference as no hardware, beside a plan the host encodes", () => {

    assert.deepEqual(startedEncoder({ audio: { bitsPerSecond: 256000, encoder: "host" }, step: { acceleration: "no-preference", bitrateMode: "variable" } }),
      { audio: { bitsPerSecond: 256000, encoder: "host" }, bitrateMode: "variable", hardware: false });
  });
});
