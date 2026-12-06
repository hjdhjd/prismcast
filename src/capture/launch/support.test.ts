/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * support.test.ts: Unit tests for the capability question asked of the capture extension: the query the worker is evaluated with, and each shape the
 * extension's reply can take - the answer, a failure the extension reported, and a failure the worker raised itself.
 *
 * The extension is a double whose evaluate records the function's source and its argument and answers with the row's scripted reply, so the rows read what the
 * worker was asked without a browser.
 */

import type { CaptureExtension, SupportReply } from "../index.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readHardwareSupport } from "./support.ts";

// The capture every row asks about.
const QUERY = { bitrate: 15000000, codec: "hvc1.1.6.L123.B0", frameRate: 60, height: 1080, width: 1920 };

// The bound a row hands the question. Nothing aborts it; the first row reads that the question was asked under it.
const BOUND = new AbortController().signal;

/**
 * Builds an extension double answering the capability question.
 * @param answer - What the worker's evaluate answers with, or rejects with when it is an Error.
 * @returns The double and the record of what it was asked, and under which signal.
 */
function makeExtension(answer: Error | SupportReply): { asked: { argument: unknown; signal: AbortSignal; source: string }[]; extension: CaptureExtension } {

  const asked: { argument: unknown; signal: AbortSignal; source: string }[] = [];

  const extension = {

    evaluate: async (signal: AbortSignal, func: unknown, argument: unknown): Promise<SupportReply> => {

      asked.push({ argument, signal, source: String(func) });

      if(answer instanceof Error) {

        throw answer;
      }

      return answer;
    },
    lifetime: new AbortController().signal
  } as unknown as CaptureExtension;

  return { asked, extension };
}

describe("readHardwareSupport", () => {

  test("asks the worker's capability relay with the codec string and the capture, and answers the extension's support", async () => {

    const { asked, extension } = makeExtension({ ok: true, support: { hardware: true, supported: true } });

    assert.deepEqual(await readHardwareSupport({ ...QUERY, extension, signal: BOUND }), { hardware: true, supported: true }, "the extension's answer, unchanged");
    assert.equal(asked.length, 1, "the worker was asked once");
    assert.ok(asked[0]?.source.includes("hardwareSupport"), "through its capability relay");
    assert.deepEqual(asked[0]?.argument, QUERY, "with the codec string and the capture, and nothing of the host's own");
    assert.equal(asked[0].signal, BOUND, "under the caller's own bound");
  });

  test("rejects with the extension's failure text when the reply carries one", async () => {

    const { extension } = makeExtension({ error: "Failed to execute 'isConfigSupported' on 'VideoEncoder': Invalid codec.", ok: false });

    await assert.rejects(readHardwareSupport({ ...QUERY, extension, signal: BOUND }),
      { message: "Failed to execute 'isConfigSupported' on 'VideoEncoder': Invalid codec." }, "the extension's text is the rejection's");
  });

  test("passes a failure the worker raised on unchanged", async () => {

    const absent = new Error("The capture extension's offscreen document is not open.");
    const { extension } = makeExtension(absent);

    await assert.rejects(readHardwareSupport({ ...QUERY, extension, signal: BOUND }), (error: unknown) => error === absent,
      "the worker's own failure is the rejection");
  });
});
