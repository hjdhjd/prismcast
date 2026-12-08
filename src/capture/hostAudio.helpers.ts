/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hostAudio.helpers.ts: The test double of the FFmpeg child a recording's host audio encoder spawns, for the suites of the encoder and of the recording that holds it: a
 * child whose stdin and stdout are PassThrough streams, its stdin recording what the encoder wrote and its stdout carrying what a row writes as FFmpeg's output, and its
 * kill counted. The kill closes nothing, so a row closes stdout itself where the child's exit is the case.
 */

import type { HostAudioChild } from "./hostAudio.ts";
import { PassThrough } from "node:stream";

/**
 * A child double: the child the encoder holds, the bytes its stdin received, its stdout a row writes into, and how often it was killed.
 */
export interface AudioChildDouble {

  readonly child: HostAudioChild;
  kills: number;
  readonly stdin: PassThrough;
  readonly stdout: PassThrough;
  readonly written: Buffer[];
}

/**
 * Builds a child double whose stdin and stdout are PassThrough streams.
 * @returns The double.
 */
export function makeAudioChildDouble(): AudioChildDouble {

  const stdin = new PassThrough();
  const stdout = new PassThrough();
  const written: Buffer[] = [];
  const double: AudioChildDouble = { child: { kill: (): void => { double.kills++; }, stdin, stdout }, kills: 0, stdin, stdout, written };

  stdin.on("data", (chunk: Buffer) => { written.push(chunk); });

  return double;
}
