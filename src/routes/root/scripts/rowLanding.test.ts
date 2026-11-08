/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * rowLanding.test.ts: Unit tests for the held row's geometry, which the shared reorder control reads off the page. Real drag, touch and scroll stay live checks.
 */
import { describe, test } from "node:test";
import { generateRowLandingDeclaration, readRowLanding } from "./rowLanding.ts";
import assert from "node:assert/strict";

// A short list whose middle row holds its Settings open, each row's span in the list's own heights, and what the list scrolls in, visible from 100 to 500 on screen.
const EDGES = { bottom: 500, top: 100 };
const HOMES = [ { bottom: 38, top: 0 }, { bottom: 238, top: 38 }, { bottom: 276, top: 238 } ];

/**
 * Reads the landing at a pointer's height in the list and, apart from it, in the viewport.
 * @param pointerInList - The pointer's height in the list.
 * @param pointerInViewport - The pointer's height in the viewport, away from both edges by default.
 * @returns The reading.
 */
const landingAt = (pointerInList: number, pointerInViewport = 300): { gap: number; scroll: number } => readRowLanding({ edges: EDGES, homes: HOMES, pointerInList,
  pointerInViewport });

describe("readRowLanding", () => {

  test("the landing counts the other rows' middles the pointer has reached", () => {

    assert.equal(landingAt(18).gap, 0, "above the first row's middle");
    assert.equal(landingAt(19).gap, 1, "at the first row's middle");
    assert.equal(landingAt(137).gap, 1, "above the tall row's middle");
    assert.equal(landingAt(138).gap, 2, "at the tall row's middle");
    assert.equal(landingAt(257).gap, 3, "at the last row's middle");
  });

  test("a pointer past either end of the rows lands the row at that end", () => {

    assert.equal(landingAt(-500).gap, 0);
    assert.equal(landingAt(2000).gap, HOMES.length);
  });

  test("the pointer's height in the list alone decides the landing, and its height in the viewport alone the scroll", () => {

    assert.deepEqual(landingAt(2000, 300), { gap: HOMES.length, scroll: 0 }, "a landing far down the list scrolls nothing");
    assert.equal(landingAt(0, 490).gap, 0, "a scroll at the bottom edge lands nothing");
    assert.ok(landingAt(0, 490).scroll > 0);
  });

  test("away from the edges nothing scrolls", () => {

    assert.equal(landingAt(0, 148).scroll, 0, "just inside the top's zone");
    assert.equal(landingAt(0, 300).scroll, 0);
    assert.equal(landingAt(0, 452).scroll, 0, "just inside the bottom's zone");
  });

  test("near an edge the list scrolls that way, faster the deeper the pointer goes, and no faster once it leaves", () => {

    const scrollAt = (y: number): number => landingAt(0, y).scroll;

    assert.ok(scrollAt(140) < 0, "up near the top");
    assert.ok(scrollAt(460) > 0, "down near the bottom");
    assert.ok(scrollAt(110) < scrollAt(140), "deeper is faster going up");
    assert.ok(scrollAt(490) > scrollAt(460), "deeper is faster going down");
    assert.equal(scrollAt(0), scrollAt(100), "past the top is as fast as the edge");
    assert.equal(scrollAt(2000), scrollAt(500), "past the bottom is as fast as the edge");
    assert.equal(scrollAt(100), -scrollAt(500), "both edges top out alike");
  });

  test("a list too short to clear both zones scrolls up wherever the top's zone reaches", () => {

    assert.ok(readRowLanding({ edges: { bottom: 130, top: 100 }, homes: HOMES, pointerInList: 0, pointerInViewport: 125 }).scroll < 0);
  });

  test("the declaration installs the function under the name the shared script reads", () => {

    assert.ok(generateRowLandingDeclaration().startsWith("  const readRowLanding = function readRowLanding("));
  });
});
