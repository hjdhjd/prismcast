/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fullscreen.helpers.ts: Test-only doubles the fullscreen ladder's suite and the ensurePlayback suite share: a context whose evaluate files each callback it is
 * handed under a needle that callback alone carries in its source text, a page recording its clicks, keystrokes and stylesheets with the handles its lookups
 * answer, and the profile a row tunes with. Excluded from the build emit by the *.helpers.ts pattern in tsconfig.build.json.
 */

import type { Frame, Page } from "puppeteer-core";
import type { Nullable, ResolvedSiteProfile } from "../../../types/index.ts";
import type { TestClock } from "homebridge-plugin-utils/testing";
import { firstOf } from "../../../testing.helpers.ts";

/* The needle each in-page callback alone carries in its source text, and the timeline entry the double files it under. A needle shared between callbacks would
 * file one under another's entry, so the double refuses a source that carries other than exactly one of them. The styling pass is recorded apart by its priority
 * argument rather than here, so the escalation's important pass reads apart from an attempt's basic one. A callback carrying none of them, as a fullscreen
 * request's would, is refused too, so a row reading a whole timeline shows where the ladder stopped.
 */
const CALLBACK_NEEDLES: readonly (readonly [ needle: string, entry: string ])[] = [

  [ "showPopover", "styles" ],
  [ "?.removeAttribute(\"popover\")", "lowering" ],
  [ "innerWidth", "verify" ],
  [ "video.load()", "reload" ],
  [ "?.readyState ?? -1", "ready" ],
  [ "video.play()", "play" ],
  [ "__volumeLocked", "lock" ]
];

// An in-page callback the sequence handed to evaluate, with the arguments it carried and the timeline entry the double filed it under.
export interface CapturedCallback {

  readonly args: unknown[];
  readonly callback: (...args: unknown[]) => unknown;
  readonly entry: string;
}

// A handle a page lookup answers, counting its disposals, so a row can read that the sequence releases what it looked up.
interface CountedHandle {

  disposals: number;
  readonly dispose: () => Promise<void>;
}

/**
 * Builds a handle whose dispose counts itself.
 * @returns The handle.
 */
export function makeCountedHandle(): CountedHandle {

  const handle: CountedHandle = { disposals: 0, dispose: async (): Promise<void> => { handle.disposals++; } };

  return handle;
}

/**
 * Builds the profile a row tunes with.
 * @param overrides - The profile fields the row cares about.
 * @returns The profile.
 */
export function makeProfile(overrides: Partial<ResolvedSiteProfile> = {}): ResolvedSiteProfile {

  return { ...overrides } as unknown as ResolvedSiteProfile;
}

/**
 * Builds the context double. Its evaluate files each callback under the needle that callback alone carries, which is how one double serves the lowering, the
 * styling, the verification reads, a level-2 recovery's reload and readiness reads, and the volume lock without the production code needing a test-only branch.
 * @param timeline - The shared ordering record.
 * @param options - The scripted answers.
 * @param options.captured - Receives every callback with its arguments, so a row can replay the steps against a fixture instead of only recording that they ran.
 * @param options.held - A promise per timeline entry that the entry's answer waits on, so a row can keep one step of a sequence in flight. Defaults to none.
 * @param options.readyStates - What each read of the reloaded video's ready state answers, in order, each a state or a promise of one, so a row can leave a
 *   read unanswered. A read past the list's end answers 0, a video that never readies. Defaults to none.
 * @param options.rejects - An error per timeline entry that the entry's step rejects with in place of its answer, as a page refusing that step does. Defaults
 *   to none.
 * @param options.stamped - The clock read as each entry is filed and the list receiving the entry beside that reading, so a row reads when a step ran. Defaults
 *   to none.
 * @param options.verified - What the dimension check answers: one answer for every check, or one per check in order, a check past the list's end answering
 *   true. Defaults to true.
 * @returns The context double.
 */
export function makeContext(
  timeline: string[],
  options: {
    captured?: CapturedCallback[];
    held?: Partial<Record<string, Promise<unknown>>>;
    readyStates?: (number | Promise<number>)[];
    rejects?: Partial<Record<string, Error>>;
    stamped?: { clock: TestClock; entries: (readonly [ entry: string, at: number ])[] };
    verified?: boolean | boolean[];
  } = {}
): Frame | Page {

  return {

    evaluate: async (target: unknown, ...args: unknown[]): Promise<unknown> => {

      const source = String(target);
      const filed = CALLBACK_NEEDLES.filter(([needle]) => source.includes(needle));

      if(filed.length !== 1) {

        throw new Error("The context double cannot file a callback that carries " + String(filed.length) + " of its needles.");
      }

      const [ , filedEntry ] = firstOf(filed, "needle");
      const entry = ((filedEntry === "styles") && (args[1] === true)) ? "styles:important" : filedEntry;

      timeline.push(entry);
      options.stamped?.entries.push([ entry, options.stamped.clock.now() ]);
      options.captured?.push({ args, callback: target as CapturedCallback["callback"], entry });

      const held = options.held?.[entry];

      if(held) {

        await held;
      }

      const rejection = options.rejects?.[entry];

      if(rejection) {

        throw rejection;
      }

      switch(entry) {

        case "ready": {

          return options.readyStates?.shift() ?? 0;
        }

        case "verify": {

          return Array.isArray(options.verified) ? (options.verified.shift() ?? true) : (options.verified ?? true);
        }

        default: {

          return undefined;
        }
      }
    }
  } as unknown as Frame | Page;
}

/**
 * Builds the page double, recording the traffic the sequence's button and stylesheet steps produce, and any keystroke or mouse click, which no step makes.
 * @param timeline - The shared ordering record.
 * @param options - The scripted page.
 * @param options.button - Whether the page holds the profile's fullscreen button. Defaults to false.
 * @param options.buttonHandle - The handle the button's lookup answers, which counts its own disposals. Defaults to a fresh one.
 * @param options.clickError - The error the button's click rejects with, as a page that refuses the click does. Defaults to none.
 * @param options.styleTagError - The error the overlay stylesheet's injection rejects with, as a page that refuses it does. Defaults to none.
 * @param options.styleTags - Receives the content of every stylesheet the sequence injects. Defaults to none.
 * @param options.tagHandle - The handle the stylesheet's injection answers, which counts its own disposals. Defaults to a fresh one.
 * @returns The page double.
 */
export function makePage(timeline: string[], options: { button?: boolean; buttonHandle?: CountedHandle; clickError?: Error; styleTagError?: Error; styleTags?: string[];
  tagHandle?: CountedHandle; } = {}): Page {

  const buttonHandle = options.buttonHandle ?? makeCountedHandle();
  const tagHandle = options.tagHandle ?? makeCountedHandle();

  return {

    $: async (): Promise<Nullable<CountedHandle>> => (options.button ? buttonHandle : null),
    addStyleTag: async ({ content }: { content: string }): Promise<CountedHandle> => {

      timeline.push("styleTag");
      options.styleTags?.push(content);

      if(options.styleTagError) {

        throw options.styleTagError;
      }

      return tagHandle;
    },
    click: async (selector: string): Promise<void> => {

      timeline.push("button:" + selector);

      if(options.clickError) {

        throw options.clickError;
      }
    },
    keyboard: { type: async (key: string): Promise<void> => { timeline.push("type:" + key); } },
    mouse: { click: async (): Promise<void> => { timeline.push("click"); } }
  } as unknown as Page;
}
