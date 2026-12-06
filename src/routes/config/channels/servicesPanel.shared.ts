/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * servicesPanel.shared.ts: The words of the Services tab's own-order count and its leave notice, which the server renders and the page rewrites as a patch's
 * counts apply and the list's boxes change, the class of an open login note, which the page's note toggle writes and the Services stylesheet draws from, the
 * marks of a service row's controls, which the server's Services panel, shared components and login alert render and the page's list, saves, row locator and
 * panel placement find a row's control by, and the ids of the upgrade prompt, which the server renders and the page's prompt opens and writes its error into.
 */

/* This module is the single source of truth for the own-order count's words and the leave notice's sentence. The server renders them into the Services tab and the
 * link above the channel table, and the page rewrites each as a patch's counts apply or the list's boxes change, so each reads one function, which the server and
 * the page both import. Words written out on each side would read apart the first time one side changed.
 */
import { agreeing, plural } from "../../../utils/rules/words.shared.ts";
import { CHANNEL_WEBSITE_TAG } from "../../../config/services/services.shared.ts";

// The class a service row's login note takes while it is open: the page's note toggle puts it on and takes it off, a placed panel opens again the notes that held
// it, and the Services stylesheet shows the note's details and hides its summary from it.
export const LOGIN_NOTE_OPEN_CLASS = "service-login-expanded";

/**
 * The marks of a service row's controls: the attribute each control carries its mark in, naming the control's part in its row, and the marks of its anchor, its
 * box, its grip, its automatic login switch, the button opening that switch's note and its login button. The page finds a row's control by its mark, and a
 * placed panel gives the focus back to the control of the same mark in the row's new copy.
 */
export const SERVICE_CONTROL = {

  attribute: "data-service-control",
  marks: {

    anchor: "anchor",
    box: "box",
    grip: "grip",
    login: "login",
    note: "note",
    signIn: "sign-in"
  }
} as const;

/**
 * A mark of a service row's control.
 */
export type ServiceControlMark = (typeof SERVICE_CONTROL.marks)[keyof typeof SERVICE_CONTROL.marks];

/**
 * Composes the selector of a service row's control by its mark.
 * @param mark - The control's mark.
 * @returns The selector.
 */
export function serviceControlSelector(mark: ServiceControlMark): string {

  return "[" + SERVICE_CONTROL.attribute + "=\"" + mark + "\"]";
}

/**
 * The ids of the upgrade prompt's dialog and of its error line, which the server passes to the prompt's render and the page's prompt opens and writes into.
 */
export const SERVICES_PROMPT_IDS = {

  dialog: "services-prompt",
  error: "services-prompt-error"
} as const;

/**
 * Words the count of channels holding an order of their own.
 * @param count - The number of channels holding an order of their own.
 * @returns The count as a note, and as the sentence the count card reads.
 */
export function ownOrderLabel(count: number): { note: string; sentence: string } {

  const note = plural(count, "channel") + agreeing(count, " has its own order", " have their own order");

  return { note, sentence: note + agreeing(count, " and does not follow this list.", " and do not follow this list.") };
}

/**
 * The channels holding one set of service tags: the visible ones for the leave notice, which recounts from them as boxes change, and the enabled ones for each row's
 * channel count.
 */
export interface ChannelTagSet {

  // How many of those channels hold this set.
  readonly count: number;

  // The tags the service list ranks those channels' sources under, each source not switched off counting.
  readonly tags: readonly string[];
}

/**
 * Reads what a list would leave out as the leave notice says it: the visible channels whose every source sits on a service the list does not hold, in the sentence the
 * list's state asks for. A channel with a Channel Website source never leaves, because that source stays in every list, so the page's recount as boxes change reads
 * as this render does.
 * @param options - The notice's options.
 * @param options.chosen - Whether the user has a list saved.
 * @param options.services - The service tags the list being offered holds.
 * @param options.sets - The visible channels, by the tags their sources are ranked under.
 * @returns The sentence, empty when a saved list leaves nothing out, since the notice then shows nothing.
 */
export function leaveNoticeLabel({ chosen, services, sets }: { chosen: boolean; services: readonly string[]; sets: readonly ChannelTagSet[] }): string {

  let leaving = 0;
  let total = 0;

  for(const { count, tags } of sets) {

    total += count;

    if(!tags.includes(CHANNEL_WEBSITE_TAG) && !tags.some((tag) => services.includes(tag))) {

      leaving += count;
    }
  }

  const verb = agreeing(leaving, " leaves", " leave") + " your playlist and lineup, because " + agreeing(leaving, "it is", "they are");

  if(chosen) {

    return (leaving === 0) ? "" : "If you save this list, " + String(leaving) + " of your channels" + verb + " only on services you unchecked.";
  }

  return (leaving === 0) ? "Every channel stays in your playlist and lineup with this list." : "If you save this list, " + String(leaving) + " of your " +
    String(total) + " channels" + verb + " only on services left off it. Check a service to keep its channels.";
}
