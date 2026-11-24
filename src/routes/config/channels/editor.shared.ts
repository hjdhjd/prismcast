/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editor.shared.ts: The words the channel editor's Sources tab derives from its rows, which the server renders and the page rewrites as the rows change.
 */
import type { SourceBand } from "../../../config/health.shared.ts";

/**
 * Words what a source's row says of its band and its anchor under automatic ranking: a shaky source's one failure, a failing source's count with how long the
 * ranking tries it after the others, and an anchored source's place, which the ranking leaves it in, so an anchored failing source's words state its failures
 * alone. The anchor's sentence names the Services tab while the row's anchor is its service's. The server words each row with this function and the page words a
 * row again with it as its toggle moves, so each sentence is stated here alone.
 * @param options - What the words derive from.
 * @param options.anchored - Whether the row's source is anchored.
 * @param options.band - The source's band, healthy for a channel the ranking does not order.
 * @param options.failures - The failures that set the band.
 * @param options.hours - The whole hours left of a failing band's hold on the source.
 * @param options.service - Whether the source's service is anchored on the Services tab.
 * @returns The sentences, empty for a healthy source no anchor holds.
 */
export function rankingDetail({ anchored, band, failures, hours, service }: { readonly anchored: boolean; readonly band: SourceBand; readonly failures: number;
  readonly hours: number; readonly service: boolean; }): string {

  const anchor = anchored ? (service ? "Anchored on the Services tab." : "Anchored.") + " Automatic ranking leaves it in this place." : "";

  switch(band) {

    case "failing": {

      return "Failed its last " + String(failures) + " tries. " + (anchored ? anchor : "Automatic ranking tries it after the others for up to " +
        ((hours === 1) ? "1 more hour" : String(hours) + " more hours") + ".");
    }

    case "healthy": {

      return anchor;
    }

    case "shaky": {

      return anchored ? "Failed its last try. " + anchor : "Failed its last try.";
    }
  }
}

/**
 * Words what the Sources tab derives from its rows. The server renders them with the form and the page rewrites them as the rows change, so both read this one function.
 * @param options - What the words derive from.
 * @param options.following - Whether the channel follows the service list.
 * @param options.labels - The names of the sources a tune walks, in order.
 * @param options.ranked - Whether automatic ranking orders the channel's sources, which then tie on the order the mode line names.
 * @param options.rowCount - How many sources the tab lists.
 * @returns The words.
 */
export function sourcesViewWords({ following, labels, ranked, rowCount }: { readonly following: boolean; readonly labels: readonly string[]; readonly ranked: boolean;
  readonly rowCount: number; }): { mode: string; nextTune: string; summary: string; tab: string } {

  const words = {

    mode: following ? (ranked ? "PrismCast ranks this channel's sources automatically and uses your service order where they tie." :
      "This channel follows your service order.") : (ranked ? "PrismCast ranks this channel's sources automatically and uses this channel's own order where they tie." :
      "This channel has its own order."),
    tab: "Sources (" + String(rowCount) + ")"
  };

  if(labels.length > 0) {

    return { ...words, nextTune: labels.join(" \u2192 "), summary: labels.join(", then ") };
  }

  // With no row at all every source sits on a service the list leaves out, and the switches cannot be why nothing is left.
  const nextTune = (rowCount > 0) ? "Nothing. Every source is off, so this channel has no available sources and leaves your playlist." :
    "None of this channel's services is on your list, so it has no available sources.";

  return { ...words, nextTune, summary: "No available sources" };
}
