/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelSort.ts: Channel table sort key extraction and the one sort that orders channels by those keys.
 */

import type { ChannelSortField, ResolvedChannel, SortDirection } from "../../types/index.ts";
import { getChannelServiceLabel, getEffectiveOrder, getSourceLabel } from "../services/services.ts";
import { compareChannels } from "./channelSort.shared.ts";
import { getChannelEffectiveTags } from "./tagRegistry.ts";
import { getEffectiveHdhrEnabled } from "./userChannels.ts";
import { getProfileForChannel } from "../profiles/profiles.ts";

/* Every surface that orders channels - the server-rendered config table, the client's re-sort and live inserts it feeds, the M3U playlist, and the bulk-selection
 * endpoint - reads the one key extractor below, the client through the keys the table renders into each row, and every server surface orders through the one keyed
 * sort beside it. The sort and the client compare through the channel order's one comparison in channelSort.shared.ts: the sort values in the direction, then
 * the tiebreak names and the keys ascending, under one English collation whatever the host's locale or the browser's language, so no two of them can drift into
 * different orderings and a row the client inserts lands where the next render puts it.
 *
 * A sort key reads a channel through every layer that can change what the user sees: the selected service variant, the resolved profile, the active tag
 * vocabulary, and the HDHomeRun lineup convention. Composing those layers here keeps the ordering rules in one place instead of splitting them across the
 * modules that own each layer.
 */

// Valid sort field values for the channels table, the single source of truth for sort field validation. Every check of a requested sort field reads it through
// isChannelSortField: the auto-number and display-prefs endpoints under /config/channels and the playlist endpoint's sort query parameter.
export const VALID_SORT_FIELDS = new Set<ChannelSortField>(
  [ "channelNumber", "channelSelector", "hdhrEnabled", "key", "name", "profile", "service", "stationId", "tags" ]
);

// The sentence the auto-number and display-prefs endpoints refuse a sort field outside VALID_SORT_FIELDS with.
export const UNKNOWN_SORT_FIELD_MESSAGE = "The sort field must be one of the channel table's sortable columns.";

/**
 * Reads whether a requested sort field is one of the channel table's sortable fields, narrowing it to a ChannelSortField so a caller uses it without a cast. The
 * value is read as the request carries it, a body's untrusted field or a query's text, so a value that is no string is refused as the set refuses an unknown name.
 * @param value - The requested sort field, of any type.
 * @returns True when the value is a string VALID_SORT_FIELDS holds.
 */
export function isChannelSortField(value: unknown): value is ChannelSortField {

  // A Set<ChannelSortField> takes only a ChannelSortField, so the check reads the set through a ReadonlySet<string> view, which the assignment widens to without a cast.
  const fields: ReadonlySet<string> = VALID_SORT_FIELDS;

  return (typeof value === "string") && fields.has(value);
}

/**
 * Keys a channel for the Sources sort by the label of the head of its rank, handed by the caller, so a table row that has ranked its channel already ranks it no
 * second time. A custom source or a :predefined original keys by the group's label the Sources cell names it with, and a source its channel's list gives no label
 * keys by the channel's own, as the cell falls back. A channel with no source to rank names none, so it keys as a channel with no tags does, after every row naming
 * one in an ascending sort.
 * @param channel - The listing's channel, whose label a source its list gives none keys by.
 * @param head - The head of the channel's rank, or undefined when the channel has no eligible source.
 * @returns A lowercase string suitable for comparison-based sorting.
 */
export function getSourcesSortKey(channel: ResolvedChannel, head: string | undefined): string {

  return (head === undefined) ? "zz" : (getSourceLabel(head) ?? getChannelServiceLabel(channel)).toLowerCase();
}

/**
 * Extracts a sortable string value from a channel for the specified sort field. Channel numbers are zero-padded to 6 digits for correct numeric ordering within a
 * string comparison. Sources values use the label of the head of the channel's rank for human-meaningful sort order, so a sort follows the order the user set. This is
 * the single source of truth for channel sort key extraction, read by the keyed sort and by the table's rendered sort values.
 * @param channel - The channel every key reads: the listing's channel, whose binding is the head of its rank.
 * @param key - The canonical channel key. Used for key-based sorting and to read the rank the Sources key names the head of.
 * @param field - The sort field to extract.
 * @returns A lowercase string suitable for comparison-based sorting.
 */
export function getChannelSortKey(channel: ResolvedChannel, key: string, field: ChannelSortField): string {

  // Every caller holds the listing's channel, whose binding is already the head of its rank, so the keys read from it reflect that source without resolving it again.
  // The Sources key alone ranks the channel's sources, to name the head as its row's sort value does, and a sort reads each entry's key once, so a sort by Sources ranks
  // once per row. For identity fields (name, stationId, channelNumber), the flattener eagerly sets these on all entries, so the values are the same whichever source
  // the listing holds.
  const effective = channel;

  switch(field) {

    case "channelNumber": {

      const num = effective.channelNumber;

      return num ? String(num).padStart(6, "0") : "zzzzzz";
    }

    case "channelSelector": {

      return (effective.channelSelector ?? "").toLowerCase();
    }

    case "hdhrEnabled": {

      // Sort enabled channels before disabled. "0" (enabled/absent) sorts before "1" (disabled). The effective-view helper centralizes the implicit-true
      // convention so the sort key here, the table's checked attribute, and every other consumer agree on the meaning of an absent value.
      return getEffectiveHdhrEnabled(effective) ? "0" : "1";
    }

    case "key": {

      return key.toLowerCase();
    }

    case "name": {

      return (effective.name ?? key).toLowerCase();
    }

    case "profile": {

      // Explicit profile: sort by its name.
      if(effective.profile) {

        return effective.profile.toLowerCase();
      }

      // Auto-detected: check whether the profile resolves to a real service or falls back to default. Only apply the ! prefix for non-default auto profiles so
      // they sort between explicit profiles and empty profiles.
      const resolved = getProfileForChannel(effective);

      if(resolved.profileName === "default") {

        return "";
      }

      const label = getChannelServiceLabel(effective);

      return label ? ("!" + label.toLowerCase()) : "";
    }

    case "service": {

      // The label of the head of the channel's rank, read from the rank alone, so a sort ranks each channel once and asks nothing more of its sources.
      return getSourcesSortKey(effective, getEffectiveOrder(key)[0]);
    }

    case "stationId": {

      const id = effective.stationId;

      return id ? id.padStart(6, "0") : "zzzzzz";
    }

    case "tags": {

      const effectiveTags = getChannelEffectiveTags(effective);

      return (effectiveTags.length > 0) ? effectiveTags.join(",") : "zz";
    }

    default: {

      return key.toLowerCase();
    }
  }
}

/**
 * Sorts channels by the specified field and direction in the channel order, the one ordering every server sort site takes: the config table's render, the M3U
 * playlist and the bulk endpoint's auto-numbering. The order is the shared comparison the page's channel table orders its rows by: the sort values in the direction,
 * then the tiebreak names, which are the name column's sort values, then the keys, the names and the keys ascending whatever the direction, so rows within each
 * group read alphabetically and channels that tie on value and name stand in key order, all under one English collation. Each entry's sort key and tiebreak name
 * are read once ahead of the sort, so a key that ranks a channel's sources ranks once per row rather than at every comparison.
 * @param entries - The entries to sort, in whatever shape the caller holds them.
 * @param options - The sort's options.
 * @param options.direction - Sort direction for the primary field.
 * @param options.field - The sort field to order by.
 * @param options.read - Reads an entry's channel and its canonical key.
 * @returns A new array holding the entries in sort order.
 */
export function sortChannels<T>(entries: readonly T[], { direction, field, read }: { readonly direction: SortDirection; readonly field: ChannelSortField;
  readonly read: (entry: T) => { readonly channel: ResolvedChannel; readonly key: string }; }): T[] {

  const keyed = entries.map((entry) => {

    const { channel, key } = read(entry);

    return { entry, key, name: getChannelSortKey(channel, key, "name"), value: getChannelSortKey(channel, key, field) };
  });

  keyed.sort((a, b) => compareChannels(a, b, direction));

  return keyed.map(({ entry }) => entry);
}
