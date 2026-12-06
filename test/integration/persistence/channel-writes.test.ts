/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-writes.test.ts: Holds the channel store to its rule that a write replaces a stored entry or choice it changes and never edits one in place. The
 * store's own passes over a write, the walk of what it touched, the heal's carry and the settle of a channel's switch names, read an entry or a choice the
 * write left standing as one it did not touch, so an edit made in place to a channel's sources would leave its source order and its switched-off sources naming
 * the sources as they were. The store compares each entry and choice a write left standing with the copy it took before the write, and refuses the write at
 * the first that differs, with nothing written. The rows drive the real store on a temporary data directory through mutateChannels.
 */

import { createIntegrationContext, initializePersistence, pathInDataDir } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import type { ChannelsFileData } from "../../../src/config/channels/store/channelsFile.ts";
import type { IntegrationContext } from "../../helpers/integration.helpers.ts";
import assert from "node:assert/strict";
import { getCatalogVariantKeys } from "../../../src/config/channels/catalog.ts";
import { getChannelSource } from "../../../src/config/services/services.ts";
import { getPredefinedChannels } from "../../../src/config/channels/predefinedChannels.ts";
import { getStoredUserChannels } from "../../../src/config/channels/userChannels.ts";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { readFile } from "node:fs/promises";

// The person's own channel the entry rows seed, and the entry it is stored as.
const OWN_KEY = "write-check";
const OWN_ENTRY = { name: "Write Check", profile: "fullscreenApi", tags: ["alpha"], url: "https://example.test/write-check" };

/**
 * Reads the channels file's bytes and its backup's, the backup null where there is none.
 * @param ctx - The context.
 * @returns The bytes of each.
 */
async function readChannelsFiles(ctx: IntegrationContext): Promise<{ backup: string | null; file: string }> {

  const file = pathInDataDir(ctx, "channels.json");

  return { backup: await readFile(file + ".bak", "utf8").catch(() => null), file: await readFile(file, "utf8") };
}

/**
 * The refusal a write that edits a stored entry or choice in place meets, as the store words it.
 * @param kind - What the write edited: "entry" or "choice".
 * @param key - The channel's key.
 * @returns The refusal's message.
 */
function refusal(kind: "choice" | "entry", key: string): string {

  return "The channels write changed the stored " + kind + " of " + key + " in place. A write replaces a stored entry or choice and never edits one in place.";
}

/**
 * Finds a predefined channel the catalog holds a variant of, whose choice the choice rows seed.
 * @returns The channel's key and its first variant's.
 */
function channelWithVariant(): { canonical: string; variant: string } {

  for(const canonical of Object.keys(getPredefinedChannels())) {

    const [variant] = getCatalogVariantKeys(canonical);

    if(variant !== undefined) {

      return { canonical, variant };
    }
  }

  throw new Error("The catalog holds no predefined channel with a variant.");
}

describe("the channel store's check of a write that edits in place", () => {

  test("a write that edits a stored entry in place is refused and writes nothing: an assigned field, a field removed through Reflect.deleteProperty, a tag " +
    "pushed onto its list", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mutateChannels((data) => {

      data.channels[OWN_KEY] = structuredClone(OWN_ENTRY);
    });

    const files = await readChannelsFiles(ctx);
    const stored = structuredClone(getStoredUserChannels());

    assert.deepEqual(stored[OWN_KEY], OWN_ENTRY, "precondition: the store holds the seeded entry");

    const edits: readonly [ string, (entry: Record<string, unknown> & { tags: string[] }) => void ][] = [
      [ "an assigned field", (entry): void => { entry["name"] = "Edited In Place"; } ],
      [ "a field removed through Reflect.deleteProperty", (entry): void => { Reflect.deleteProperty(entry, "profile"); } ],
      [ "a tag pushed onto its list", (entry): void => { entry.tags.push("beta"); } ]
    ];

    for(const [ edit, apply ] of edits) {

      /* eslint-disable no-await-in-loop -- Each edit is its own write against the file the one before it left. */
      await assert.rejects(mutateChannels((data: ChannelsFileData) => {

        apply(data.channels[OWN_KEY] as Record<string, unknown> & { tags: string[] });
      }), { message: refusal("entry", OWN_KEY) }, "the write with " + edit + " is refused, naming the channel");

      assert.deepEqual({ files: await readChannelsFiles(ctx), stored: getStoredUserChannels() }, { files, stored }, "the write with " + edit + " leaves the " +
        "file, its backup and the store's entries as they were");
      /* eslint-enable no-await-in-loop */
    }
  });

  test("a write that edits a stored choice in place is refused and writes nothing: an assigned field, a field removed through Reflect.deleteProperty, a name " +
    "pushed onto its list", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { canonical, variant } = channelWithVariant();

    await mutateChannels((data) => {

      data.channelSources[canonical] = { first: [variant], off: [canonical] };
    });

    const files = await readChannelsFiles(ctx);
    const choice = structuredClone(getChannelSource(canonical));

    assert.deepEqual(choice, { first: [variant], off: [canonical] }, "precondition: the store holds the seeded choice");

    const edits: readonly [ string, (choice: Record<string, unknown> & { first: string[] }) => void ][] = [
      [ "an assigned field", (stored): void => { stored["automaticRanking"] = false; } ],
      [ "a field removed through Reflect.deleteProperty", (stored): void => { Reflect.deleteProperty(stored, "off"); } ],
      [ "a name pushed onto its list", (stored): void => { stored.first.push(canonical); } ]
    ];

    for(const [ edit, apply ] of edits) {

      /* eslint-disable no-await-in-loop -- Each edit is its own write against the file the one before it left. */
      await assert.rejects(mutateChannels((data: ChannelsFileData) => {

        apply(data.channelSources[canonical] as Record<string, unknown> & { first: string[] });
      }), { message: refusal("choice", canonical) }, "the write with " + edit + " is refused, naming the channel");

      assert.deepEqual({ choice: getChannelSource(canonical), files: await readChannelsFiles(ctx) }, { choice, files }, "the write with " + edit + " leaves " +
        "the file, its backup and the store's choice as they were");
      /* eslint-enable no-await-in-loop */
    }
  });

  test("a write that replaces a stored entry and a stored choice with edited copies lands", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { canonical, variant } = channelWithVariant();

    await mutateChannels((data) => {

      data.channels[OWN_KEY] = structuredClone(OWN_ENTRY);
      data.channelSources[canonical] = { first: [variant], off: [canonical] };
    });

    await mutateChannels((data) => {

      data.channels[OWN_KEY] = { ...data.channels[OWN_KEY], name: "Edited Copy", tags: [ "alpha", "beta" ] };
      data.channelSources[canonical] = { ...data.channelSources[canonical], automaticRanking: false };
    });

    const file = JSON.parse((await readChannelsFiles(ctx)).file) as Record<string, unknown> & { channelSources: Record<string, unknown> };

    assert.deepEqual({ choice: file.channelSources[canonical], entry: file[OWN_KEY] }, { choice: { automaticRanking: false, first: [variant], off: [canonical] },
      entry: { ...OWN_ENTRY, name: "Edited Copy", tags: [ "alpha", "beta" ] } }, "the file holds the edited copies");
  });
});
