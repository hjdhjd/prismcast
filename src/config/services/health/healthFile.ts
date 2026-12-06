/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthFile.ts: The health store: every subject's map, the clock, the change emitter, health.json's shape and migrations, the load and the writes, and expiry.
 */

import { BAND_WINDOW_MS, HEALTH_TTL, SOURCE_RESULT_HISTORY, adoptChromeVersion, adoptDeliveredSizeEntry, adoptLinkEntry, adoptLoginAttemptEntry, adoptSignInState,
  adoptSourceHealthEntry, isHealthExpired, isSignInStateExpired, readBandFailures } from "./healthRecords.ts";
import type { DeliveredSizeEntry, LinkEntry, LoginAttemptEntry, SignInStateEntry, SourceHealthEntry, SourceResult } from "./healthRecords.ts";
import { LOG, isPlainObject, ownEntry, runOutsideStreamContext } from "../../../utils/index.ts";
import type { Nullable, SignInSubject } from "../../../types/index.ts";
import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import type { ChromeVersionRecord } from "./health.shared.ts";
import type { Clock } from "homebridge-plugin-utils";
import { DELTA_ELIGIBLE_BINDING_KEYS } from "../../../types/index.ts";
import { EventEmitter } from "node:events";
import type { Migration } from "../../persistence.ts";
import { createFileStore } from "../../persistence.ts";
import { getHealthFilePath } from "../../paths.ts";
import { getSignInForDomain } from "../../../providers/registry.ts";
import { migrateStoredProfileName } from "../../profiles/siteProfiles.ts";

/* State is persisted to health.json in the data directory with a 2-second debounce to avoid excessive writes during rapid tune attempts. In the file a sign-in record
 * holds one entry under its id in the signIns map, its state, its attempt record and its link entry, and a site one entry under its domain in the sites map, its state
 * and its link entry: the write composes each entry from the maps in memory, which keep each lifetime apart, with only the fields it holds, and the load splits it again.
 * Expired and malformed results and sign-in states are filtered out at load time, and those maps are kept bounded for the life of the process by pruning expired entries
 * at the write chokepoint (writeHealthState) and on snapshot (getHealthSnapshot); the read paths additionally skip or drop the stale state of the single key they touch.
 * Nothing is written after a load that could not read health.json, so a file the process could not read is never replaced by the defaults that load answered.
 */

export type HealthStatus = "failed" | "success";

// A sign-in record's entry in health.json: its state, its automatic login attempt record and its TV provider link entry, each absent while the record holds none.
interface SignInContainer {

  attempt?: LoginAttemptEntry;
  link?: LinkEntry;
  state?: SignInStateEntry;
}

// A site's entry in health.json: its state and its TV provider link entry, each absent while the site holds none.
interface SiteContainer {

  link?: LinkEntry;
  state?: SignInStateEntry;
}

interface HealthState {

  // The version of Chrome the last launch reported, with the last upgrade a launch saw, or null until a launch has reported one. A version stands until a launch
  // reports another, so no TTL reaches it.
  chrome: Nullable<ChromeVersionRecord>;

  // The delivered-size records, keyed by source key. They carry no timestamp, so no TTL reaches them.
  deliveredSizes: Record<string, DeliveredSizeEntry>;

  // Audit trail of schema migrations applied to this file. Managed by the file store framework's migration runner.
  migrationsApplied: string[];

  // Schema version. Managed by the file store framework's migration runner. Files predating this field are treated as version 1.
  schemaVersion: number;

  // Each sign-in record's entry, keyed by its id. A state carries a status and a timestamp, and a needs-sign-in state the ask of the page that raised it when that
  // page asked for something besides a login; the attempt record carries no timestamp, so no TTL reaches it.
  signIns: Record<string, SignInContainer>;

  // Each site's entry, keyed by its registrable domain, its state on the terms a sign-in record's takes.
  sites: Record<string, SiteContainer>;

  // Each source's entry, keyed by source key.
  sources: Record<string, SourceHealthEntry>;
}

/* The maps a file older than schema 8 holds, which the parser hands through for the schema steps to read: the per-channel record map a file older than schema 5
 * holds, which the schema 5 step converts, and the domain-keyed sign-in states and attempt records, which the schema 8 step files under each subject's entry.
 */
type LegacyHealthState = HealthState & { channels?: Record<string, unknown>; domains?: Record<string, unknown>; loginAttempts?: Record<string, unknown> };

/**
 * Event payload emitted when a source's results or a sign-in subject's state change.
 */
export interface HealthEvent {

  // The channel whose tune the result belongs to, or empty for a change no channel's tune made.
  channelKey: string;

  // The source whose state the change moved: the result it records, its band or results at a lapse, or its delivery or learned size. Absent for a change
  // only a sign-in subject's state took.
  source?: string;

  // What the change recorded: a tune's status for a result, a subject's for a sign-in state change, and absent for a change of a source that records neither, a
  // lapse, a delivery or a learned size.
  status?: HealthStatus | "needsLogin";

  // The sign-in subject whose state the change moved, or null when it moved none.
  subject: Nullable<SignInSubject>;
  timestamp: number;
}

// Health event emitter. Fires on every sign-in state or source result mutation so SSE clients receive real-time indicator updates.
export const healthEmitter = new EventEmitter();

// Each production subscriber holds one listener for the life of the process. We still lift the cap from Node's default of 10 to 100 as headroom for the test
// suite's repeated subscribe/unsubscribe cycles within a shared process, avoiding a spurious MaxListenersExceededWarning.
healthEmitter.setMaxListeners(100);

// Debounce interval for writes to health.json.
export const FLUSH_DELAY = 2000;

// The registry key the flush debounce is armed under. One key means a second arm inside the window replaces the first rather than adding to it.
const FLUSH_TIMER_KEY = "flush";

/* The maps below are the store, and loadHealthState is what establishes it: the maps are hydrated there, and the clock and the registry under them are set
 * there too, so one call decides where every stamp, every expiry test, and the flush debounce take their time from.
 *
 * Each source's entry, keyed by source key. Every write replaces an entry with a new object rather than changing the one it finds, so a write already copying the
 * map never reads an entry in the middle of a change.
 */
export const sourceHealth = new Map<string, SourceHealthEntry>();

// Each sign-in record's state, keyed by its id. The unknown state is the absence of an entry; verified and needs-sign-in are entry-valued per SignInStateEntry.
export const signInStates = new Map<string, SignInStateEntry>();

// Each site's state, keyed by its registrable domain, on the terms a sign-in record's state takes.
export const siteStates = new Map<string, SignInStateEntry>();

/* The delivered-size records, keyed by source key, so each source of a channel keeps its own: a fallback that plays records under its own key and leaves every
 * other source's records standing. A record made on another domain replaces the source's entry, and a read on another domain deletes it, so only the source's
 * own reads move its records.
 */
export const deliveredSizes = new Map<string, DeliveredSizeEntry>();

// The automatic login attempt records, keyed by sign-in record id. A record stands until a confirmed login check lifts it, whatever happens to the record's state.
export const loginAttempts = new Map<string, LoginAttemptEntry>();

/* The TV provider link entries, each sign-in record's keyed by its id and each site's by its registrable domain, beside the state maps and apart from them, so
 * a mark, a dismissal, the prune and the TTL, which replace or remove a state, leave an entry standing. An entry holds at least one field.
 */
export const signInLinks = new Map<string, LinkEntry>();
export const siteLinks = new Map<string, LinkEntry>();

// The version of Chrome the last launch reported, with the last upgrade a launch saw, or null until a launch has reported one. A launch's note replaces it whole.
export let chromeVersion: Nullable<ChromeVersionRecord> = null;

/**
 * Replaces the Chrome version record whole, the write a launch's note makes.
 * @param record - The record the note keeps.
 */
export function setChromeVersion(record: ChromeVersionRecord): void {

  chromeVersion = record;
}

/* Each source's lapse one-shot, keyed by source key, armed at the next moment the source's band or results move with no write. A write arms its source's again,
 * the removal of a source's entry disposes it, and a load disposes every one before it reads.
 */
const sourceLapses = new Map<string, Disposable>();

// The clock every stamp and every expiry test of the store reads. loadHealthState sets it, so a test's load puts the whole store on its own clock.
export let healthClock: Clock = systemClock;

// The registry the flush debounce lives on. The library's default clock is the system clock, so the registry that exists before any load arms platform timers,
// which is what a mark made before the load needs; loadHealthState replaces it with one built on the caller's clock.
let healthTimers = new TimerRegistry();

/* Whether the latest load read health.json cleanly. The maps describe health.json only once a load has read it cleanly: every map starts empty, and after a read that
 * failed or found no usable copy of the file they hold defaults, so the first write once the file came back would replace it with them. writeHealthState consults
 * this, so neither a shutdown signal arriving before the load completes nor any write after a load that could not read the file puts those maps over health.json.
 */
let healthStateLoaded = false;

/* The change version and the persisted version, which let an immediate write skip when nothing changed since the last write landed, and tell recordLoginAttempt
 * whether a landed write copied the maps at or after its record. The change version counts the changes the maps have taken: every arm of the debounce bumps it,
 * every result, delivery, sign-in state change, delivered-size record, lift or end of an attempt record, and change of Chrome's version arms one, an attempt
 * record, written at once rather than armed, bumps it as an arm does, and the load bumps it too, because the load re-derives the file in memory. The prune and
 * the read-path deletions arm nothing, so they reach disk with the next write, each deleting an entry the next load or read deletes again. The persisted
 * version is the change version the last landed write read as it copied the maps, and null until a write has landed, so an immediate write made before any has
 * landed reaches the load gate rather than skipping on a comparison. A failed write never advances it, so the versions stay apart and the next immediate write
 * retries the write.
 */
let healthVersion = 0;
let persistedVersion: Nullable<number> = null;

/* The latest write, debounced or immediate, settled to whether it wrote. Every write replaces it, and the store's serialization queue runs writes in the order
 * they were made, so awaiting the latest write awaits every earlier one. It never rejects, because each write path logs its own failure and settles to false.
 */
let pendingWrite: Promise<boolean> = Promise.resolve(false);

/* Drops every expired result and sign-in state so the maps stay bounded for the life of the process. Without this they would only ever grow - read paths only
 * skip or delete the stale state of the single key they touch, never the untouched remainder, so a source tuned once and never revisited would linger forever. We
 * run this at the single write chokepoint (writeHealthState) so the on-disk record never carries stale entries, and again from getHealthSnapshot so a long-lived
 * process that stops mutating still sheds its expired state. A source left with no result and no delivery drops whole, and one holding a delivery keeps it. The
 * delivered-size map and the login attempt map carry no timestamp, and a link entry's instant times its end's retry rather than its age, so the prune leaves
 * them and the link maps alone: the delivered sizes are bounded by their keys instead, a login attempt record stands until a confirmed login check lifts it, and
 * a link entry stands until its own verbs or a verified mark change it. A record's state and a site's age alike, so the prune walks each state map.
 */
export const pruneExpiredEntries = (): void => {

  const now = healthClock.now();

  for(const [ key, entry ] of sourceHealth) {

    shedAgedResults(key, entry, now);
  }

  for(const states of [ signInStates, siteStates ]) {

    for(const [ key, entry ] of states) {

      if(isSignInStateExpired(entry, now)) {

        states.delete(key);
      }
    }
  }
};

/* Current schema version for health.json.
 *
 * Version history:
 *   1 - Original. The domains map's sign-in states are bare Unix millisecond timestamps; the presence of a non-expired value means verified.
 *   2 - Status-bearing sign-in states. Each value of the domains map becomes { status, timestamp } so a domain can carry the needs-sign-in state alongside
 *       verified.
 *   3 - Delivered-size records. A top-level deliveredSizes map holds the sizes each source's recent healthy streams delivered, beside channels and domains.
 *   4 - Source-naming channel records. Each channel record names the source its tune reached and the channel's first source when that tune began.
 *   5 - Per-source results. A top-level sources map holds each source's recent results under the binding and domain they were recorded under, in place of the
 *       per-channel records, each of which becomes a result of the source it names.
 *   6 - Automatic login attempt records. A top-level loginAttempts map holds a record per domain for each automatic login attempt a confirmed login check has
 *       not yet followed.
 *   7 - Current builtin profile names. The profile each source's binding names takes the name migrateStoredProfileName gives it, so the source keeps its results
 *       and delivery under the binding its channel composes under the current names.
 *   8 - Sign-in state by subject. A top-level signIns map holds one entry per sign-in record, by its id, with its state and its attempt record, and a top-level
 *       sites map one entry per site, by its domain, with its state, in place of the domains and loginAttempts maps.
 *   9 - Chrome's version. A top-level chrome record holds the version the last launch reported and the last upgrade a launch saw.
 */
export const CURRENT_HEALTH_SCHEMA_VERSION = 9;

/**
 * Reads a v4 channel record as the result it becomes on the source it names, or null when the record cannot say where or when its tune ended: a source, domain or
 * status that is not a string, or a timestamp that is not a number.
 * @param record - The persisted channel record.
 * @returns The source, its domain, and the result, or null.
 */
function readLegacyRecord(record: unknown): Nullable<{ domain: string; result: SourceResult; source: string }> {

  if(!isPlainObject(record)) {

    return null;
  }

  const { domain, source, status, timestamp } = record;

  if((typeof domain !== "string") || (typeof source !== "string") || (typeof status !== "string") || !Number.isFinite(timestamp)) {

    return null;
  }

  return { domain, result: { at: timestamp as number, outcome: (status === "success") ? "played" : "failed" }, source };
}

/**
 * Files one value of a v7 map into a subject's entry in signIns or sites, for the schema 8 step: the value as read, under the field's name, unless the entry already
 * holds that field, which wins. A value standing where an entry belongs that is no entry is read as an empty one, as the load reads it.
 * @param entries - The persisted map the subject's entry is kept in.
 * @param key - The subject's key there, a sign-in record's id or a site's domain.
 * @param field - The entry's field the value fills.
 * @param value - The value as the v7 map holds it.
 */
function fileLegacyField(entries: Record<string, unknown>, key: string, field: "attempt" | "state", value: unknown): void {

  const held = ownEntry(entries, key);
  const entry = isPlainObject(held) ? held : {};

  if(entry[field] === undefined) {

    entry[field] = value;

    // A plain assignment to the key __proto__ would set the map's prototype rather than file an entry, so the entry is defined as an own property, as a parse holds one.
    Object.defineProperty(entries, key, { configurable: true, enumerable: true, value: entry, writable: true });
  }
}

/* Declarative schema migrations. The file store framework runs these in order from the file's stored schemaVersion up to CURRENT_HEALTH_SCHEMA_VERSION, stamping the
 * new version and recording the description in migrationsApplied after each application. Apply functions mutate the data in place.
 */
const healthMigrations: Record<number, Migration<HealthState>> = {

  2: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: v1 files store bare-number timestamps that the parser passes through unmodified so this migration can transform them,
       * and the converter reads every value as unknown. The converted map is built afresh: values already in the entry shape pass through the converter as
       * copies, so the migration is safe to run more than once over partially-converted content, and a value the converter cannot adopt is left out of it.
       */
      const legacy = data as LegacyHealthState;
      const domains: Record<string, SignInStateEntry> = {};

      for(const [ domain, value ] of Object.entries(legacy.domains ?? {})) {

        const entry = adoptSignInState(value);

        if(entry) {

          domains[domain] = entry;
        }
      }

      legacy.domains = domains;
    },
    description: "Convert bare-number sign-in state timestamps to status-bearing entries"
  },

  3: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v2 file predates the map. The parser defaults it too, so over a parsed file this step's lasting effect is the version
       * stamp and the audit-trail entry, and the assignment states the shape the step adds beside the step that adds it.
       */
      (data as Partial<HealthState>).deliveredSizes ??= {};
    },
    description: "Add the delivered-size records map"
  },

  4: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v3 record names only its domain. A record that names no source cannot say where its tune played, so the step drops it
       * and the channel reads as never tuned until its next tune records one.
       */
      const legacy = data as LegacyHealthState;
      const named = Object.entries(legacy.channels ?? {}).filter(([ , entry ]) => isPlainObject(entry) && (typeof entry["source"] === "string"));

      legacy.channels = Object.fromEntries(named);
    },
    description: "Drop channel records that name no source"
  },

  5: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v4 file keys a record by channel, each naming the source its tune reached. Each record becomes one result on the source it
       * names, played for a success and failed otherwise, at its timestamp. Records naming one source merge in time order under the newest record's domain, cut to
       * the newest SOURCE_RESULT_HISTORY, so no evidence is lost on upgrade. A converted entry names no binding until its next write, which stamps the one it
       * tunes under.
       */
      const legacy = data as LegacyHealthState;
      const records = Object.values(legacy.channels ?? {}).flatMap((record) => readLegacyRecord(record) ?? []);
      const sources: Record<string, SourceHealthEntry> = {};

      for(const { domain, result, source } of records.toSorted((left, right) => left.result.at - right.result.at)) {

        sources[source] = { domain, results: [ ...(sources[source]?.results ?? []), result ].slice(-SOURCE_RESULT_HISTORY) };
      }

      delete legacy.channels;
      data.sources = sources;
    },
    description: "Keep each channel record as a result of the source it names"
  },

  6: {

    apply: (data: HealthState): void => {

      // Cast to the pre-migration shape: a v5 file predates the map, and the schema 8 step files what the map holds under each sign-in's entry and removes it,
      // so over any file this step's lasting effect is the version stamp and the audit-trail entry.
      (data as LegacyHealthState).loginAttempts ??= {};
    },
    description: "Add the automatic login attempt map"
  },

  7: {

    apply: (data: HealthState): void => {

      /* A binding is tuningOf's JSON array of the binding fields in DELTA_ELIGIBLE_BINDING_KEYS order, so the profile is found at that field's place in an array of
       * that length, and the array is written back with JSON.stringify, which composes the bytes tuningOf composes. The values are read as unknown, because the load
       * adopts each entry after the steps run, and a binding that does not parse as that array stays as it is.
       */
      const profileIndex = DELTA_ELIGIBLE_BINDING_KEYS.indexOf("profile");

      for(const entry of Object.values(data.sources) as unknown[]) {

        if(!isPlainObject(entry) || (typeof entry["binding"] !== "string")) {

          continue;
        }

        let fields: unknown = null;

        try {

          fields = JSON.parse(entry["binding"]);
        } catch {

          // A binding that does not parse stays as it is, and the check below passes over it.
        }

        if(!Array.isArray(fields) || (fields.length !== DELTA_ELIGIBLE_BINDING_KEYS.length)) {

          continue;
        }

        const profile: unknown = fields[profileIndex];

        if(typeof profile === "string") {

          fields[profileIndex] = migrateStoredProfileName(profile);
          entry["binding"] = JSON.stringify(fields);
        }
      }
    },
    description: "Rename the profile each source binding names to the current builtin name"
  },

  8: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v7 file keeps each sign-in state under the domain its mark was filed on, and each attempt record under its sign-in
       * record's domain. A domain a sign-in record holds files its state and its attempt record under that record's id, and any other domain files its state
       * under the site of the domain as stored and drops its attempt record, since only a record has one. The values pass through as read, for the load to adopt
       * each as it adopts every stored value, and only a field the legacy maps hold is written. A field a subject's entry already holds wins, field by field, and
       * the legacy maps go, so the step is the one reader of them and a second run over its own output changes nothing.
       */
      const legacy = data as LegacyHealthState;

      for(const [ domain, state ] of Object.entries(legacy.domains ?? {})) {

        const signIn = getSignInForDomain(domain);

        fileLegacyField(signIn ? data.signIns : data.sites, signIn?.id ?? domain, "state", state);
      }

      for(const [ domain, attempt ] of Object.entries(legacy.loginAttempts ?? {})) {

        const signIn = getSignInForDomain(domain);

        if(signIn) {

          fileLegacyField(data.signIns, signIn.id, "attempt", attempt);
        }
      }

      delete legacy.domains;
      delete legacy.loginAttempts;
    },
    description: "File sign-in state by sign-in record and site, and automatic login attempt records by sign-in record"
  },

  9: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v8 file predates the record. The parser defaults it too, so over a parsed file this step's lasting effect is the
       * version stamp and the audit-trail entry, and the assignment states the shape the step adds beside the step that adds it.
       */
      (data as Partial<HealthState>).chrome ??= null;
    },
    description: "Add the Chrome version record"
  }
};

/* Reads one top-level map of a parsed health.json, answering an empty map when the file holds anything but a plain object there, so the migrations and the load
 * walk a map whatever a hand edit or a damaged file left in its place. The values pass through as read, because the migrations and the load adopt each one.
 */
const mapOrEmpty = <T>(value: Record<string, T> | undefined): Record<string, T> => isPlainObject(value) ? value : {};

/* Transactional store for health.json. The parser tolerates the absence of any top-level data field so older files (and partial writes from prior versions
 * predating those keys) load cleanly, and reads a map that is not a plain object as an empty one and a Chrome version record it cannot read as none, so no
 * migration or load step throws on it. Legacy bare-number sign-in states pass through the parser unmodified - the framework runs migrations after parse, so the
 * v1 to v2 migration is what transforms them - and so do a file's legacy maps, which the schema steps read. The beforeWrite hook emits framework metadata
 * alongside the data; data fields are emitted unconditionally since the runtime always populates them on every flush, and a legacy map is never emitted.
 */
const healthStore = createFileStore<HealthState>({

  beforeWrite: (data: HealthState): unknown => {

    const output: Record<string, unknown> = { chrome: data.chrome, deliveredSizes: data.deliveredSizes, schemaVersion: data.schemaVersion, signIns: data.signIns,
      sites: data.sites, sources: data.sources };

    if(data.migrationsApplied.length > 0) {

      output["migrationsApplied"] = data.migrationsApplied;
    }

    return output;
  },
  currentSchemaVersion: CURRENT_HEALTH_SCHEMA_VERSION,
  defaultValue: (): HealthState => ({ chrome: null, deliveredSizes: {}, migrationsApplied: [], schemaVersion: CURRENT_HEALTH_SCHEMA_VERSION, signIns: {},
    sites: {}, sources: {} }),
  getSchemaVersion: (data: HealthState): number => data.schemaVersion,
  label: "health state",
  migrations: healthMigrations,
  parse: (raw: string): HealthState => {

    const parsed = JSON.parse(raw) as Partial<LegacyHealthState>;

    let schemaVersion = 1;

    if((typeof parsed.schemaVersion === "number") && Number.isFinite(parsed.schemaVersion) && (parsed.schemaVersion >= 1)) {

      schemaVersion = Math.floor(parsed.schemaVersion);
    }

    const migrationsApplied: string[] = [];

    if(Array.isArray(parsed.migrationsApplied)) {

      for(const entry of parsed.migrationsApplied) {

        if(typeof entry === "string") {

          migrationsApplied.push(entry);
        }
      }
    }

    const state: LegacyHealthState = {

      chrome: adoptChromeVersion(parsed.chrome),
      deliveredSizes: mapOrEmpty(parsed.deliveredSizes),
      migrationsApplied,
      schemaVersion,
      signIns: mapOrEmpty(parsed.signIns),
      sites: mapOrEmpty(parsed.sites),
      sources: mapOrEmpty(parsed.sources)
    };

    /* A file older than schema 5 keys its records by channel, and one older than schema 8 keys its sign-in states and attempt records by domain, v1's states as
     * bare numbers. The schema steps read those maps and convert them, so each is handed through as read for them alone.
     */
    for(const legacyMap of [ "channels", "domains", "loginAttempts" ] as const) {

      const value = parsed[legacyMap];

      if(isPlainObject(value)) {

        state[legacyMap] = value;
      }
    }

    return state;
  },
  path: getHealthFilePath,
  recordMigration: (data: HealthState, description: string): void => {

    data.migrationsApplied.push(description);
  },
  setSchemaVersion: (data: HealthState, version: number): void => { data.schemaVersion = version; }
});

/**
 * Loads the health state from health.json into memory. Expired and malformed results and sign-in states are dropped during loading, and so are the entries
 * and the delivered-size records of every source the defined source keys lack. Called once at startup from app.ts. Loading is also what arms persistence -
 * writeHealthState serializes the in-memory maps only once this function has read health.json cleanly. A load whose read failed or found no usable copy of the
 * file leaves the maps empty and persistence off until a load reads the file cleanly, which in production is the next start, and warns of that once.
 * @param definedSourceKeys - A caller passes every source key the defined channels list, disabled channels and their service variants included, to evict the
 *   entries and the delivered-size records of removed channels and sources at load, and an explicit null to keep every entry. The parameter takes no default, so
 *   a caller that omits the sweep is a type error.
 * @param clock - The clock every stamp and expiry test reads and the flush debounce arms on; defaults to the system clock.
 */
export async function loadHealthState(definedSourceKeys: Nullable<ReadonlySet<string>>, clock: Clock = systemClock): Promise<void> {

  /* A load is the store's one establishment, so it retires whatever debounce the previous registry held and every lapse one-shot, and puts the store on the
   * caller's clock. A flush armed before the load would otherwise fire afterwards and rewrite the state the load just read, and a lapse would fire on the clock
   * the store left.
   */
  healthTimers.dispose();
  disposeSourceLapses();
  healthClock = clock;
  healthTimers = new TimerRegistry({ clock });

  const result = await healthStore.read();
  const now = clock.now();

  // A source the defined keys lack takes its entry and its records with it, which is the eviction its deletion, or its channel's, earns.
  const isDefined = (key: string): boolean => (definedSourceKeys === null) || definedSourceKeys.has(key);

  // A stored state is adopted at the load boundary, a value the adopter cannot read and a verified state past the TTL left out.
  const adoptState = (states: Map<string, SignInStateEntry>, key: string, value: unknown): void => {

    const state = adoptSignInState(value);

    if(state && !isSignInStateExpired(state, now)) {

      states.set(key, state);
    }
  };

  // A stored link entry is adopted where the file holds one, a value the adopter cannot read left out.
  const adoptLink = (links: Map<string, LinkEntry>, key: string, value: unknown): void => {

    const link = adoptLinkEntry(value);

    if(link) {

      links.set(key, link);
    }
  };

  // A write made while the file was read armed a lapse for the entry it wrote, so the lapses go with the entries the load replaces.
  disposeSourceLapses();
  sourceHealth.clear();
  deliveredSizes.clear();
  signInStates.clear();
  siteStates.clear();
  loginAttempts.clear();
  signInLinks.clear();
  siteLinks.clear();
  chromeVersion = null;

  /* A read that failed, or found no usable copy of the file, leaves the maps empty and the write chokepoint shut, for the reason healthStateLoaded states. A mark
   * made from here on lives in memory alone, and the file is left as it is for a person, after the store's own line about the read. A later load that reads the
   * file cleanly opens the chokepoint again.
   */
  healthStateLoaded = !result.parseError && !result.readError;

  if(!healthStateLoaded) {

    LOG.warn("The health state could not be read, so changes to it stay in memory until PrismCast restarts and health.json is left as it is.");

    return;
  }

  chromeVersion = result.data.chrome;

  for(const [ key, value ] of Object.entries(result.data.sources)) {

    const entry = isDefined(key) ? adoptSourceHealthEntry(value, now) : null;

    if(entry) {

      sourceHealth.set(key, entry);
    }
  }

  /* Each sign-in record's entry splits into its state, its attempt record and its link entry, and each site's into its state and its link entry. The attempt
   * record is adopted only where the entry holds one, because the adopter reads any value, an absent one included, as a standing record, and a sign-in holding a
   * state alone would otherwise load a record that holds back every automatic login on it until a login check lifts it. Every record an entry holds is kept,
   * whatever it holds, because a standing record's presence is what stops another attempt on its sign-in, and a too-slow one carries its count.
   */
  for(const [ id, value ] of Object.entries(result.data.signIns)) {

    const entry: SignInContainer = isPlainObject(value) ? value : {};

    adoptState(signInStates, id, entry.state);
    adoptLink(signInLinks, id, entry.link);

    if(entry.attempt !== undefined) {

      loginAttempts.set(id, adoptLoginAttemptEntry(entry.attempt));
    }
  }

  for(const [ domain, value ] of Object.entries(result.data.sites)) {

    const entry: SiteContainer = isPlainObject(value) ? value : {};

    adoptState(siteStates, domain, entry.state);
    adoptLink(siteLinks, domain, entry.link);
  }

  for(const [ key, value ] of Object.entries(result.data.deliveredSizes)) {

    const entry = isDefined(key) ? adoptDeliveredSizeEntry(value) : null;

    if(entry) {

      deliveredSizes.set(key, entry);
    }
  }

  // Each source the load kept holds its lapse from here, on the caller's clock, so a band read from the persisted results lifts on time across a restart.
  for(const key of sourceHealth.keys()) {

    armSourceLapse(key);
  }

  /* The maps hold what health.json describes from here on, in the form the load derives, with expired, malformed and removed-channel entries dropped and any
   * migration applied, so the load counts as a change and the first flush after it writes that form.
   */
  healthVersion++;

  const sourceCount = sourceHealth.size;
  const stateCount = signInStates.size + siteStates.size;

  if((sourceCount > 0) || (stateCount > 0)) {

    LOG.info("Loaded health state for %d sources and %d sign-in states.", sourceCount, stateCount);
  }
}

/* Composes health.json's signIns map from the state map, the attempt map and the link map: each sign-in record holding a state, an attempt record or a link entry
 * takes one entry with the fields it holds, so no entry stands empty and no field is written without a value.
 */
function composeSignInEntries(): Record<string, SignInContainer> {

  const entries = new Map<string, SignInContainer>(Array.from(signInStates, ([ id, state ]) => [ id, { state } ]));

  for(const [ id, attempt ] of loginAttempts) {

    entries.set(id, { ...entries.get(id), attempt });
  }

  for(const [ id, link ] of signInLinks) {

    entries.set(id, { ...entries.get(id), link });
  }

  return Object.fromEntries(entries);
}

/* Composes health.json's sites map from the state map and the link map on the terms composeSignInEntries takes: each site holding a state or a link entry takes
 * one entry with the fields it holds, so a site holding a link entry and no state is written as its link alone.
 */
function composeSiteEntries(): Record<string, SiteContainer> {

  const entries = new Map<string, SiteContainer>(Array.from(siteStates, ([ domain, state ]) => [ domain, { state } ]));

  for(const [ domain, link ] of siteLinks) {

    entries.set(domain, { ...entries.get(domain), link });
  }

  return Object.fromEntries(entries);
}

/**
 * Writes the current in-memory health maps to health.json via the transactional file store. Health writes always emit the full state - there is no per-key delta
 * semantic. Shared by the debounced flushHealthState (on the timer) and writeHealthStateNow, the immediate write that flushHealthStateNow (on shutdown) and
 * recordLoginAttempt go through, so every write has one definition. The write is gated on a clean load, so neither path can persist the empty startup
 * state, or the defaults a load that could not read the file left, over the file. A landed write records the change version its mutate callback read as the
 * persisted version, which writeHealthStateNow compares to tell whether anything changed since, and which recordLoginAttempt reads for its answer.
 * @returns A promise that resolves to true once the store has committed the write, and to false when the load gate skipped it, before a load or after one that
 *   could not read the file.
 */
async function writeHealthState(): Promise<boolean> {

  /* Until a load has read health.json cleanly, the in-memory maps are empty or defaults rather than authoritative, and serializing them would replace the file with
   * nothing. A shutdown signal arriving between the signal handlers being installed and the load completing takes exactly that path, and so does every write
   * after a load whose read failed or found no usable copy of the file. The skip is silent: before the load there is genuinely nothing to persist yet, and after a
   * failed read the load has already warned once. The gate governs this function's serialization of the in-memory maps and nothing else - the file store
   * framework's schema-migration persist is a separate, disk-derived write that must proceed regardless of whether this module has loaded.
   */
  if(!healthStateLoaded) {

    return false;
  }

  // Shed expired entries before serializing so the on-disk record never carries stale state and the in-memory maps stay bounded across the process lifetime. This is
  // the periodic chokepoint - every write of a result or a sign-in state schedules a flush through here, so pruning at this point keeps both memory and disk free
  // of expired entries.
  pruneExpiredEntries();

  /* The callback reads the change version in the same synchronous stretch that copies the maps, so the version this write records is exactly the state it
   * wrote. A change made after the copy bumps the change version past it, which leaves that change to a later write.
   */
  let writtenVersion = healthVersion;

  await healthStore.mutate((state) => {

    writtenVersion = healthVersion;
    state.chrome = chromeVersion;
    state.deliveredSizes = Object.fromEntries(deliveredSizes);
    state.signIns = composeSignInEntries();
    state.sites = composeSiteEntries();
    state.sources = Object.fromEntries(sourceHealth);
  });

  persistedVersion = writtenVersion;

  return true;
}

/**
 * Arms the debounced write of the in-memory health state to health.json. Debounced - multiple calls within FLUSH_DELAY are coalesced into a single write, and the
 * registry's replace-on-register rule under one key is the debounce itself: a second arm inside the window retires the first. Every result, delivery, sign-in
 * state change, delivered-size record, lift or end of an attempt record, and change of Chrome's version arms through here, so the arm is where each of them
 * bumps the change version; the prune and the read-path deletions arm nothing and reach disk with the next write. The write the timer starts becomes the
 * module's pending write, which every immediate write awaits, and the store's serialization queue runs it behind any write still in flight.
 */
export function flushHealthState(): void {

  healthVersion++;

  healthTimers.setTimeout(FLUSH_TIMER_KEY, () => {

    pendingWrite = writeHealthState().catch((error: unknown): boolean => {

      LOG.warn("Failed to write health state: %s.", (error instanceof Error) ? error.message : String(error));

      return false;
    });
  }, FLUSH_DELAY);
}

/**
 * Writes the health state at once rather than at the debounce, and answers whether it wrote. It retires the armed debounce first, since this write carries whatever
 * that one would have, then awaits the module's pending write, so a write already under way lands before the comparison, and then writes only when the change
 * version is newer than the version the last landed write recorded. The write becomes the module's pending write, which never rejects: a store failure is handed
 * to the caller's report, so each caller logs it in its own line, and settles to false, so the next write that awaits this one carries on.
 * @param reportFailure - Logs the write's failure in the caller's own words, given the failure's message.
 * @returns A promise that resolves to true when this call wrote the state, and to false when nothing changed since the last landed write, when the load gate
 *   skipped the write, before a load or after one that could not read the file, or when the write failed.
 */
async function writeHealthStateNow(reportFailure: (message: string) => void): Promise<boolean> {

  healthTimers.clear(FLUSH_TIMER_KEY);

  await pendingWrite;

  if(persistedVersion === healthVersion) {

    return false;
  }

  pendingWrite = writeHealthState().catch((error: unknown): boolean => {

    reportFailure((error instanceof Error) ? error.message : String(error));

    return false;
  });

  return pendingWrite;
}

/**
 * Flushes the health state to disk on shutdown, cancelling any pending debounced write, and answers whether it wrote. It writes through writeHealthStateNow, so a
 * debounced write already under way lands before the comparison, and only a change newer than the last landed write is written. An exit that follows a debounced
 * write by moments rewrites nothing, while a change made inside the FLUSH_DELAY window, or one a failed write left unpersisted, is written before the process
 * exits.
 * @returns A promise that resolves to true when this flush wrote the state, and to false when nothing changed since the last landed write, when the load gate
 * skipped the write, before a load or after one that could not read the file, or when the write failed.
 */
export async function flushHealthStateNow(): Promise<boolean> {

  // Best-effort write: a store failure during shutdown is logged and settles to false rather than rejecting, so the exit carries on, and so does the next flush,
  // which awaits this write as the pending one. This mirrors the debounced path's catch above - each write path logs and continues on error rather than throwing.
  return writeHealthStateNow((message) => {

    LOG.warn("Failed to write health state during shutdown: %s.", message);
  });
}

/* Publishes a change of a source that records no result and moves no sign-in state - a lapse, a delivery or a learned size - which the health bridge turns into
 * a patch of the source's channel, because each moves what automatic ranking reads of the source.
 */
export function publishSourceChange(sourceKey: string): void {

  healthEmitter.emit("healthChanged", { channelKey: "", source: sourceKey, subject: null, timestamp: healthClock.now() } satisfies HealthEvent);
}

// Disposes every source's lapse one-shot, as a load does when it replaces the entries they watch.
function disposeSourceLapses(): void {

  for(const lapse of sourceLapses.values()) {

    lapse[Symbol.dispose]();
  }

  sourceLapses.clear();
}

// Removes a source's entry and disposes its lapse one-shot, the one removal every path that drops an entry takes, so no lapse outlives the entry it watches.
export function dropSourceEntry(sourceKey: string): void {

  sourceHealth.delete(sourceKey);
  sourceLapses.get(sourceKey)?.[Symbol.dispose]();
  sourceLapses.delete(sourceKey);
}

/* Drops a source's results past HEALTH_TTL, and its entry when neither a result nor a delivery is left. The prune and a lapse share it, and neither arms a flush,
 * so the drop reaches disk with the next write.
 */
function shedAgedResults(sourceKey: string, entry: SourceHealthEntry, now: number): void {

  const kept = entry.results.filter(({ at }) => !isHealthExpired(at, now));

  if((kept.length === 0) && !entry.delivery) {

    dropSourceEntry(sourceKey);
  } else if(kept.length < entry.results.length) {

    sourceHealth.set(sourceKey, { ...entry, results: kept });
  }
}

/**
 * Arms a source's lapse one-shot at the next moment its band or its results move with no write: the oldest failure its band counts turning BAND_WINDOW_MS old,
 * or its oldest result turning HEALTH_TTL old, whichever comes first, disposing the one it replaces. A source with neither holds none. The one-shot is armed on
 * the store's clock outside the stream context of the write that arms it, as the demotion memory arms its expiries, because publishing a lapse is the process's
 * work and no stream's, and none holds the process open.
 * @param sourceKey - The source's key.
 */
export function armSourceLapse(sourceKey: string): void {

  sourceLapses.get(sourceKey)?.[Symbol.dispose]();
  sourceLapses.delete(sourceKey);

  const results = sourceHealth.get(sourceKey)?.results ?? [];
  const clock = healthClock;
  const now = clock.now();
  const [failure] = readBandFailures(results, now);
  const [oldest] = results;
  const moments = [ ...(failure ? [failure.at + BAND_WINDOW_MS] : []), ...(oldest ? [oldest.at + HEALTH_TTL] : []) ];

  if(moments.length === 0) {

    return;
  }

  sourceLapses.set(sourceKey, runOutsideStreamContext(() => clock.schedule(() => { lapseSource(sourceKey); }, Math.max(Math.min(...moments) - now, 0),
    { unref: true })));
}

/**
 * Fires a source's lapse: drops the source's aged results, publishes its change and arms its next lapse. The fire reads the store alone, so a source no channel
 * lists any more, its channel or the source removed while PrismCast runs, drops and publishes as any other, and its event patches no row.
 * @param sourceKey - The source's key.
 */
function lapseSource(sourceKey: string): void {

  sourceLapses.delete(sourceKey);

  const entry = sourceHealth.get(sourceKey);

  if(entry) {

    shedAgedResults(sourceKey, entry, healthClock.now());
  }

  publishSourceChange(sourceKey);
  armSourceLapse(sourceKey);
}

/**
 * Writes the health state at once for a durable record a caller just set, the automatic login's attempt record or a TV Everywhere login's start, and answers whether
 * health.json holds it, so a password or a click never runs ahead of its trace. The record's change takes a version of its own, which a landed write has to
 * reach, and the record must still stand at the answer, as the caller's test reads it.
 * @param stands - Answers whether the record the caller set still stands.
 * @returns True once a landed write copied the maps at or after the record's change while the record still stands, and false otherwise.
 */
export async function writeRecordNow(stands: () => boolean): Promise<boolean> {

  // The record is a change as a mark's arm is, and the version it takes is the one a landed write has to reach for the answer to be true.
  const recordedVersion = ++healthVersion;

  await writeHealthStateNow((message) => {

    LOG.warn("Failed to write health state: %s.", message);
  });

  /* A landed write at or after the record's version lacks the record when a lift came before the write copied the maps, so the answer also asks that the record
   * still stands, and a lift, a load or a record set in its place before the answer reads false.
   */
  return (persistedVersion !== null) && (persistedVersion >= recordedVersion) && stands();
}

/**
 * Reports whether the latest load read health.json cleanly. A record can land only once one has, because until then the write chokepoint stays shut, before any
 * load and after one that could not read the file, so recordLoginAttempt answers false whatever it is asked.
 * @returns True when the latest load read health.json cleanly.
 */
export function isHealthStateLoaded(): boolean {

  return healthStateLoaded;
}
