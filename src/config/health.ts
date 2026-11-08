/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.ts: Channel health, domain authentication, and delivered-size state persistence for PrismCast.
 */
import { LOG, isPlainObject } from "../utils/index.ts";
import type { Nullable, PixelSize } from "../types/index.ts";
import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import { largerSize, pixelArea, sameSize } from "../types/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import { EventEmitter } from "node:events";
import type { Migration } from "./persistence.ts";
import { createFileStore } from "./persistence.ts";
import { getHealthFilePath } from "./paths.ts";

/* This module tracks these kinds of observed state, each with a lifetime rule of its own:
 *
 * 1. Channel health - did the last tune attempt for a specific channel succeed or fail, and which source did it reach? Each channel's health is independent, and
 *    each record names the source its tune reached and the channel's first source when that tune began. A record stands while the channel's first source is still
 *    that one: a read under another first source deletes it, so a first source that moves away and comes back finds no record from before the move.
 *
 *    Downgrade note: an older binary reading a v4 health file reads each record by the domain it still carries, and a record such a binary writes names no
 *    source, so its first read here deletes it.
 *
 * 2. Domain authentication - a per-domain tri-state: verified (green), needs-sign-in (red), or unknown (no entry). Verified is proven by success: one successful tune
 *    on any channel from a domain, a validated channel discovery for the domain's service, or a session renewal that finds the login live turns the entire domain
 *    green. Needs-sign-in is proven by inspection: a tune that fails, a discovery that returns zero channels, and a session renewal that finds no session each read
 *    the page they landed on while it is still open, and only a confirmed reading of the provider's login page, or of the provider's own site holding no session,
 *    sets the state - a page-shape reading of what is actually on screen, not the redirect-URL or login-page guessing that a heuristic-first design would need. A
 *    needs-sign-in entry clears on a confirmed login, whose fresh verification overwrites it to verified, or on the user's dismissal of the service's login alert,
 *    which removes it back to unknown, and on nothing else: a non-empty discovery that cannot prove paid access leaves it standing, because channels coming back
 *    without that proof say nothing about the login the entry reports.
 *
 *    TTL semantics: verified entries expire after HEALTH_TTL because verification is aging evidence - a week-old success no longer proves the session is still valid.
 *    Needs-sign-in entries are exempt from the TTL: the entry describes a standing account condition that only new evidence resolves, so letting it lapse silently
 *    would just hide the problem it exists to surface. Boundedness survives the exemption because entries are keyed by the finite provider/domain set and every
 *    needs-sign-in entry is removed on the verified overwrite or the user's dismissal.
 *
 *    Downgrade note: an older binary performing a forward-compatible read of a v2 health file treats every domain entry (including needs-sign-in) as a truthy verified
 *    value and renders it green. The state is advisory and self-heals on the next mark or load, so this is accepted rather than defended against.
 *
 * 3. Delivered sizes - the width and height each of a source's recent healthy streams delivered, learned on one domain. The largest record is the source's
 *    learned size, which the capture-surface resolver fits the capture to. A delivered size is an observation about the source rather than a tune verdict, so the
 *    records live in a map of their own: a mark replaces a channel's tune status whole and the TTL expires it, and the records outlive the mark and the TTL
 *    alike. No TTL applies, because the size a site delivers does not age the way a sign-in does. Boundedness comes from the keys instead: the load drops the
 *    records of a source the defined source keys lack, a stream on a different domain replaces the records it finds, and each entry holds at most
 *    DELIVERED_SIZE_HISTORY records. No health event is emitted for them, because the channel table shows nothing of them.
 *
 *    Downgrade note: an older binary writing a v3 health file emits only the maps it knows, so the delivered-size records are dropped and the next healthy
 *    streams learn them again.
 *
 * State is persisted to health.json in the data directory with a 2-second debounce to avoid excessive writes during rapid tune attempts. Expired channel health and
 * domain auth entries are filtered out at load time, and those maps are kept bounded for the life of the process by pruning expired entries at the write
 * chokepoint (writeHealthState) and on snapshot (getHealthSnapshot); the read paths additionally drop the single stale key they touch.
 */

// Types.

type HealthStatus = "failed" | "success";

/**
 * Authentication status for a domain. "verified" means success evidence exists within the TTL window; "needsLogin" means a confirmed provider auth wall was observed
 * and the user must sign in. The unknown state is represented by the absence of an entry.
 */
export type DomainAuthStatus = "needsLogin" | "verified";

/**
 * A domain's authentication state entry.
 */
export interface DomainAuthEntry {

  // The domain's authentication status.
  status: DomainAuthStatus;

  // Unix millisecond timestamp: when success evidence was recorded (verified) or when the auth wall was detected (needsLogin).
  timestamp: number;
}

/**
 * What a tune's health mark names: the source the tune reached, the channel's first source when the tune began, and the auth domain of the source it reached.
 */
export interface MarkedTune {

  // The auth domain of the source the tune reached, which the mark's event names and a success may verify.
  domain: string;

  // The channel's first source when the tune began. The record stands while the channel's first source is this one.
  firstSource: string;

  // The key of the source the tune reached, which the record describes.
  source: string;
}

interface ChannelHealthEntry extends MarkedTune {

  // Whether the last tune succeeded or failed.
  status: HealthStatus;

  // Unix millisecond timestamp for TTL expiry.
  timestamp: number;
}

interface DeliveredSizeEntry {

  // The domain the sizes were learned on. A source whose URL moves to another domain delivers from another service, so its records are replaced rather than
  // carried across.
  domain: string;

  // One record per recent healthy stream, oldest first.
  sizes: PixelSize[];
}

interface HealthState {

  channels: Record<string, ChannelHealthEntry>;

  // The delivered-size records, keyed by source key. They carry no timestamp, so no TTL reaches them.
  deliveredSizes: Record<string, DeliveredSizeEntry>;

  // Domain auth entries carry a status and a timestamp. The unknown state is the absence of an entry.
  domains: Record<string, DomainAuthEntry>;

  // Audit trail of schema migrations applied to this file. Managed by the file store framework's migration runner.
  migrationsApplied: string[];

  // Schema version. Managed by the file store framework's migration runner. Files predating this field are treated as version 1.
  schemaVersion: number;
}

/**
 * Event payload emitted when channel health or domain auth state changes.
 */
export interface HealthEvent {

  channelKey: string;
  domain: string;
  status: HealthStatus | "needsLogin";
  timestamp: number;
}

/**
 * Snapshot of current health state for SSE initial payload.
 */
export interface HealthSnapshot {

  channels: Record<string, { domain: string; status: HealthStatus; timestamp: number }>;
  domains: Record<string, DomainAuthEntry>;
}

// Health event emitter. Fires on every domain auth or channel health mutation so SSE clients receive real-time indicator updates.
const healthEmitter = new EventEmitter();

// Each production subscriber holds one listener for the life of the process. We still lift the cap from Node's default of 10 to 100 as headroom for the test
// suite's repeated subscribe/unsubscribe cycles within a shared process, avoiding a spurious MaxListenersExceededWarning.
healthEmitter.setMaxListeners(100);

// Constants.

// Entries older than 7 days are pruned at load time.
const HEALTH_TTL = 7 * 24 * 60 * 60 * 1000;

// Debounce interval for writes to health.json.
const FLUSH_DELAY = 2000;

// The registry key the flush debounce is armed under. One key means a second arm inside the window replaces the first rather than adding to it.
const FLUSH_TIMER_KEY = "flush";

/* How many recent healthy streams a source keeps a delivered-size record for. The learned size is the largest of the kept records, so one degraded night cannot
 * lower it, and a site that moves to a lower tier lowers it once that many consecutive streams have delivered the smaller size.
 */
const DELIVERED_SIZE_HISTORY = 3;

// Returns true if the given timestamp is older than HEALTH_TTL. The instant is the caller's, read once per operation, so a prune or a load compares every entry
// against one reading rather than against a clock that moves underneath the loop.
const isHealthExpired = (timestamp: number, now: number): boolean => (now - timestamp) >= HEALTH_TTL;

/* Returns true when a domain auth entry has aged out. Only verified entries expire - verification is aging evidence with a shelf life. Needs-sign-in entries are
 * exempt: they describe a standing account condition that only new evidence (a login followed by success) or the user's dismissal resolves. This predicate
 * is the single expression of that status-aware TTL rule, shared by the load filter, the bulk prune, and the single-key read path. The instant is the caller's,
 * on the same terms as isHealthExpired.
 */
const isDomainAuthExpired = (entry: DomainAuthEntry, now: number): boolean => (entry.status === "verified") && isHealthExpired(entry.timestamp, now);

/* Converts a persisted domain auth value to the entry shape. Bare numbers are the legacy timestamp form, whose presence meant verified. The v1 to v2 schema migration
 * converts whole files through this function, and the load path applies it per-value as well: an older binary performing a forward-compatible read of a v2 file
 * writes bare numbers back into it without downgrading the schema version, so the migration never re-runs for that file and tolerance has to live at the load
 * boundary too. One converter, two call sites, one definition of the legacy form.
 */
const adoptDomainAuthValue = (value: number | DomainAuthEntry): DomainAuthEntry => (typeof value === "number") ? { status: "verified", timestamp: value } : value;

// Returns true when a value is a whole number of pixels above zero, the only dimension a delivered size can have.
const isPixelDimension = (value: unknown): value is number => Number.isInteger(value) && ((value as number) > 0);

/* Returns true when a value is a delivered size the store keeps. The record verbs and the load share this one test, so a record the verbs accept is a record the
 * next load keeps, and a size the load would drop - a zero read before the video has a frame, say - is never recorded in the first place.
 */
const isDeliveredSize = (value: unknown): value is PixelSize => isPlainObject(value) && isPixelDimension(value["height"]) && isPixelDimension(value["width"]);

// Copies exactly the width and height of a size, so a wider object a caller hands in - a capture surface carrying its reason - never reaches health.json.
const copySize = ({ height, width }: PixelSize): PixelSize => ({ height, width });

// The largest of a source's records by pixel area, the learned size getLearnedSize returns and the record verbs report. Ties go to the newer record.
const largestSize = (sizes: readonly PixelSize[]): PixelSize => sizes.reduce((largest, size) => (pixelArea(size) >= pixelArea(largest)) ? size : largest);

/* The learned size a write of a source's records on one domain moved the source to: the largest record after the write when no record stood before it or when
 * it differs from the largest before it in width or height, and null when the learned size stands as it was. The record verbs report through this one comparison.
 */
const movedLearnedSize = (before: readonly PixelSize[], after: readonly PixelSize[]): Nullable<PixelSize> => {

  const learned = largestSize(after);

  return ((before.length === 0) || !sameSize(largestSize(before), learned)) ? copySize(learned) : null;
};

/* Adopts a persisted delivered-size entry at the load boundary, returning it in exactly the shape the store writes, or null when it is malformed: a domain that is
 * not a string, or sizes that are not one to DELIVERED_SIZE_HISTORY delivered sizes. health.json is hand-editable, so the load keeps an entry it can trust and
 * drops one it cannot whole, the way it adopts domain values rather than passing them through.
 */
const adoptDeliveredSizeEntry = (value: unknown): Nullable<DeliveredSizeEntry> => {

  if(!isPlainObject(value)) {

    return null;
  }

  const domain = value["domain"];
  const sizes = value["sizes"];

  if((typeof domain !== "string") || !Array.isArray(sizes) || (sizes.length === 0) || (sizes.length > DELIVERED_SIZE_HISTORY) || !sizes.every(isDeliveredSize)) {

    return null;
  }

  return { domain, sizes: sizes.map(copySize) };
};

// In-memory state.

/* The maps below are the store, and loadHealthState is what establishes it: the maps are hydrated there, and the clock and the registry under them are set
 * there too, so one call decides where every stamp, every expiry test, and the flush debounce take their time from.
 */
const channelHealth = new Map<string, ChannelHealthEntry>();

// Domain authentication state. The unknown state is the absence of an entry; verified and needs-sign-in are entry-valued per DomainAuthEntry.
const domainAuth = new Map<string, DomainAuthEntry>();

/* The delivered-size records, keyed by source key, so each source of a channel keeps its own: a fallback that plays records under its own key and leaves every
 * other source's records standing. A record made on another domain replaces the source's entry, and a read on another domain deletes it, so only the source's
 * own reads move its records.
 */
const deliveredSizes = new Map<string, DeliveredSizeEntry>();

// The clock every stamp and every expiry test in this module reads. loadHealthState sets it, so a test's load puts the whole store on its own clock.
let healthClock: Clock = systemClock;

// The registry the flush debounce lives on. The library's default clock is the system clock, so the registry that exists before any load arms platform timers,
// which is what a mark made before the load needs; loadHealthState replaces it with one built on the caller's clock.
let healthTimers = new TimerRegistry();

/* Whether the initial load has hydrated the maps above. Every map starts empty, so they describe real state only once loadHealthState has read health.json into
 * them...writeHealthState consults this so a shutdown signal arriving before the load completes cannot overwrite a populated health.json with the empty maps.
 */
let healthStateLoaded = false;

/* The change version and the persisted version, which let the shutdown flush skip a write when nothing changed since the last write landed. The change version counts the
 * changes the maps have taken: every arm of the debounce bumps it, every mark, delivered-size record and first-source retire arms one, and the load bumps it too, because
 * the load re-derives the file in memory. The prune and the other read-path deletions arm nothing, so they reach disk with the next write, each deleting an entry the
 * next load or read deletes again. The persisted version is the change version the last landed write read as it copied the maps, and null until a write has landed, so a
 * flush before any write reaches the load gate rather than skipping on a comparison. A failed write never advances it, so the versions stay apart and the shutdown flush
 * retries the write.
 */
let healthVersion = 0;
let persistedVersion: Nullable<number> = null;

/* The latest write, debounced or immediate, settled to whether it wrote. Every write replaces it, and the store's serialization queue runs writes in the order
 * they were made, so awaiting the latest write awaits every earlier one. It never rejects, because each write path logs its own failure and settles to false.
 */
let pendingWrite: Promise<boolean> = Promise.resolve(false);

/* Drops every expired entry from the channel health and domain auth maps so they stay bounded for the life of the process. Without this they would only ever
 * grow - read paths only delete the single stale key they touch, never the untouched remainder, so a channel tuned once and never revisited would linger forever. We run
 * this at the single write chokepoint (writeHealthState) so the on-disk record never carries stale entries, and again from getHealthSnapshot so a long-lived
 * process that stops mutating still sheds its expired state. The delivered-size map carries no timestamp and is bounded by its keys instead, so the prune leaves
 * it alone.
 */
const pruneExpiredEntries = (): void => {

  const now = healthClock.now();

  for(const [ key, entry ] of channelHealth) {

    if(isHealthExpired(entry.timestamp, now)) {

      channelHealth.delete(key);
    }
  }

  for(const [ key, entry ] of domainAuth) {

    if(isDomainAuthExpired(entry, now)) {

      domainAuth.delete(key);
    }
  }
};

// Persistence.

/* Current schema version for health.json.
 *
 * Version history:
 *   1 - Original. Domain auth entries are bare Unix millisecond timestamps; the presence of a non-expired value means verified.
 *   2 - Status-bearing domain auth. Each domain value becomes { status, timestamp } so a domain can carry the needs-sign-in state alongside verified.
 *   3 - Delivered-size records. A top-level deliveredSizes map holds the sizes each source's recent healthy streams delivered, beside channels and domains.
 *   4 - Source-naming channel records. Each channel record names the source its tune reached and the channel's first source when that tune began.
 */
const CURRENT_HEALTH_SCHEMA_VERSION = 4;

/* Declarative schema migrations. The file store framework runs these in order from the file's stored schemaVersion up to CURRENT_HEALTH_SCHEMA_VERSION, stamping the
 * new version and recording the description in migrationsApplied after each application. Apply functions mutate the data in place.
 */
const healthMigrations: Record<number, Migration<HealthState>> = {

  2: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: v1 files store bare-number timestamps that the parser passes through unmodified so this migration can transform them.
       * Values already in the entry shape pass through the converter untouched, so the migration is safe to run more than once over partially-converted content.
       */
      const domains = data.domains as Record<string, number | DomainAuthEntry>;

      for(const [ domain, value ] of Object.entries(domains)) {

        domains[domain] = adoptDomainAuthValue(value);
      }
    },
    description: "Convert bare-number domain auth timestamps to status-bearing entries"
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
      const channels = data.channels as Record<string, Nullable<Partial<ChannelHealthEntry>>>;

      data.channels = Object.fromEntries(Object.entries(channels).filter(([ , entry ]) => (typeof entry?.source === "string"))) as Record<string, ChannelHealthEntry>;
    },
    description: "Drop channel records that name no source"
  }
};

/* Transactional store for health.json. The parser tolerates the absence of any top-level data field so older files (and partial writes from prior versions
 * predating those keys) load cleanly. Legacy bare-number domain values pass through the parser unmodified - the framework runs migrations after parse, so the v1 to v2
 * migration is what transforms them. The beforeWrite hook emits framework metadata alongside the data; data fields are emitted unconditionally since the runtime
 * always populates them on every flush.
 */
const healthStore = createFileStore<HealthState>({

  beforeWrite: (data: HealthState): unknown => {

    const output: Record<string, unknown> = { channels: data.channels, deliveredSizes: data.deliveredSizes, domains: data.domains, schemaVersion: data.schemaVersion };

    if(data.migrationsApplied.length > 0) {

      output["migrationsApplied"] = data.migrationsApplied;
    }

    return output;
  },
  currentSchemaVersion: CURRENT_HEALTH_SCHEMA_VERSION,
  defaultValue: (): HealthState => ({ channels: {}, deliveredSizes: {}, domains: {}, migrationsApplied: [], schemaVersion: CURRENT_HEALTH_SCHEMA_VERSION }),
  getSchemaVersion: (data: HealthState): number => data.schemaVersion,
  label: "health state",
  migrations: healthMigrations,
  parse: (raw: string): HealthState => {

    // The domains field is typed as a value union here rather than as the current entry shape: v1 files hold bare numbers, and the migration (which runs after
    // parse) is what converts them. Parse must hand those values through unmodified or the migration would have nothing to transform.
    const parsed = JSON.parse(raw) as Partial<Omit<HealthState, "domains">> & { domains?: Record<string, number | DomainAuthEntry> };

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

    return {

      channels: parsed.channels ?? {},
      deliveredSizes: parsed.deliveredSizes ?? {},
      domains: (parsed.domains ?? {}) as Record<string, DomainAuthEntry>,
      migrationsApplied,
      schemaVersion
    };
  },
  path: getHealthFilePath,
  recordMigration: (data: HealthState, description: string): void => {

    data.migrationsApplied.push(description);
  },
  setSchemaVersion: (data: HealthState, version: number): void => { data.schemaVersion = version; }
});

/**
 * Loads the health state from health.json into memory. Expired entries are pruned during loading, and so are the delivered-size records of every source the
 * defined source keys lack. Called once at startup from app.ts. Loading is also what arms persistence - writeHealthState serializes the in-memory maps only once
 * this function has hydrated them from disk.
 * @param definedSourceKeys - A caller passes every source key the defined channels list, disabled channels and their service variants included, to evict the
 *   delivered-size records of removed channels and sources at load, and an explicit null to keep every entry. The parameter takes no default, so a caller that
 *   omits the sweep is a type error.
 * @param clock - The clock every stamp and expiry test reads and the flush debounce arms on; defaults to the system clock.
 */
export async function loadHealthState(definedSourceKeys: Nullable<ReadonlySet<string>>, clock: Clock = systemClock): Promise<void> {

  /* A load is the store's one establishment, so it retires whatever debounce the previous registry held and puts the store on the caller's clock. A flush armed
   * before the load would otherwise fire afterwards and rewrite the state the load just read.
   */
  healthTimers.dispose();
  healthClock = clock;
  healthTimers = new TimerRegistry({ clock });

  const result = await healthStore.read();
  const now = clock.now();

  channelHealth.clear();
  deliveredSizes.clear();
  domainAuth.clear();

  for(const [ key, entry ] of Object.entries(result.data.channels)) {

    if(!isHealthExpired(entry.timestamp, now)) {

      channelHealth.set(key, entry);
    }
  }

  for(const [ key, value ] of Object.entries(result.data.domains)) {

    // Adopt each value at the load boundary. Post-migration data is already entry-shaped; the conversion covers bare numbers an older binary writes into a file
    // already stamped past the domain auth migration, which the migration runner never applies to that file again.
    const entry = adoptDomainAuthValue(value);

    if(!isDomainAuthExpired(entry, now)) {

      domainAuth.set(key, entry);
    }
  }

  for(const [ key, value ] of Object.entries(result.data.deliveredSizes)) {

    // A source the defined keys lack takes its records with it, which is the eviction its deletion, or its channel's, earns.
    if((definedSourceKeys !== null) && !definedSourceKeys.has(key)) {

      continue;
    }

    const entry = adoptDeliveredSizeEntry(value);

    if(entry) {

      deliveredSizes.set(key, entry);
    }
  }

  /* The maps hold what health.json describes from here on, so the write chokepoint may persist them. They hold it in the form the load derives, with expired,
   * malformed and removed-channel entries dropped and any migration applied, so the load counts as a change and the first flush after it writes that form.
   */
  healthStateLoaded = true;
  healthVersion++;

  const channelCount = channelHealth.size;
  const domainCount = domainAuth.size;

  if((channelCount > 0) || (domainCount > 0)) {

    LOG.info("Loaded health state for %d channels and %d domains.", channelCount, domainCount);
  }
}

/**
 * Writes the current in-memory health maps to health.json via the transactional file store. Health writes always emit the full state - there is no per-key delta
 * semantic. Shared by the debounced flushHealthState (on the timer) and the immediate flushHealthStateNow (on shutdown), so both go through one write definition.
 * The write is gated on the initial load, so neither path can persist the empty startup state over a populated file. A landed write records the change version
 * its mutate callback read as the persisted version, which is what the shutdown flush compares to tell whether anything changed since.
 * @returns A promise that resolves to true once the store has committed the write, and to false when the load gate skipped it.
 */
async function writeHealthState(): Promise<boolean> {

  /* Until the initial load has run, the in-memory maps are empty rather than authoritative, and serializing them would replace a populated health.json with
   * nothing. A shutdown signal arriving between the signal handlers being installed and the load completing takes exactly that path. The skip is silent because
   * there is genuinely nothing to persist yet. The gate governs this function's serialization of the in-memory maps and nothing else - the file store framework's
   * schema-migration persist is a separate, disk-derived write that must proceed regardless of whether this module has loaded.
   */
  if(!healthStateLoaded) {

    return false;
  }

  // Shed expired entries before serializing so the on-disk record never carries stale state and the in-memory maps stay bounded across the process lifetime. This is
  // the periodic chokepoint - every mark* mutation schedules a flush through here, so pruning at this point keeps both memory and disk free of expired entries.
  pruneExpiredEntries();

  /* The callback reads the change version in the same synchronous stretch that copies the maps, so the version this write records is exactly the state it
   * wrote. A change made after the copy bumps the change version past it, which leaves the shutdown flush that change to write.
   */
  let writtenVersion = healthVersion;

  await healthStore.mutate((state) => {

    writtenVersion = healthVersion;
    state.channels = Object.fromEntries(channelHealth);
    state.deliveredSizes = Object.fromEntries(deliveredSizes);
    state.domains = Object.fromEntries(domainAuth);
  });

  persistedVersion = writtenVersion;

  return true;
}

/**
 * Arms the debounced write of the in-memory health state to health.json. Debounced - multiple calls within FLUSH_DELAY are coalesced into a single write, and the
 * registry's replace-on-register rule under one key is the debounce itself: a second arm inside the window retires the first. Every mark, delivered-size record
 * and first-source retire arms through here, so the arm is where the change version is bumped; the prune and the other read-path deletions arm nothing and reach
 * disk with the next write. The write the timer starts becomes the module's pending write, which the shutdown flush awaits, and the store's serialization queue
 * runs it behind any write still in flight.
 */
function flushHealthState(): void {

  healthVersion++;

  healthTimers.setTimeout(FLUSH_TIMER_KEY, () => {

    pendingWrite = writeHealthState().catch((error: unknown): boolean => {

      LOG.warn("Failed to write health state: %s.", (error instanceof Error) ? error.message : String(error));

      return false;
    });
  }, FLUSH_DELAY);
}

/**
 * Flushes the health state to disk on shutdown, cancelling any pending debounced write, and answers whether it wrote. It awaits the module's pending write first,
 * so a debounced write already under way lands before the comparison, and then writes only when the change version is newer than the version the last landed
 * write recorded. An exit that follows a debounced write by moments rewrites nothing, while a change made inside the FLUSH_DELAY window, or one a failed write
 * left unpersisted, is written before the process exits.
 * @returns A promise that resolves to true when this flush wrote the state, and to false when nothing changed since the last landed write, when the load gate
 * skipped the write, or when the write failed.
 */
export async function flushHealthStateNow(): Promise<boolean> {

  healthTimers.clear(FLUSH_TIMER_KEY);

  await pendingWrite;

  if(persistedVersion === healthVersion) {

    return false;
  }

  // Best-effort write: a store failure during shutdown is logged and settles to false rather than rejecting, so the exit carries on, and so does the next flush,
  // which awaits this write as the pending one. This mirrors the debounced path's catch above - each write path logs and continues on error rather than throwing.
  pendingWrite = writeHealthState().catch((error: unknown): boolean => {

    LOG.warn("Failed to write health state during shutdown: %s.", (error instanceof Error) ? error.message : String(error));

    return false;
  });

  return pendingWrite;
}

// Write chokepoints. Every domain auth transition flows through one of two private mutators below (verified, removal) or the inline needs-sign-in write in
// markDomainAuthRequired, so the entry shape and the flush-plus-emit sequence for each transition are written in exactly one place.

/* Sets a domain's auth entry to verified, schedules a flush, and emits the change event. The single write chokepoint for the verified transition - both
 * markChannelSuccess's markAuth path (channel-scoped event) and markDomainAuth (domain-scoped event with an empty channelKey) flow through here, so each caller
 * produces exactly one event and the entry it describes is constructed in exactly one place.
 */
function setDomainVerified(channelKey: string, domain: string, timestamp: number): void {

  domainAuth.set(domain, { status: "verified", timestamp });

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey, domain, status: "success", timestamp } satisfies HealthEvent);
}

/* Removes a domain's auth entry, returning the domain to the unknown state, then schedules a flush and emits the change event. The single deletion chokepoint. The
 * emitted status is "failed": the event union has no member for unknown because no consumer branches on status (the health bridge re-renders affected rows from
 * current truth), and "failed" is the one value that collides with neither the verified transition ("success") nor the needs-sign-in transition ("needsLogin"),
 * keeping the three domain-scoped transitions distinguishable to subscribers.
 */
function removeDomainAuth(domain: string): void {

  domainAuth.delete(domain);

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey: "", domain, status: "failed", timestamp: healthClock.now() } satisfies HealthEvent);
}

// Public API.

/**
 * Records a successful tune for a channel. Sets the channel's health to "success", naming the source the tune reached, and optionally marks that source's domain as
 * verified (authenticated). Triggers a debounced flush. The markAuth parameter allows callers to skip domain auth marking when a successful tune does not prove paid
 * access (e.g., Sling Freestream channels succeed without a subscription).
 * @param channelKey - The channel key (canonical key, e.g., "nbc").
 * @param tune - The source the tune reached, the channel's first source when the tune began, and the reached source's auth domain.
 * @param markAuth - Whether to also mark the domain as authenticated (default: true).
 */
export function markChannelSuccess(channelKey: string, { domain, firstSource, source }: MarkedTune, markAuth = true): void {

  const now = healthClock.now();

  channelHealth.set(channelKey, { domain, firstSource, source, status: "success", timestamp: now });

  // The verified write chokepoint emits the channel-scoped success event on our behalf, so both paths produce exactly one event per call with the same payload.
  if(markAuth) {

    setDomainVerified(channelKey, domain, now);

    return;
  }

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey, domain, status: "success", timestamp: now } satisfies HealthEvent);
}

/**
 * Records a domain as authenticated without a specific channel context. Used when a domain action (precaching, or a session renewal that finds the login live)
 * proves the domain is accessible and logged in, even though no channel was tuned. Triggers a debounced flush and emits a health event with an empty channelKey.
 * @param domain - The domain to mark as authenticated.
 */
export function markDomainAuth(domain: string): void {

  setDomainVerified("", domain, healthClock.now());
}

/**
 * Records that a domain needs sign-in. Used when a confirmed provider authentication wall is observed during channel discovery. Overwrites any existing entry for
 * the domain, triggers a debounced flush, and emits a health event with an empty channelKey and the "needsLogin" status.
 * @param domain - The domain that needs sign-in.
 */
export function markDomainAuthRequired(domain: string): void {

  const now = healthClock.now();

  domainAuth.set(domain, { status: "needsLogin", timestamp: now });

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey: "", domain, status: "needsLogin", timestamp: now } satisfies HealthEvent);
}

/**
 * Clears a domain's needs-sign-in entry, returning the domain to the unknown state. Used when the user dismisses a service's login alert (POST /auth/dismiss): the
 * entry has no expiry and otherwise clears only on a confirmed login, so the dismissal is the way out for a service flagged by a channel the user does not
 * subscribe to. A later tune, discovery or renewal that finds the login page flags the domain again. A no-op unless the domain's current state is needs-sign-in:
 * a dismissal never deletes a verified entry.
 * @param domain - The domain whose needs-sign-in entry should be cleared.
 */
export function clearDomainAuthRequirement(domain: string): void {

  if(domainAuth.get(domain)?.status !== "needsLogin") {

    return;
  }

  removeDomainAuth(domain);
}

/**
 * Records a failed tune for a channel. Sets the channel's health to "failed", naming the source the tune tried. Does not affect domain auth - a single channel
 * failure doesn't prove the domain is unauthenticated. Triggers a debounced flush.
 * @param channelKey - The channel key (canonical key, e.g., "nbc").
 * @param tune - The source the tune tried, the channel's first source when the tune began, and the tried source's auth domain.
 */
export function markChannelFailure(channelKey: string, { domain, firstSource, source }: MarkedTune): void {

  const now = healthClock.now();

  channelHealth.set(channelKey, { domain, firstSource, source, status: "failed", timestamp: now });

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey, domain, status: "failed", timestamp: now } satisfies HealthEvent);
}

/**
 * Returns a channel's record: its last tune's status and time, and the source that tune reached. The record stands while the channel's first source is the one
 * the tune began with, so a record that is stale (older than 7 days) or whose tune began on another first source reads as none.
 * @param channelKey - The channel key (canonical key, e.g., "nbc").
 * @param firstSource - The channel's current first source.
 * @returns The record, or null if none stands.
 */
export function getChannelHealth(channelKey: string, firstSource: string): Nullable<{ source: string; status: HealthStatus; timestamp: number }> {

  const entry = channelHealth.get(channelKey);

  if(!entry) {

    return null;
  }

  /* A stale record is deleted here as well as read as none, so a key that is read but never re-marked does not linger in memory. This read path touches exactly
   * one key, so we prune just that key rather than paying for a full-map scan, and the deletion arms no write, because the next load expires the same record.
   */
  if(isHealthExpired(entry.timestamp, healthClock.now())) {

    channelHealth.delete(channelKey);

    return null;
  }

  /* A record whose tune began on another first source is retired: deleted, read as none, and the debounced write armed, so a first source that comes back finds
   * no record from before it moved away, after a restart too. The load reads no first source and cannot tell such a record from a current one, so the deletion
   * reaches disk on its own write rather than waiting for one some other change arms.
   */
  if(entry.firstSource !== firstSource) {

    channelHealth.delete(channelKey);
    flushHealthState();

    return null;
  }

  return { source: entry.source, status: entry.status, timestamp: entry.timestamp };
}

/**
 * Returns a domain's authentication state entry, or null when the domain is unknown (no entry, or a verified entry older than the TTL). Needs-sign-in entries are
 * exempt from the TTL per the module's status-aware expiry rule.
 * @param domain - The domain to check.
 * @returns The domain's auth entry, or null if unknown.
 */
export function getDomainAuthState(domain: string): Nullable<DomainAuthEntry> {

  const entry = domainAuth.get(domain);

  if(!entry) {

    return null;
  }

  // Stale entry - only verified entries age out. We delete it here as well as returning null so that a domain that is read but never re-marked does not linger in
  // memory; this read path touches exactly one key, so we prune just that key rather than paying for a full-map scan.
  if(isDomainAuthExpired(entry, healthClock.now())) {

    domainAuth.delete(domain);

    return null;
  }

  return { status: entry.status, timestamp: entry.timestamp };
}

/**
 * Returns every domain whose auth entry reads needs-sign-in, the domains whose services need the user to log in again. Needs-sign-in entries are exempt from the
 * TTL, so the read has nothing to prune. Emits no health event.
 * @returns The domains that need sign-in, empty when none does.
 */
export function getDomainsNeedingLogin(): string[] {

  return Array.from(domainAuth.entries()).filter(([ , entry ]) => (entry.status === "needsLogin")).map(([domain]) => domain);
}

/**
 * Opens a delivered-size record for a new healthy stream on a source: the size is appended to the source's records, the oldest record beyond
 * DELIVERED_SIZE_HISTORY is dropped, and a flush is armed. Records learned on another domain are replaced rather than appended to, because a source whose URL
 * moved to another domain delivers from another service. A size that is not a positive whole number of pixels in each dimension records nothing, so the verb
 * accepts only what the next load keeps. Emits no health event and leaves the channel's tune status untouched.
 *
 * The verb reports the source's learned size on this domain when the record changed it in width or height, and null when the learned size stands as it was or
 * the size is refused. The report follows the learned size because the capture surface reads it, so a stream that repeats a size below it, or alternates between
 * sizes below it, changes nothing PrismCast does and reports nothing. A record lowers the learned size when it drops the older record that held it.
 * @param sourceKey - The key of the source the stream tuned.
 * @param domain - The auth domain the stream was delivered from.
 * @param size - The size the stream delivered.
 * @returns The source's learned size on this domain when the record changed it, or null when it stands as it was or the size is refused.
 */
export function recordDeliveredSize(sourceKey: string, domain: string, size: PixelSize): Nullable<PixelSize> {

  if(!isDeliveredSize(size)) {

    return null;
  }

  const entry = deliveredSizes.get(sourceKey);
  const kept = (entry?.domain === domain) ? entry.sizes : [];
  const sizes = [ ...kept, copySize(size) ].slice(-DELIVERED_SIZE_HISTORY);

  deliveredSizes.set(sourceKey, { domain, sizes });

  flushHealthState();

  // With no record on this domain the source has no learned size there, so the first record on a domain moves the learned size to that record.
  return movedLearnedSize(kept, sizes);
}

/**
 * Raises the newest delivered-size record of a source to the larger of itself and the size by pixel area, so a stream whose source steps up after its first
 * frames is remembered at its best. A raise never lowers a record. With no record on the domain - no entry, or one learned on another domain - the size opens a
 * record as recordDeliveredSize does. A flush is armed only when the record changes, so a raise at a size the record already covers re-arms nothing and cannot hold
 * back the debounced write the marks around it armed. Emits no health event and leaves the channel's tune status untouched.
 *
 * The verb reports as recordDeliveredSize does, for the same reason: the source's learned size on this domain when the raise changed it in width or height, and
 * null when the learned size stands as it was or the size is refused. A raise that lifts the newest record past the learned size moves it, while one that stays
 * at or below an older record's size leaves it where it stood.
 * @param sourceKey - The key of the source the stream tuned.
 * @param domain - The auth domain the stream is delivered from.
 * @param size - The size the stream delivers.
 * @returns The source's learned size on this domain when the raise changed it, or null when it stands as it was or the size is refused.
 */
export function raiseDeliveredSize(sourceKey: string, domain: string, size: PixelSize): Nullable<PixelSize> {

  const entry = deliveredSizes.get(sourceKey);
  const newest = (entry?.domain === domain) ? entry.sizes.at(-1) : undefined;

  // With no record open on this domain there is nothing to raise, so the size opens one and the raise reports what that record reports.
  if(!entry || !newest) {

    return recordDeliveredSize(sourceKey, domain, size);
  }

  if(!isDeliveredSize(size) || !largerSize(size, newest)) {

    return null;
  }

  const sizes = [ ...entry.sizes.slice(0, -1), copySize(size) ];

  deliveredSizes.set(sourceKey, { domain, sizes });

  flushHealthState();

  return movedLearnedSize(entry.sizes, sizes);
}

/**
 * Returns a source's learned size: the largest of its delivered-size records by pixel area, across streams rather than the newest, so one degraded stream cannot
 * shrink the capture the source's better streams earned. Records learned on another domain describe the service the source's URL named before, so the read deletes
 * them and returns null, dropping the stale entry at the first read rather than at the next record; the deletion reaches disk with the next write rather than
 * arming one. Emits no health event.
 * @param sourceKey - The source's key.
 * @param domain - The auth domain the source currently resolves to.
 * @returns The learned size, or null when the source has no records on this domain.
 */
export function getLearnedSize(sourceKey: string, domain: string): Nullable<PixelSize> {

  const entry = deliveredSizes.get(sourceKey);

  if(!entry) {

    return null;
  }

  if(entry.domain !== domain) {

    deliveredSizes.delete(sourceKey);

    return null;
  }

  // Every entry holds at least one record: the load drops an empty one, and the verbs above only append or replace.
  return copySize(largestSize(entry.sizes));
}

/**
 * Returns the key of every source holding delivered-size records. Every such source may capture at a fitted surface, which wants a preroll variant at that
 * surface, so a caller asking for the fitted variants ahead of the streams that will serve them walks this list. The list carries no domains: a caller reads a
 * source's learned size through getLearnedSize under the domain the source resolves to at that read, which drops records learned on another domain. Emits no
 * health event.
 * @returns The source keys, in the order their entries were first recorded.
 */
export function listDeliveredSizeSources(): readonly string[] {

  return Array.from(deliveredSizes.keys());
}

/**
 * Returns a snapshot of current health state for SSE initial payloads. Stale entries (older than HEALTH_TTL) are excluded.
 * @returns Snapshot with channel health and domain auth maps.
 */
export function getHealthSnapshot(): HealthSnapshot {

  // Snapshots iterate the entire map, so this is the natural read-side chokepoint to shed expired entries. A long-lived process that stops mutating still drops its
  // stale state on the next SSE client connection, which is when snapshots are taken.
  pruneExpiredEntries();

  const channels: Record<string, { domain: string; status: HealthStatus; timestamp: number }> = {};
  const domains: Record<string, DomainAuthEntry> = {};

  for(const [ key, entry ] of channelHealth) {

    channels[key] = { domain: entry.domain, status: entry.status, timestamp: entry.timestamp };
  }

  for(const [ domainKey, entry ] of domainAuth) {

    domains[domainKey] = { status: entry.status, timestamp: entry.timestamp };
  }

  return { channels, domains };
}

/**
 * Subscribes a callback to receive health change events. Returns an unsubscribe function. Follows the same pattern as subscribeToStatus in statusEmitter.ts.
 * @param callback - Function to call when channel health or domain auth changes.
 * @returns A function to unsubscribe the callback.
 */
export function subscribeToHealth(callback: (event: HealthEvent) => void): () => void {

  const handler = (event: HealthEvent): void => { callback(event); };

  healthEmitter.on("healthChanged", handler);

  return (): void => {

    healthEmitter.off("healthChanged", handler);
  };
}
