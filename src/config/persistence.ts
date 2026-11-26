/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * persistence.ts: Transactional file store framework for PrismCast configuration persistence.
 *
 * This module is the single source of truth for every persistence concern in PrismCast:
 *
 *   - Atomic writes (temp file + rename)
 *   - Serialized mutations (in-process queue)
 *   - Auto-recovery from .bak when the main file fails to parse: a read recovers in memory, and the durable restore lands under the write queue
 *   - Versioned snapshots at release boundaries (subdirectory + bounded retention)
 *   - Declarative schema migrations with an audit trail
 *   - Pluggable pre-write integrity validators
 *   - Centralized release-boot snapshot coordination across all registered stores
 *
 * Each persisted file declares its data shape, default value, parser, current schema version, ordered migration list, and (optionally) an integrity
 * validator. The framework wires the rest. Adding a new store is a one-line registration in createFileStore; adding a new migration is a one-line entry in the
 * store's migration map.
 *
 * The framework is backend-agnostic by construction: every operation it performs (atomic temp+rename, backup copy, snapshot copy, post-write readback) is
 * expressible against any durable store that offers stat/read/write/copy/rename/unlink with a path namespace. The abstraction surface is StorageBackend below;
 * the default fs-backed adapter lives in persistence.context.ts. Production stores get the shared default backend when options.backend is omitted.
 */
import { LOG, formatError, stringifySorted } from "../utils/index.ts";
import type { Nullable } from "../types/index.ts";
import { createDefaultStorageBackend } from "./persistence.context.ts";
import { getDataDir } from "./paths.ts";
import path from "node:path";

// Maximum number of snapshots retained per file. Snapshots are pruned by mtime - the SNAPSHOT_RETENTION most recently created are kept and the rest are
// deleted. The retention window balances forensic value (older snapshots become schema-incompatible with current code) against disk and directory clutter.
const SNAPSHOT_RETENTION = 5;

/**
 * Storage backend abstraction. The framework operates on any durable store that exposes the operations below over a path namespace - the default backend lives
 * in persistence.context.ts and wires real-filesystem I/O via node:fs/promises, but the surface is intentionally narrow so alternative backends (for example, an
 * in-memory backend used during tests, or a future object-store backend) can plug in without modifying the framework.
 *
 * Error contract: when a path is missing, throw a NodeJS.ErrnoException with `code: "ENOENT"` so the framework's existing branch detection (the read() ENOENT
 * fast path, the doMutate ENOENT-tolerant backup copy, the snapshot ENOENT-tolerant source) continues to behave identically. All other failures (permission
 * denied, I/O error, etc.) propagate as Error or NodeJS.ErrnoException with their native code so the framework's error logging surfaces accurate diagnostics.
 *
 * Encoding: every text operation is UTF-8 by contract. Backends do not accept other encodings - JSON is what the framework writes, and JSON is text.
 */
export interface StorageBackend {

  // Throws when the path does not exist. Used by snapshot() to detect that a repeat call is a no-op.
  readonly access: (path: string) => Promise<void>;

  // Copies source to destination. Overwrites destination when it exists. ENOENT thrown when source is missing.
  readonly copyFile: (source: string, destination: string) => Promise<void>;

  // Creates a directory at the given path, recursively creating parent directories. Safe to call more than once on existing directories. The framework only
  // ever calls this with recursive semantics, so the surface bakes recursive in rather than exposing an options bag.
  readonly mkdir: (path: string) => Promise<void>;

  // Lists the names (basename, not full path) of every entry in the given directory. ENOENT when the directory does not exist.
  readonly readdir: (path: string) => Promise<string[]>;

  // Returns the file's content as a UTF-8 string. ENOENT when missing.
  readonly readFile: (path: string) => Promise<string>;

  // Atomically renames source to destination. The framework relies on filesystem-level atomicity (POSIX rename, NTFS MoveFileEx) - alternative backends must
  // provide an equivalent guarantee or risk partial-write windows the framework's integrity check will catch but cannot prevent.
  readonly rename: (source: string, destination: string) => Promise<void>;

  // Returns the file's modification time in millisecond resolution. The framework only uses mtimeMs (for snapshot pruning by recency) so the surface is narrow.
  readonly stat: (path: string) => Promise<{ mtimeMs: number }>;

  // Removes the file at the given path. ENOENT when missing.
  readonly unlink: (path: string) => Promise<void>;

  // Writes UTF-8 content to the file, replacing any prior content. Atomicity is achieved by writing to a .tmp companion and then renaming - the framework owns
  // the choreography rather than relying on writeFile to be atomic.
  readonly writeFile: (path: string, content: string) => Promise<void>;
}

// Shared default backend. Stateless wrappers around node:fs/promises - safe to share across every store in the process. Tests pass options.backend explicitly to
// substitute alternative backends (e.g., an in-memory backend with failure injection); production paths use this default implicitly.
const defaultStorageBackend = createDefaultStorageBackend();

// Types.

/**
 * The error `mutate()` and `mutateThen()` throw when the store refuses to write over a file it could not use: one that fails to parse with no usable .bak, or
 * one that exists but could not be read. Each such read answers with the default value, which says nothing about what the file holds, so writing the mutation
 * would replace the file's contents with defaults; nothing is written. A caller answering a refusal branches on this class, because the request did nothing
 * wrong and the file stays unusable until someone repairs it, whichever read failed; the subclass names the failure. Background code paths that swallow errors
 * via try/catch handle it like any other Error.
 */
export class FileStoreRefusalError extends Error {

  // The path of the file the store refused to write over.
  public readonly filePath: string;

  // The store's label, the name its log lines and messages give the file.
  public readonly label: string;

  constructor(message: string, options: ErrorOptions & { readonly filePath: string; readonly label: string }) {

    super(message, options);

    this.filePath = options.filePath;
    this.label = options.label;
    this.name = "FileStoreRefusalError";
  }
}

/**
 * The refusal thrown when the backing file contains invalid JSON and no usable .bak exists (the corruption guard).
 */
export class FileStoreParseError extends FileStoreRefusalError {

  constructor(label: string, filePath: string, parseMessage: string) {

    super("Cannot modify " + label + " (" + filePath + "): file contains invalid JSON. " + parseMessage, { filePath, label });

    this.name = "FileStoreParseError";
  }
}

/**
 * The refusal thrown when the backing file exists but could not be read for a reason other than its absence, a permission or I/O failure (the read-failure
 * guard). The read's error is its cause, and its formatted reason is part of the message.
 */
export class FileStoreReadError extends FileStoreRefusalError {

  constructor(label: string, filePath: string, readError: unknown) {

    super("The " + label + " file " + filePath + " could not be read (" + formatError(readError) + "), so nothing was written.", { cause: readError, filePath, label });

    this.name = "FileStoreReadError";
  }
}

/**
 * A line a schema migration writes about what it changed, at the level the write logs it.
 */
export interface MigrationNote {

  // The level the line logs at: info for a change an operator can read past, and warn for one they should act on.
  level: "info" | "warn";

  // The line itself, a complete sentence.
  message: string;
}

/**
 * A single declarative schema migration. Migrations are keyed by their target schema version inside FileStoreOptions.migrations - the framework runs them in
 * order from the file's current version up to the store's currentSchemaVersion, mutating the in-memory data in place and stamping the new version after each
 * application.
 */
export interface Migration<T> {

  // Human-readable description; logged when applied and recorded in the migration audit trail on the file.
  description: string;

  // Mutates the data in place to upgrade it to this migration's target schema version. Must be safe to call more than once across boots when paired with the
  // version stamp - once the target version is recorded, the framework will not invoke this migration again. A migrating boot applies it at its peek and again at
  // its write, so a line about what it changed goes on the notes list, which the write logs once the file holds that change.
  apply: (data: T, notes?: MigrationNote[]) => void;
}

/**
 * The result of running migrations during a read operation.
 */
export interface MigrationResult {

  // Descriptions of every migration applied during this run, in order. Empty when the file was already at the current version.
  applied: string[];

  // The schema version the file was at before migrations ran.
  fromVersion: number;

  // The schema version the file is at after migrations ran (equal to fromVersion when nothing was applied).
  toVersion: number;
}

/**
 * A single integrity issue detected by a store's validator. Surfaced via logging; the write proceeds regardless of severity.
 */
export interface ValidationIssue {

  // Stable category identifier for log grouping and future filtering. Per-store conventions; e.g., "identity-field-loss" for channels.
  category: string;

  // Human-readable description of what went wrong.
  description: string;

  // "warning" issues are logged but do not block the write. "error" issues are logged at error level but also do not block the write - the integrity check
  // is non-blocking by design.
  severity: "warning" | "error";
}

/**
 * Result from a read-only file store access. Callers that only need data (export endpoints, API responses) use this without risking a save-back.
 */
export interface FileStoreReadResult<T> {

  data: T;

  // Outcome of the migration runner during this read. Always present; empty applied[] means the file was already at currentSchemaVersion (or the store has no
  // migrations declared).
  migrationResult: MigrationResult;

  parseError: boolean;
  parseErrorMessage?: string;

  // True when the main file exists but could not be read for a reason other than its absence (a permission or I/O failure). The data is then the default value,
  // which says nothing about what the file holds, so mutate() refuses to write over it exactly as it refuses a file that fails to parse.
  readError: boolean;

  // True when the main file failed to parse and a usable copy was successfully recovered from the .bak rotation. Callers can surface this in the UI as a
  // recovery banner; the persistence layer also logs it loudly.
  recoveredFromBackup: boolean;
}

/**
 * What a load() observed, including what the public read result leaves out: the parse failure a successful backup recovery swallowed, and the error a main
 * file that could not be read for something other than being absent threw. The read's announcement composes its warnings from them and the read-failure guard
 * refuses with that error as its cause, neither of which leaves the store, so this type stays inside the module and read() answers with the public shape.
 */
interface FileStoreLoadResult<T> extends FileStoreReadResult<T> {

  // The lines the applied migrations wrote about what they changed, for the write that persists those changes to log.
  migrationNotes: MigrationNote[];

  // What a main-file read that failed for some reason other than the file being absent threw. Present only when readError is true.
  readFailure?: unknown;

  // The parse failure of a corrupt main file whose .bak supplied the data instead. Present only when recoveredFromBackup is true.
  recoveredParseMessage?: string;
}

/**
 * Options for creating a file store instance. The required fields (defaultValue, label, parse, path) are the minimum surface required for any store. The
 * remaining fields opt in to schema versioning, migrations, and integrity validation - any store can adopt them as its data shape grows.
 * @template T - The in-memory data type that callers mutate.
 */
export interface FileStoreOptions<T> {

  // Storage backend abstraction. When omitted, the framework uses the shared default backend that wires node:fs/promises - the production wiring. Alternative
  // backends (in-memory, fault-injecting, future object-store) can be supplied per-store for tests or specialized stores without changing the framework code.
  backend?: StorageBackend;

  /* Transform applied before serialization. Returns the serializable form, which may differ from T (e.g., channels inject metadata keys not in StoredChannelMap).
   * If omitted, the data is serialized as-is.
   */
  beforeWrite?: (data: T) => unknown;

  // Target schema version for new files and the upper bound the migration runner upgrades to. When omitted (or 1 with no migrations), the store is unversioned.
  currentSchemaVersion?: number;

  // Factory producing an empty default value for T. Used when the file does not exist (first run) or cannot be read. Explicit factory avoids overloading the
  // parse function with a hidden dual-purpose contract.
  defaultValue: () => T;

  // Reads the file's current schema version from the parsed data. Required when migrations is provided. Returning a value greater than currentSchemaVersion
  // indicates the file was written by a newer version of PrismCast; the framework logs and proceeds without applying any migrations (forward-compatible read).
  getSchemaVersion?: (data: T) => number;

  // Human-readable label for log messages and error text (e.g., "configuration", "channels").
  label: string;

  // Ordered schema migrations keyed by target schema version. The runner applies migrations whose target is greater than the file's current version, in
  // ascending order, until the file reaches currentSchemaVersion. The map must hold one migration for every intermediate target version up to
  // currentSchemaVersion, because a gap throws at the first read that needs it.
  migrations?: Record<number, Migration<T>>;

  // Parse raw file content into the in-memory type. Called by read() after a successful file read. Should be permissive about reading older shapes - migrations
  // handle semantic transformations.
  parse: (raw: string) => T;

  // Deferred path resolver. Called on each read/write to support late initialization of the data directory.
  path: () => string;

  // Optional callback to record a successful migration in an audit trail field on the data. When provided, the framework calls this after each migration
  // applies. Typically appends to a `migrationsApplied: string[]` field on the persisted shape so operators can see which migrations have run.
  recordMigration?: (data: T, description: string) => void;

  // Writes the file's schema version into the data. Required when migrations is provided. Called once after each migration applies, with that migration's
  // target version.
  setSchemaVersion?: (data: T, version: number) => void;

  // Pre-write integrity validator. Receives the parsed pre-mutation state (deep-cloned snapshot) and the post-mutation, pre-beforeWrite state (the raw mutated
  // data before the beforeWrite serialization transform). Returns issues for the framework to surface. Per-store contracts: each store knows its own identity
  // fields, foreign-key-style references, and consistency rules.
  validate?: (prev: T, next: T) => ValidationIssue[];
}

/**
 * A transactional file store that provides atomic writes, serialized mutations, corruption recovery, snapshots, declarative migrations, and integrity
 * validation. Callers interact with data through `mutate()` (serialized read-modify-write), `mutateThen()` (the same, with a follow-up that runs while the
 * queue is still held) and `read()` (read-only access). Direct file I/O is never exposed.
 * @template T - The in-memory data type that callers mutate.
 */
export interface FileStore<T> {

  /**
   * Verifies the file on disk is at the current schema version and parses, persisting a pending migration or a recovered backup through a queued write. A
   * no-op on repeat: a file that is current and parses costs a single read with no write. Called once per store at startup by the release boot coordinator
   * after snapshots have been captured.
   * @returns The migration result so callers can log per-store outcomes.
   */
  ensureMigrated(): Promise<MigrationResult>;

  /**
   * Serialized read-modify-write operation. The mutation function receives the current data (already migrated to the latest schema version) and modifies it in
   * place. The store handles atomicity, serialization, corruption guard, backup, validation, and beforeWrite transforms.
   * @param fn - Mutation function. Receives current data and, for a store with a validator, the snapshot of that data the store took before the function runs,
   *   or null for a store with none. Modify the data in place; return value is ignored. The snapshot is the state the validator compares the data against once
   *   the function returns, so the function reads it and never edits it.
   * @throws FileStoreParseError if the file contains invalid JSON and no usable backup is available (corruption guard), and FileStoreReadError if the main file
   * exists but could not be read (read-failure guard), each a FileStoreRefusalError.
   * @throws Error if the post-write integrity check finds the file does not match the write, or if the write or its readback fails with an I/O error.
   */
  mutate(fn: (current: T, snapshot: Nullable<T>) => void): Promise<void>;

  /**
   * Serialized read-modify-write operation that holds the store's queue through a follow-up. The mutation function modifies the current data in place, as
   * mutate()'s does, and returns the follow-up; once the write and its readback have landed, the store awaits that follow-up before the next queued operation
   * reads the file, and resolves with its result. A mutation function that throws writes nothing and runs no follow-up, a write or readback that fails runs no
   * follow-up, and a follow-up that rejects rejects the caller with the write left on disk and the queue released.
   *
   * The held queue imposes one rule on the follow-up: nothing it awaits may write this store, because that write would wait on the queue the follow-up holds
   * and never settle.
   * @param fn - Mutation function. Receives current data and the snapshot mutate()'s function receives, which it reads and never edits, modifies the data in
   *   place, and returns the follow-up to run once the write has landed.
   * @returns The follow-up's result.
   * @throws FileStoreParseError if the file contains invalid JSON and no usable backup is available (corruption guard), and FileStoreReadError if the main file
   * exists but could not be read (read-failure guard), each a FileStoreRefusalError; and whatever the follow-up rejects with.
   * @throws Error if the post-write integrity check finds the file does not match the write, or if the write or its readback fails with an I/O error.
   */
  mutateThen<R>(fn: (current: T, snapshot: Nullable<T>) => () => Promise<R>): Promise<R>;

  /**
   * Read-only access to the current file contents. Returns the parsed data with parse status, recovery status, and migration result. Does not acquire the
   * serialization lock - safe to call concurrently. Migrations run in-memory but are not persisted by read() alone; callers who need to persist an upgrade
   * should use ensureMigrated() (or do so implicitly via mutate()).
   */
  read(): Promise<FileStoreReadResult<T>>;

  /**
   * Creates a labeled snapshot copy of the current file inside a `snapshots/` subdirectory next to the source file (named `<file>.<label>`). Safe to call more
   * than once for the same label - if a snapshot with the same label already exists, this is a no-op. After a successful create, prunes older snapshots for
   * the same file so at most SNAPSHOT_RETENTION remain (by mtime). Used to preserve a guaranteed restore point at release boundaries before any migrations can
   * mutate the file.
   * @param label - The filename suffix appended after the source file's basename and a dot. Typically a version string like `pre-v1.10.0`.
   */
  snapshot(label: string): Promise<void>;
}

// Store registry: every createFileStore call appends to this list so the release boot coordinator can iterate every persistence-managed file uniformly. Stores
// must be created at module load time (not lazily) so the registry is fully populated by the time snapshotAllForRelease runs.
const registeredStores: FileStore<unknown>[] = [];

/**
 * Snapshots every registered store under the given label. Used at startup to capture a guaranteed restore point at release boundaries before any migrations
 * can run. The label is typically `pre-v<package-version>` so each release boot leaves a snapshot named for the version that was running.
 *
 * Snapshots run in parallel since they are independent file copies. Failures within individual snapshots are logged by the snapshot helper itself and do not
 * propagate; the coordinator always returns successfully so a single store's snapshot failure does not block startup.
 * @param label - The snapshot label suffix.
 */
export async function snapshotAllForRelease(label: string): Promise<void> {

  await Promise.all(registeredStores.map(async (store) => store.snapshot(label)));
}

/**
 * Runs ensureMigrated() on every registered store. Called once at startup after snapshotAllForRelease so that any pending migrations execute against a file
 * that already has its pre-version snapshot captured. Safe to call more than once within a release - subsequent boots see no pending migrations and skip
 * the upgrade write.
 */
export async function ensureAllMigrated(): Promise<void> {

  await Promise.all(registeredStores.map(async (store) => store.ensureMigrated()));
}

// Store factory.

/**
 * Creates a transactional file store instance. Each instance owns a single JSON file and provides serialized, atomic access to it.
 *
 * Safety guarantees:
 * - **Atomic writes:** data is written to a `.tmp` file and renamed over the original. `rename()` is atomic on POSIX and NTFS.
 * - **Serialization:** a promise chain ensures only one `mutate()` or `mutateThen()` runs at a time, a `mutateThen()` holding it through its follow-up.
 *   Concurrent callers queue behind the active operation.
 * - **Corruption guard:** `mutate()` throws `FileStoreParseError` if the main file is unparseable and no usable `.bak` exists (missing or itself
 *   unparseable), preventing save-over-corrupt cascades.
 * - **Read-failure guard:** `mutate()` throws `FileStoreReadError`, the read's error as its cause, when the main file exists but could not be read, because
 *   the read then answers with defaults, and writing over the file would replace its contents with them. `readError` on the read result marks that outcome
 *   for a caller reading on its own. Each guard throws a `FileStoreRefusalError`, the one class a caller answering a refusal branches on.
 * - **Backup rotation:** before each write, the current file is copied to `.bak`. One-deep rotation provides a recovery path for the previous good version.
 * - **Auto-recovery:** when the main file fails to parse, `read()` transparently recovers the `.bak` rotation's contents in memory and surfaces
 *   `recoveredFromBackup` on the result so callers can surface the event. The recovery is announced by the read that performed it, once per read; the
 *   internal `load()` is the same read without the announcement, for a caller that needs the facts alone. The read writes nothing: the durable restore belongs
 *   to the write queue, and it lands there through `ensureMigrated()` at boot or through the next `mutate()`, whose own write replaces the corrupt main with
 *   good data. Only when the main file is unparseable and no usable `.bak` exists (missing or itself unparseable) does the result fall back to defaults
 *   with `parseError: true`.
 * - **Versioned snapshots:** `snapshot(label)` writes a copy of the current file into a `snapshots/` subdirectory, named `<file>.<label>`, safe to call more
 *   than once for the same label. After each successful create the directory is pruned to at most SNAPSHOT_RETENTION entries per file (by mtime).
 * - **Declarative migrations:** when `migrations` and `currentSchemaVersion` are provided, `read()` runs any pending migrations in memory and returns the
 *   upgraded data, announcing the upgrade from the read that ran it. `ensureMigrated()` persists the upgrade if any were applied, deciding through `load()` so
 *   the boot step's peek does not announce an upgrade its own write is about to make. Migrations are version-keyed and safe to call more than once across
 *   boots. The lines a migration writes about what it changed are logged by the write that persists it, after the readback, so a line means the file changed.
 * - **Pre-write validation:** when `validate` is provided, `mutate()` invokes it with the pre-mutation snapshot and post-mutation state, surfacing integrity
 *   issues via the log. The mutation function receives the same snapshot beside the data, to read and never edit, so a store's own check of a write reads
 *   the data as it stood before the write with no second copy.
 * - **Post-write integrity check:** after every successful rename, the file is read back and byte-compared against what was written. On mismatch, the .bak is
 *   restored and the call throws - catches encoder bugs, partial writes, and any filesystem-level corruption that happened during the write.
 *
 * @template T - The in-memory data type that callers mutate.
 * @param options - Store configuration.
 * @returns A FileStore instance. Auto-registers in the global store registry so the release boot coordinator can snapshot it.
 */
export function createFileStore<T>(options: FileStoreOptions<T>): FileStore<T> {

  // Serialization queue. Each mutateThen() call, and every mutate() through it, chains onto this promise so operations execute one at a time.
  let queue: Promise<unknown> = Promise.resolve();

  // Lazy data directory creation. The directory is created once on the first write, then skipped for subsequent writes.
  let dataDirEnsured = false;

  // Resolve the backend: the caller may inject an alternative implementation; production stores get the shared default.
  const backend: StorageBackend = options.backend ?? defaultStorageBackend;

  // Validate the migration configuration at construction time so misconfigurations surface immediately rather than during the first migration attempt.
  if(options.migrations) {

    if((options.currentSchemaVersion === undefined) || !options.getSchemaVersion || !options.setSchemaVersion) {

      throw new Error("Store '" + options.label + "' declares migrations but is missing currentSchemaVersion, getSchemaVersion, or setSchemaVersion.");
    }
  }

  /**
   * Runs every pending migration on the in-memory data, mutating it in place. Returns the result so callers can decide whether to persist. Throws when a
   * version gap appears in the migration map (indicates a programmer error - every intermediate version must have a migration). Each migration writes its lines
   * about what it changed on the notes list it is handed.
   */
  function runMigrations(data: T, notes: MigrationNote[]): MigrationResult {

    if(!options.migrations || (options.currentSchemaVersion === undefined) || !options.getSchemaVersion || !options.setSchemaVersion) {

      return { applied: [], fromVersion: 0, toVersion: 0 };
    }

    let currentVersion = options.getSchemaVersion(data);
    const fromVersion = currentVersion;
    const applied: string[] = [];

    // Forward-compatible read: a file written by a newer PrismCast version reports a higher schemaVersion. We do not attempt to downgrade - the consumer code
    // works with whatever it can. This keeps the file safe from a downgrade scenario where an old binary would otherwise mutate it. The pass-through shows up
    // on the result as a fromVersion above the store's own currentSchemaVersion, which is the fact read() announces to the operator.
    if(currentVersion > options.currentSchemaVersion) {

      return { applied: [], fromVersion, toVersion: fromVersion };
    }

    while(currentVersion < options.currentSchemaVersion) {

      const targetVersion = currentVersion + 1;
      const migration = options.migrations[targetVersion];

      if(!migration) {

        throw new Error("Store '" + options.label + "' is missing a migration to schema version " + String(targetVersion) + ".");
      }

      migration.apply(data, notes);
      options.setSchemaVersion(data, targetVersion);

      if(options.recordMigration) {

        options.recordMigration(data, migration.description);
      }

      applied.push(migration.description);
      currentVersion = targetVersion;
    }

    return { applied, fromVersion, toVersion: currentVersion };
  }

  /**
   * Routes ValidationIssues to the log. Warnings log at warn level; errors log at error level. Both are logged without throwing.
   */
  function handleValidationIssues(issues: ValidationIssue[]): void {

    if(issues.length === 0) {

      return;
    }

    for(const issue of issues) {

      const message = "Pre-write integrity check (" + options.label + ", " + issue.category + "): " + issue.description;

      if(issue.severity === "error") {

        LOG.error(message);
      } else {

        LOG.warn(message);
      }
    }
  }

  /**
   * Writes content over a file atomically: the bytes land in a sibling temp file, then a rename moves that file over the target. rename() is atomic on POSIX
   * and NTFS, so a concurrent reader sees either the whole prior file or the whole new one and never a partial write. A failure unlinks the temp file and
   * rethrows, because the caller's belief that the write happened was wrong.
   *
   * One temp suffix serves every writer because every write to a main file runs under the mutate queue: there is only ever one write in flight for a given
   * path, so the temp file cannot be clobbered by a second writer between its write and its rename.
   * @param filePath - The file to overwrite.
   * @param content - The bytes to write.
   */
  async function writeAtomically(filePath: string, content: string): Promise<void> {

    const tmpPath = filePath + ".tmp";

    try {

      await backend.writeFile(tmpPath, content);
      await backend.rename(tmpPath, filePath);
    } catch(writeError) {

      // Attempt cleanup of the temp file on failure.
      try {

        await backend.unlink(tmpPath);
      } catch {

        // Cleanup is best-effort.
      }

      throw writeError;
    }
  }

  /**
   * Reads and parses a file's .bak rotation, returning the backup's raw content alongside the parsed data. Returns null when the backup is missing or is itself
   * unparseable. This reads and nothing else, which is what makes it safe to call from read() - a caller that wants the main file repaired on disk calls
   * restoreFromBackup instead, from under the queue.
   * @param filePath - The main file whose .bak rotation is read.
   * @returns The backup's content and its parsed data, or null when no usable backup exists.
   */
  async function readBackup(filePath: string): Promise<{ content: string; data: T } | null> {

    let content: string;

    try {

      content = await backend.readFile(filePath + ".bak");
    } catch {

      return null;
    }

    try {

      return { content, data: options.parse(content) };
    } catch {

      return null;
    }
  }

  /**
   * Restores the main file from its .bak rotation and returns the recovered data, or null when no usable backup exists. The restore write is best-effort: a
   * failure is logged and the recovered data is still returned, because the in-memory state is good even when the on-disk repair could not complete.
   *
   * Callers hold the mutate queue. The restore is a write to the main file, and serializing every such write is what lets one temp suffix serve them all -
   * a restore cannot overtake another writer's temp file because no other writer is running.
   * @param filePath - The main file to restore from its backup.
   * @returns The recovered data, or null when no usable backup exists.
   */
  async function restoreFromBackup(filePath: string): Promise<T | null> {

    const backup = await readBackup(filePath);

    if(backup === null) {

      return null;
    }

    try {

      await writeAtomically(filePath, backup.content);
    } catch(restoreError) {

      LOG.warn("Recovered %s data from backup but failed to restore the main file: %s.", options.label,
        (restoreError instanceof Error) ? restoreError.message : String(restoreError));
    }

    return backup.data;
  }

  /**
   * Reads the file from disk, parses it, runs any pending migrations in memory, and returns everything the read observed. Says nothing: a caller that acts on
   * what the read found is the one that announces it, and a caller that only needs the facts - the boot step deciding whether the disk needs a write - gets
   * them in silence. On a parse failure of the main file, recovers the .bak rotation's contents in memory before falling back to defaults. Nothing this
   * function observes is persisted by the function itself - neither a migration it ran nor a backup it recovered - because it does not hold the write queue.
   * ensureMigrated() persists either at boot, and the next mutate() persists both as a side effect of its own write.
   */
  async function load(): Promise<FileStoreLoadResult<T>> {

    const filePath = options.path();

    let parsed: { data: T; recoveredFromBackup: boolean } | null = null;
    let parseError: { message: string } | null = null;
    let readFailure: { error: unknown } | null = null;
    let recoveredParseMessage: string | undefined;

    try {

      const content = await backend.readFile(filePath);

      try {

        parsed = { data: options.parse(content), recoveredFromBackup: false };
      } catch(error) {

        const message = (error instanceof Error) ? error.message : String(error);

        // The main file is corrupt. Recover the .bak rotation's contents in memory before falling back to defaults, and leave the corrupt bytes on disk for a
        // writer that holds the queue to replace. recoveredFromBackup on the result is what tells that writer the file needs one.
        const backup = await readBackup(filePath);

        if(backup !== null) {

          recoveredParseMessage = message;
          parsed = { data: backup.data, recoveredFromBackup: true };
        } else {

          parseError = { message };
        }
      }
    } catch(error) {

      // File doesn't exist - this is normal on first run, use defaults. We deliberately do NOT auto-recover from .bak here: a missing main file is the
      // first-run signal, and recovering from a stale .bak from a prior installation would be surprising. Operators wanting to restore a deleted main file
      // can rename .bak manually.
      if((error as NodeJS.ErrnoException).code === "ENOENT") {

        parsed = { data: options.defaultValue(), recoveredFromBackup: false };
      } else {

        // Other read errors - fall back to defaults and carry the error out, for the announcement to report and for the read-failure guard to refuse with.
        readFailure = { error };
        parsed = { data: options.defaultValue(), recoveredFromBackup: false };
      }
    }

    if(parsed === null) {

      // Both main and .bak failed to parse.
      return {

        data: options.defaultValue(),
        migrationNotes: [],
        migrationResult: { applied: [], fromVersion: 0, toVersion: 0 },
        parseError: true,
        parseErrorMessage: parseError?.message,
        readError: false,
        recoveredFromBackup: false
      };
    }

    // Run migrations in-memory. The data returned is always at currentSchemaVersion (or higher in the forward-compat case).
    const migrationNotes: MigrationNote[] = [];
    const migrationResult = runMigrations(parsed.data, migrationNotes);

    return {

      data: parsed.data,
      migrationNotes,
      migrationResult,
      parseError: false,
      readError: readFailure !== null,
      readFailure: readFailure?.error,
      recoveredFromBackup: parsed.recoveredFromBackup,
      recoveredParseMessage
    };
  }

  /**
   * Reads the file from disk through load() and announces what that read found: a backup recovery, a read failure, a file with no usable copy anywhere, a file
   * from a newer build, and a schema upgrade. Every one of those lines describes a repair or a limit the caller is about to act on, so it belongs to the read
   * that performed it and is emitted once per read. It answers load()'s whole result, so the write path refuses with the error of the same read that announced
   * it, and read() narrows that result to the public shape.
   */
  async function loadAndAnnounce(): Promise<FileStoreLoadResult<T>> {

    const result = await load();

    // The recovery the read performed in memory, reported with the parse failure that prompted it. The corrupt-main message is the detail that tells an
    // operator which file went bad and why, and it comes back from load() for this line alone.
    if(result.recoveredParseMessage !== undefined) {

      LOG.warn("Recovered %s from backup; main file was corrupt: %s.", options.label, result.recoveredParseMessage);
    }

    if(result.readError) {

      LOG.warn("Failed to read %s file %s: %s. Using defaults.", options.label, options.path(), formatError(result.readFailure));
    }

    /* A file with no usable copy anywhere is the one outcome that answers with defaults rather than the file's own data, so it leaves here with the parse
     * message the caller reports. Every line below describes something the read found IN the data, which this path does not have.
     */
    if(result.parseError) {

      LOG.warn("Invalid JSON in %s file %s and no usable backup available: %s. Using defaults.", options.label, options.path(), result.parseErrorMessage ?? "");

      return result;
    }

    /* A file written by a newer build passes through unmigrated, which the migration result reports as a fromVersion above the store's own schema version. The
     * pass-through is deliberate - runMigrations explains why it refuses to downgrade - and this line is what tells an operator that the file's extra fields
     * are being carried without being understood.
     */
    if((options.currentSchemaVersion !== undefined) && (result.migrationResult.fromVersion > options.currentSchemaVersion)) {

      LOG.warn("%s schema version %d is newer than this build supports (%d). Reading without migration.",
        options.label, result.migrationResult.fromVersion, options.currentSchemaVersion);
    }

    if(result.migrationResult.applied.length > 0) {

      LOG.info("Migrated %s schema from v%d to v%d (%d migration(s) applied: %s).", options.label, result.migrationResult.fromVersion,
        result.migrationResult.toVersion, result.migrationResult.applied.length, result.migrationResult.applied.join(", "));
    }

    return result;
  }

  /**
   * Reads the file through loadAndAnnounce() and answers the public shape, built from load()'s public fields alone, so the message text and the read error
   * load() carries for the announcement and the write path's refusal stay inside the store.
   */
  async function read(): Promise<FileStoreReadResult<T>> {

    const result = await loadAndAnnounce();

    // A file with no usable copy anywhere answers with defaults and the parse message the caller reports.
    if(result.parseError) {

      return {

        data: result.data,
        migrationResult: result.migrationResult,
        parseError: true,
        parseErrorMessage: result.parseErrorMessage,
        readError: false,
        recoveredFromBackup: false
      };
    }

    return {

      data: result.data,
      migrationResult: result.migrationResult,
      parseError: false,
      readError: result.readError,
      recoveredFromBackup: result.recoveredFromBackup
    };
  }

  /**
   * Prunes old snapshots for a given file, keeping only the SNAPSHOT_RETENTION most recently created. Snapshots are matched by filename prefix so each file's
   * snapshots are pruned independently. Failures (missing dir, unreadable entries, unlink errors) are best-effort - logged but never propagated, since pruning
   * is a hygiene operation and must not block the create that triggered it.
   */
  async function pruneSnapshots(snapshotDir: string, baseName: string): Promise<void> {

    let entries: string[];

    try {

      entries = await backend.readdir(snapshotDir);
    } catch {

      // Directory does not exist or is unreadable - nothing to prune.
      return;
    }

    // Match snapshots that belong to this file. Naming convention is `<baseName>.<label>` inside the snapshots dir, so prefix-matching is sufficient.
    const prefix = baseName + ".";
    const matching = entries.filter((entry) => entry.startsWith(prefix));

    if(matching.length <= SNAPSHOT_RETENTION) {

      return;
    }

    // Stat each candidate. Entries that fail to stat are dropped from the candidate list rather than blocking pruning of the rest.
    const stats = await Promise.all(matching.map(async (name) => {

      const fullPath = path.join(snapshotDir, name);

      try {

        const stat = await backend.stat(fullPath);

        return { mtime: stat.mtimeMs, path: fullPath };
      } catch {

        return null;
      }
    }));

    // Sort by mtime descending so the most recent are first; everything past the retention window is deleted. Unlinks run in parallel since they are
    // independent; a failure on one entry does not block the rest.
    const sorted = stats.filter((entry): entry is { mtime: number; path: string } => (entry !== null)).sort((a, b) => (b.mtime - a.mtime));

    await Promise.all(sorted.slice(SNAPSHOT_RETENTION).map(async (old) => {

      try {

        await backend.unlink(old.path);

        LOG.info("Pruned old snapshot %s.", old.path);
      } catch(error) {

        LOG.warn("Failed to prune snapshot %s: %s.", old.path, (error instanceof Error) ? error.message : String(error));
      }
    }));
  }

  /**
   * Creates a labeled snapshot copy of the current file inside a `snapshots/` subdirectory next to the source file. Safe to call more than once for the same
   * label, so repeated calls within the same release are no-ops after the first one. After a successful create, prunes old snapshots for this file so at most
   * SNAPSHOT_RETENTION are retained (by mtime). Snapshots are version-keyed safety nets that survive normal .bak rotation, intended to be the restore of last
   * resort when a release introduces a data-shape regression that escapes the primary safeguards.
   */
  async function snapshot(label: string): Promise<void> {

    const filePath = options.path();
    const baseName = path.basename(filePath);
    const snapshotDir = path.join(path.dirname(filePath), "snapshots");
    const snapshotPath = path.join(snapshotDir, baseName + "." + label);

    // A no-op on repeat: skip if a snapshot with this label already exists. The first boot under a given release captures the snapshot; subsequent boots see
    // it and skip, so the snapshot reflects the file's state at first-boot of that release.
    try {

      await backend.access(snapshotPath);

      return;
    } catch {

      // Snapshot does not exist yet; proceed to create it.
    }

    // Ensure the snapshots subdirectory exists. Best-effort: if mkdir fails the copyFile below surfaces the real error.
    try {

      await backend.mkdir(snapshotDir);
    } catch {

      // Best-effort; the copyFile call below will surface the underlying problem.
    }

    try {

      await backend.copyFile(filePath, snapshotPath);

      LOG.info("Created snapshot of %s at %s.", options.label, snapshotPath);
    } catch(error) {

      // Source file does not exist - first run, nothing to snapshot. Not an error.
      if((error as NodeJS.ErrnoException).code === "ENOENT") {

        return;
      }

      LOG.warn("Failed to create snapshot of %s at %s: %s.", options.label, snapshotPath,
        (error instanceof Error) ? error.message : String(error));

      return;
    }

    // Hygiene: keep only the most recent SNAPSHOT_RETENTION snapshots for this file.
    await pruneSnapshots(snapshotDir, baseName);
  }

  /**
   * Executes a single mutation: read (with migrations), guard, snapshot pre-state for validation, mutate, validate, backup, atomic write, readback. Called under
   * the serialization queue. It answers the follow-up the mutation function returned once the write is verified, and runs none of it, so the caller decides
   * where in the queue the follow-up runs.
   */
  async function doMutate<R>(fn: (current: T, snapshot: Nullable<T>) => () => Promise<R>): Promise<() => Promise<R>> {

    const filePath = options.path();

    // Read the current file state. The read transparently recovers from .bak when the main file is corrupt and runs any pending migrations; only when the
    // main file is unparseable and no usable .bak exists (missing or itself unparseable) does parseError surface here.
    const result = await loadAndAnnounce();

    // Corruption guard: refuse to modify a file that cannot be parsed and could not be recovered from backup. Prevents the cascade where a corrupt file gets
    // overwritten with nearly-empty data.
    if(result.parseError) {

      throw new FileStoreParseError(options.label, filePath, result.parseErrorMessage ?? "Unknown parse error.");
    }

    // Read-failure guard: a file that exists but could not be read answered with the default value, and writing the mutation over it would replace whatever the
    // file holds with defaults the moment a transient permission or I/O failure hid it. Refused for the same reason a file that fails to parse is, with the
    // read's own error as the refusal's cause.
    if(result.readError) {

      throw new FileStoreReadError(options.label, filePath, result.readFailure);
    }

    // Capture pre-mutation state for the validator. Skip the clone when no validator is configured to avoid the overhead.
    const prevState = options.validate ? structuredClone(result.data) : null;

    // Apply the caller's mutation. Callbacks modify data in place and answer the follow-up to run once the write has landed, and read the validator's snapshot,
    // taken with nothing between it and this call, as the data stood before them.
    const followUp = fn(result.data, prevState);

    // Run the validator if one is configured. Issues are logged without aborting the write.
    if(options.validate && prevState) {

      handleValidationIssues(options.validate(prevState, result.data));
    }

    // Apply the beforeWrite transform to produce the serializable form.
    const serializable = options.beforeWrite ? options.beforeWrite(result.data) : result.data;
    const content = stringifySorted(serializable) + "\n";

    // Ensure the data directory exists on the first write.
    if(!dataDirEnsured) {

      await backend.mkdir(getDataDir());
      dataDirEnsured = true;
    }

    // Backup: copy the current file to .bak before overwriting. Swallow ENOENT (file does not exist yet on first write).
    //
    // We skip the rotation entirely when the read recovered the in-memory state from .bak. recoveredFromBackup being true means the main file on disk is
    // unparseable and the good copy is the existing .bak, so rotating would copy the corrupt main over the only good copy there is. Leaving .bak untouched
    // keeps the prior good state while the atomic write below replaces the corrupt main with the mutated good data, which is the pair we want: main holds the
    // new state and .bak holds the one before it.
    const bakPath = filePath + ".bak";

    if(!result.recoveredFromBackup) {

      try {

        await backend.copyFile(filePath, bakPath);
      } catch(backupError) {

        if((backupError as NodeJS.ErrnoException).code !== "ENOENT") {

          LOG.warn("Failed to back up %s: %s.", filePath, (backupError instanceof Error) ? backupError.message : String(backupError));
        }
      }
    }

    // Atomic write. We are under the queue, which is what makes the shared temp path safe here and in the restore below.
    await writeAtomically(filePath, content);

    // Post-write integrity check: read the file we just wrote and verify it byte-matches what we intended to write. Catches encoder bugs, partial writes, and
    // any disk- or filesystem-level corruption that happened between writeFile and now. On a verification failure the main file is structurally suspect, so
    // restore from .bak (which still holds the prior good state) and throw - the caller's expectation that the write succeeded was wrong.
    //
    // The readback may hit page cache rather than physical disk on most platforms, so this check does NOT prove durability - that requires fsync. It does
    // prove integrity: what we asked the OS to write equals what the OS now reports as the file's contents.
    let written: string;

    try {

      written = await backend.readFile(filePath);
    } catch(readbackError) {

      LOG.error("Post-write readback failed for %s: %s.", filePath, (readbackError instanceof Error) ? readbackError.message : String(readbackError));

      throw readbackError;
    }

    if(written !== content) {

      LOG.error("Post-write integrity check failed for %s: %d bytes on disk, expected %d bytes. Restoring from backup.",
        filePath, written.length, content.length);

      // Restore the prior good state. We hold the queue, so this is a place the durable restore belongs; restoreFromBackup handles the atomic rename of
      // .bak over main.
      const recovered = await restoreFromBackup(filePath);

      if(recovered === null) {

        LOG.error("Backup recovery also failed for %s. The file is in an inconsistent state and requires operator action.", filePath);
      }

      throw new Error("Post-write integrity check failed for " + options.label + " (" + filePath + "): on-disk content does not match the intended write.");
    }

    // The file holds what the migrations changed, so their lines are true here. Neither a read nor a write that failed reaches this point, so neither claims a change.
    for(const note of result.migrationNotes) {

      LOG[note.level]("%s", note.message);
    }

    LOG.debug("persistence:write", "Saved %s to %s.", options.label, filePath);

    return followUp;
  }

  /**
   * Enqueues a mutation and its follow-up onto the serialization queue as one operation, the only place the queue is appended to. The follow-up runs inside the
   * queued operation, after the write and its readback, so the next operation reads the file only once the follow-up has settled. Errors propagate to the
   * caller but do not break the chain for subsequent callers.
   */
  async function mutateThen<R>(fn: (current: T, snapshot: Nullable<T>) => () => Promise<R>): Promise<R> {

    const operation = queue.then(async () => {

      const followUp = await doMutate(fn);

      return followUp();
    });

    // Swallow errors on the chain reference so future operations can proceed. The error still propagates to the caller via the returned promise.
    // eslint-disable-next-line @typescript-eslint/no-empty-function -- Intentional no-op: errors are propagated to the caller via the returned promise.
    queue = operation.catch(() => {});

    return operation;
  }

  /**
   * Enqueues a mutation onto the serialization queue: a mutateThen() whose follow-up resolves at once, so the queue is released as soon as the write has landed.
   */
  async function mutate(fn: (current: T, snapshot: Nullable<T>) => void): Promise<void> {

    return mutateThen((current, snapshot) => {

      fn(current, snapshot);

      return async (): Promise<void> => Promise.resolve();
    });
  }

  /**
   * Verifies the file on disk is at the current schema version and is parseable, persisting whatever repair either one needs. A no-op on repeat - when the file
   * is already current and parses, this is a single read with no write. The release boot coordinator calls this on every store after snapshots have been
   * captured, which makes boot the moment a corrupt main file with a good backup becomes a good main file on disk.
   */
  async function ensureMigrated(): Promise<MigrationResult> {

    // Peek to determine whether the file on disk needs a write. load() runs the migrations and recovers a corrupt main from .bak in memory, persists neither
    // because it does not hold the queue, and announces neither: the peek is a decision, not the event. The repair itself happens again under the queue in the
    // mutate below, whose own read announces it - once, and only on a boot that had something to repair.
    const peek = await load();

    if((peek.migrationResult.applied.length === 0) && !peek.recoveredFromBackup) {

      return peek.migrationResult;
    }

    /* Persist via a no-op mutate. mutate's internal read repeats both recoveries - the migration and the backup - so the state that lands on disk is the state
     * we just observed, and the write runs under the queue where every write to a main file belongs. A doubly-corrupt file (main and .bak both unparseable)
     * reaches neither branch: the peek reports parseError with no migrations and no recovery, so no mutate is attempted and the corruption guard never fires.
     * The cost is one extra read, on the boots where the file needed a repair.
     */
    await mutate(() => { /* no-op: the write exists to persist the schema upgrade or the recovered backup. */ });

    return peek.migrationResult;
  }

  const store: FileStore<T> = { ensureMigrated, mutate, mutateThen, read, snapshot };

  registeredStores.push(store);

  return store;
}
