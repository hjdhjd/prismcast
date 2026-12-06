/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signInHealth.test.ts: Unit tests for the sign-in verbs in signInHealth.ts: a subject's sign-in state, the automatic login attempt record and the TV provider link
 * entry. Tests focus on the read/write contract of the public API - including the tri-state sign-in transitions (verified / needsLogin / unknown) of a record and
 * of a site, and the status-aware TTL exemption.
 */

import { CURRENT_SCHEMA_VERSION, readWritten, useHealthStoreOnClock } from "./healthFile.helpers.ts";
import { LOG, getPackageVersion } from "../../../utils/index.ts";
import { LOGIN_ATTEMPT_ENDS, LOGIN_ATTEMPT_STOPS, TV_EVERYWHERE_LOGIN_ENDS, TV_EVERYWHERE_LOGIN_STOPS } from "./healthRecords.ts";
import { SERVICE_ASKS, sameSignInSubject } from "../../../types/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { anySignInNeedsLogin, clearLoginAttempt, clearSignInNeedsLogin, clearTvEverywhereLoginNotes, endLoginAttempt, endLoginAttemptTooSlow, endTvEverywhereLogin,
  getLinkEntry, getLoginAttemptEnd, getLoginAttemptSlowTries, getSignInState, getSignInsWithStoppedLoginAttempts, getSubjectsNeedingLogin,
  getSubjectsWithTvEverywhereLoginEnds, getSubjectsWithTvEverywhereLoginStops, isLoginAttemptStanding, isLoginAttemptStop, liftTvEverywhereLoginEnd,
  liftTvEverywhereLoginEndForRetry, markSignInNeedsLogin, markSignInVerified, noteTvEverywhereLoginProvider, recordLoginAttempt,
  recordTvEverywhereLoginStart } from "./signInHealth.ts";
import { flushHealthStateNow, loadHealthState } from "./healthFile.ts";
import { getHealthSnapshot, subscribeToHealth } from "./health.ts";
import { mkdir, rm, writeFile } from "node:fs/promises";
import { signInOf, site } from "./signInHealth.helpers.ts";
import type { HealthEvent } from "./healthFile.ts";
import type { SignIn } from "../../../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { WrittenHealth } from "./healthFile.helpers.ts";
import assert from "node:assert/strict";
import { firstOf } from "../../../testing.helpers.ts";
import { getHealthFilePath } from "../../paths.ts";
import { makeSignIn } from "../../../providers/registry.helpers.ts";
import { markSourcePlayed } from "./sourceHealth.ts";
import { tuneOn } from "./sourceHealth.helpers.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

describe("markSignInVerified", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("marks a site or a sign-in record verified without recording any source's result", () => {

    markSignInVerified(site("just-domain.test"));
    markSignInVerified(signInOf("just-record"));

    // A mark is a verified entry stamped at the store's clock, in the map its subject's kind keeps.
    assert.deepEqual(getSignInState(site("just-domain.test")), { status: "verified", timestamp: BASE_TIME_MS }, "the site reads verified");
    assert.deepEqual(getSignInState(signInOf("just-record")), { status: "verified", timestamp: BASE_TIME_MS }, "and so does the record");
    assert.deepEqual(getHealthSnapshot().sources, {}, "and no source holds a result");
  });

  test("keeps a sign-in record's state and a site's apart, though the site's domain spells the record's id", () => {

    markSignInVerified(signInOf("shared-key"));
    markSignInNeedsLogin(site("shared-key"));

    assert.deepEqual(getSignInState(signInOf("shared-key")), { status: "verified", timestamp: BASE_TIME_MS }, "the record keeps its own state");
    assert.deepEqual(getSignInState(site("shared-key")), { status: "needsLogin", timestamp: BASE_TIME_MS }, "and the site its own");
  });

  test("emits a healthChanged event with empty channelKey naming the subject", () => {

    let captured: Partial<HealthEvent> | undefined;
    const unsubscribe = subscribeToHealth((event) => {

      captured = event;
    });

    try {

      markSignInVerified(signInOf("stub-record"));
      assert.equal(captured?.channelKey, "");
      assert.deepEqual(captured.subject, signInOf("stub-record"));
    } finally {

      unsubscribe();
    }
  });
});

describe("getSignInState", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("returns null when the subject has no recorded state", () => {

    assert.equal(getSignInState(site("never-auth.test")), null, "a site with no state");
    assert.equal(getSignInState(signInOf("never-auth")), null, "and a record with none");
  });

  test("returns null when a verified entry is older than TTL, a record's and a site's alike", () => {

    markSignInVerified(site("ttl-domain-test"));
    markSignInVerified(signInOf("ttl-record"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.equal(getSignInState(site("ttl-domain-test")), null, "the site's verified state expired");
    assert.equal(getSignInState(signInOf("ttl-record")), null, "and so did the record's");
  });

  test("returns a needs-sign-in entry past the TTL window (needsLogin is exempt from expiry)", () => {

    /* TTL-exemption assertion for the single-key read path. The scenario ages a needsLogin entry past HEALTH_TTL and reads it: the read enters getSignInState's
     * isSignInStateExpired guard, whose status === "verified" conjunct is the mutation under test - if the predicate dropped the status check (expiring every
     * entry by age alone), the read would return null and delete the entry.
     */
    markSignInNeedsLogin(site("ttl-exempt-domain-test"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getSignInState(site("ttl-exempt-domain-test")), { status: "needsLogin", timestamp: BASE_TIME_MS },
      "needsLogin entry survives past the TTL with its original timestamp");
  });
});

describe("markSignInNeedsLogin", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("records a needs-sign-in entry without touching any source's results", () => {

    const domain = "needs-login-" + String(Math.random());

    markSignInNeedsLogin(site(domain));

    assert.deepEqual(getSignInState(site(domain)), { status: "needsLogin", timestamp: BASE_TIME_MS });
  });

  test("overwrites an existing verified entry (a fresh auth wall trumps stale verification)", () => {

    /* Tri-state transition assertion: verified -> needsLogin. The scenario enters markSignInNeedsLogin with a verified entry already in the map; the unconditional
     * set on the state map there is the mutation under test - a guard that preserved existing verified entries would leave the read below green.
     */
    markSignInVerified(site("wall-after-verified.com"));
    markSignInNeedsLogin(site("wall-after-verified.com"));

    assert.equal(getSignInState(site("wall-after-verified.com"))?.status, "needsLogin", "the wall observation overwrites the verified entry");
  });

  test("emits a healthChanged event with empty channelKey and the needsLogin status", () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSignInNeedsLogin(site("needs-login-event.com"));
      markSignInNeedsLogin(signInOf("needs-login-record"));

      assert.equal(captured.length, 2, "exactly one event per call");
      assert.deepEqual(captured, [ { channelKey: "", status: "needsLogin", subject: site("needs-login-event.com"), timestamp: BASE_TIME_MS },
        { channelKey: "", status: "needsLogin", subject: signInOf("needs-login-record"), timestamp: BASE_TIME_MS } ], "each naming its subject");
    } finally {

      unsubscribe();
    }
  });
});

/* The ask a needs-sign-in entry carries when the page that raised it asks a person for something besides a login. An entry raised by a login page carries no ask
 * key at all, so every row reads an entry whole, where a key planted with no value would show.
 */
describe("the needs-sign-in entry's ask", () => {

  // The domain the replacement rows mark.
  const DOMAIN = "ask-remarked.test";

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a mark with each ask SERVICE_ASKS holds reads back with it, survives a flush and a reload, and lists as needing login", async () => {

    const domains = SERVICE_ASKS.map((ask) => [ "ask-" + ask + ".test", ask ] as const);

    for(const [ domain, ask ] of domains) {

      markSignInNeedsLogin(site(domain), { ask });

      assert.deepEqual(getSignInState(site(domain)), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, domain + " reads back with its ask");
    }

    await flushHealthStateNow();
    await loadHealthState(null, clock);

    for(const [ domain, ask ] of domains) {

      assert.deepEqual(getSignInState(site(domain)), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, domain + " keeps its ask through the flush and the reload");
      assert.ok(getSubjectsNeedingLogin().some((subject) => sameSignInSubject(subject, site(domain))), domain + " lists as needing login");
    }
  });

  test("a plain mark, a verified mark and a later plain mark each replace an entry carrying an ask with one carrying no ask key", () => {

    markSignInNeedsLogin(site(DOMAIN), { ask: "zipCode" });
    markSignInNeedsLogin(site(DOMAIN));

    assert.deepEqual(getSignInState(site(DOMAIN)), { status: "needsLogin", timestamp: BASE_TIME_MS }, "a plain mark replaces it");

    markSignInNeedsLogin(site(DOMAIN), { ask: "zipCode" });
    markSignInVerified(site(DOMAIN));

    assert.deepEqual(getSignInState(site(DOMAIN)), { status: "verified", timestamp: BASE_TIME_MS }, "a verified mark replaces it");

    markSignInNeedsLogin(site(DOMAIN));

    assert.deepEqual(getSignInState(site(DOMAIN)), { status: "needsLogin", timestamp: BASE_TIME_MS }, "and a later plain mark carries no ask");
  });

  test("an ask SERVICE_ASKS does not hold, and an ask on a verified entry, load with no ask key, a record's and a site's alike", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {

        "unheld-ask": { state: { ask: "securityQuestion", status: "needsLogin", timestamp: BASE_TIME_MS } },
        "verified-ask": { state: { ask: "zipCode", status: "verified", timestamp: BASE_TIME_MS } }
      },
      sites: {

        "unheld-ask.test": { state: { ask: "securityQuestion", status: "needsLogin", timestamp: BASE_TIME_MS } },
        "verified-ask.test": { state: { ask: "zipCode", status: "verified", timestamp: BASE_TIME_MS } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    const loaded = { needsLogin: { status: "needsLogin", timestamp: BASE_TIME_MS }, verified: { status: "verified", timestamp: BASE_TIME_MS } } as const;
    const { signIns, sites } = getHealthSnapshot();

    assert.deepEqual({ signIns, sites }, {

      signIns: { "unheld-ask": loaded.needsLogin, "verified-ask": loaded.verified },
      sites: { "unheld-ask.test": loaded.needsLogin, "verified-ask.test": loaded.verified }
    }, "each entry loads as the store would write it, with no ask key");
  });
});

/* The TV provider link kind a site's needs-sign-in entry carries when a channel website's failed tune raised it at the site's link. It is written only with such
 * a mark and goes with the entry, so every row reads an entry whole, where a key planted with no value would show.
 */
describe("the needs-sign-in entry's TV provider link kind", () => {

  // The site the rows mark, a channel website no sign-in record holds.
  const DOMAIN = "link-kind.test";
  const SITE = site(DOMAIN);

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a link wall's mark carries the kind, read by the single-key read and the snapshot, and a mark given none carries no key", () => {

    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS }, "the single-key read carries the kind");
    assert.deepEqual(getHealthSnapshot().sites[DOMAIN], { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS }, "and so does the snapshot");

    markSignInNeedsLogin(site("no-kind.test"));
    markSignInNeedsLogin(site("no-kind-ask.test"), { ask: "zipCode" });

    assert.deepEqual(getSignInState(site("no-kind.test")), { status: "needsLogin", timestamp: BASE_TIME_MS }, "a plain mark carries no kind key");
    assert.deepEqual(getSignInState(site("no-kind-ask.test")), { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS }, "nor does an ask's mark");
  });

  test("a later mark of the other kind takes the kind off, and a link wall's mark over it puts the kind back", () => {

    markSignInNeedsLogin(SITE, { providerLink: true });
    markSignInNeedsLogin(SITE);

    assert.deepEqual(getSignInState(SITE), { status: "needsLogin", timestamp: BASE_TIME_MS }, "a mark at the site's own sign-in takes it off");

    clock.advance(1000);
    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS + 1000 }, "and a link wall's mark puts it back");
  });

  test("a dismissal and a verified mark each take the kind with the flag", () => {

    markSignInNeedsLogin(SITE, { providerLink: true });
    clearSignInNeedsLogin(SITE);

    assert.equal(getSignInState(SITE), null, "the dismissal takes the flag and its kind");

    markSignInNeedsLogin(SITE, { providerLink: true });
    markSignInVerified(SITE);

    assert.deepEqual(getSignInState(SITE), { status: "verified", timestamp: BASE_TIME_MS }, "and a verified mark replaces the flag and its kind with no kind key");
  });

  test("the kind survives a flush and a reload, and the load keeps it only as true on a needs-sign-in entry", async () => {

    markSignInNeedsLogin(SITE, { providerLink: true });

    await flushHealthStateNow();
    await loadHealthState(null, clock);

    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS }, "a written kind loads back");

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {},
      sites: {

        "kind-false.test": { state: { providerLink: false, status: "needsLogin", timestamp: BASE_TIME_MS } },
        "kind-text.test": { state: { providerLink: "true", status: "needsLogin", timestamp: BASE_TIME_MS } },
        "kind-true.test": { state: { ask: "zipCode", providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS } },
        "kind-verified.test": { state: { providerLink: true, status: "verified", timestamp: BASE_TIME_MS } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(getHealthSnapshot().sites, {

      "kind-false.test": { status: "needsLogin", timestamp: BASE_TIME_MS },
      "kind-text.test": { status: "needsLogin", timestamp: BASE_TIME_MS },
      "kind-true.test": { ask: "zipCode", providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS },
      "kind-verified.test": { status: "verified", timestamp: BASE_TIME_MS }
    }, "true is kept on a needs-sign-in entry, and any other value, or one on a verified entry, is left out");
  });
});

describe("clearSignInNeedsLogin", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("removes a needs-sign-in entry, returning the subject to unknown, and emits a change event", () => {

    /* Tri-state transition assertion: needsLogin -> unknown (the user's dismissal). The scenario enters clearSignInNeedsLogin with a needsLogin entry, so the
     * status guard passes and removeSignInState's delete is the mutation under test - without the delete, the read below would still see the flag. The event
     * assertion locks in the removal notification the health bridge relies on to re-render affected rows.
     */
    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSignInNeedsLogin(site("clear-flag.com"));

      captured.length = 0;

      clearSignInNeedsLogin(site("clear-flag.com"));

      assert.equal(getSignInState(site("clear-flag.com")), null, "the entry is removed");
      assert.equal(captured.length, 1, "exactly one event per removal");

      const removalEvent = firstOf(captured, "removal event");

      assert.equal(removalEvent.channelKey, "", "removal events carry an empty channelKey");
      assert.deepEqual(removalEvent.subject, site("clear-flag.com"), "removal events carry the subject");
      assert.equal(removalEvent.status, "failed", "and the removal's own status");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on a verified entry (a dismissal never deletes verification)", () => {

    /* The status guard is the mutation under test: the scenario enters clearSignInNeedsLogin with a verified entry, so the needsLogin comparison fails and
     * removeSignInState must never run. Without the guard, dismissing the login alert of a service that reads verified would erase legitimate verified state.
     */
    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSignInVerified(site("clear-verified.com"));

      captured.length = 0;

      clearSignInNeedsLogin(site("clear-verified.com"));

      assert.deepEqual(getSignInState(site("clear-verified.com")), { status: "verified", timestamp: BASE_TIME_MS }, "verified entry untouched");
      assert.equal(captured.length, 0, "no event fires when nothing changes");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on an unknown subject (no entry, no event)", () => {

    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      clearSignInNeedsLogin(site("never-flagged.test"));
      clearSignInNeedsLogin(signInOf("never-flagged"));

      assert.equal(captured.length, 0, "no event fires for an absent entry");
    } finally {

      unsubscribe();
    }
  });
});

describe("getSubjectsNeedingLogin", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline, and every row starts from empty maps.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("lists every domain that needs sign-in and no verified or unknown one", () => {

    markSignInNeedsLogin(site("reader-flagged-a.com"));
    markSignInVerified(site("reader-verified.com"));
    markSignInNeedsLogin(site("reader-flagged-b.com"));
    markSignInNeedsLogin(signInOf("reader-record"));
    markSignInVerified(signInOf("reader-verified-record"));

    assert.deepEqual(getSubjectsNeedingLogin(), [ signInOf("reader-record"), site("reader-flagged-a.com"), site("reader-flagged-b.com") ],
      "the records first, then the sites");
  });

  test("keeps a needs-sign-in subject past the TTL window and drops it once it clears", () => {

    markSignInNeedsLogin(site("reader-aged.com"));
    markSignInNeedsLogin(site("reader-verified-later.com"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getSubjectsNeedingLogin(), [ site("reader-aged.com"), site("reader-verified-later.com") ], "needs-sign-in entries never age out");

    clearSignInNeedsLogin(site("reader-aged.com"));
    markSignInVerified(site("reader-verified-later.com"));

    assert.deepEqual(getSubjectsNeedingLogin(), [], "a dismissal and a verified overwrite each take a subject off the list");
  });

  test("answers an empty list when no subject needs sign-in", () => {

    assert.deepEqual(getSubjectsNeedingLogin(), []);
  });

  test("the any-subject read answers true while a record or a site needs sign-in, and false otherwise", () => {

    assert.equal(anySignInNeedsLogin(), false, "nothing is flagged");

    markSignInVerified(signInOf("any-verified"));
    markSignInVerified(site("any-verified.test"));

    assert.equal(anySignInNeedsLogin(), false, "a verified state flags nothing");

    for(const subject of [ signInOf("any-record"), site("any-site.test") ]) {

      markSignInNeedsLogin(subject);

      assert.equal(anySignInNeedsLogin(), true, "a flagged " + subject.kind + " reads true");

      clearSignInNeedsLogin(subject);

      assert.equal(anySignInNeedsLogin(), false, "and its dismissal false again");
    }
  });
});

/* The automatic login attempt record: written at once before its verb answers true, standing through every mark, the dismissal, the TTL and the prune, ended
 * by a stop only while it stands, and lifted only by its remover. The rows read it through the verb answering false while one stands, through the end reader,
 * and through health.json, read after a write that copied the maps once the step under test had run.
 */
describe("the automatic login attempt record", () => {

  // The sign-in record each row records its attempt on, and its subject, the one its state is kept under.
  const RECORD = makeSignIn({ guideUrl: "https://www.attempt.test/", label: "Attempt Service", slug: "attempt" });
  const SIGN_IN = signInOf(RECORD.id);

  // A week and a day, past the verified entry's TTL.
  const PAST_TTL_MS = 8 * 24 * 60 * 60 * 1000;

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  /**
   * Names a sign-in record double by its id, for the rows whose records a file names.
   * @param id - The record's id.
   * @returns The record double.
   */
  function recordOf(id: string): SignIn {

    return makeSignIn({}, { id });
  }

  /**
   * Reads the attempt records a written sign-in map holds, each by its record's id, leaving out an entry that holds none.
   * @param signIns - The written sign-in map, or undefined when the file holds none.
   * @returns The attempt records, or undefined when the file holds no sign-in map.
   */
  function attemptsOf(signIns: WrittenHealth["signIns"] | undefined): Record<string, unknown> | undefined {

    return (signIns === undefined) ? undefined : Object.fromEntries(Object.entries(signIns).filter(([ , entry ]) => ("attempt" in entry))
      .map(([ id, { attempt } ]) => [ id, attempt ]));
  }

  /**
   * Reads the login attempt records health.json holds, as the file stands, with no flush of its own.
   * @returns The written records, or undefined when the file holds no sign-in map.
   */
  async function writtenAttempts(): Promise<Record<string, unknown> | undefined> {

    return attemptsOf((await readWritten()).signIns);
  }

  /**
   * Marks an unrelated source played and flushes, so health.json holds a write that copied the maps after the step a row just ran, and answers the records it
   * carried. The mark's own presence in the file is what shows the write came after the step, whichever write carried it: the flush's, or a debounce the row's
   * clock fired.
   * @returns The records health.json holds after the flush.
   */
  async function attemptsAfterWrite(): Promise<Record<string, unknown> | undefined> {

    const sourceKey = "unrelated-" + String(Math.random());

    markSourcePlayed(sourceKey, tuneOn("unrelated.test", sourceKey), null);

    await flushHealthStateNow();

    const written = await readWritten();

    assert.ok(written.sources[sourceKey], "precondition: health.json holds a write that copied the maps after the step");

    return attemptsOf(written.signIns);
  }

  test("answers true for a new record, false while it stands, and true again once it is lifted", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "a new record lands");
    assert.equal(await recordLoginAttempt(RECORD), false, "a standing record refuses another attempt");

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "a lifted record allows the next one");
  });

  test("health.json holds the record the moment the verb answers true, with no flush between", async () => {

    // The first flush puts the file in place, so a record the verb left to the debounce reads absent below rather than failing the read.
    await flushHealthStateNow();

    assert.equal(await recordLoginAttempt(RECORD), true, "the record landed");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and the file holds it, unfinished, with nothing flushed after the answer");
  });

  test("two calls in one turn give one true", async () => {

    assert.deepEqual(await Promise.all([ recordLoginAttempt(RECORD), recordLoginAttempt(RECORD) ]), [ true, false ]);
  });

  test("answers false when its record is lifted before its write copies the maps, and a record set in its place answers true", async () => {

    // The lift runs in the same turn as the call, after the set and before the write the call awaits copies the maps, so that write carries no record.
    const lifted = recordLoginAttempt(RECORD);

    clearLoginAttempt(RECORD);

    assert.equal(await lifted, false, "a record lifted before its write answers false");
    assert.deepEqual(await writtenAttempts(), {}, "and health.json holds no record");

    const earlier = recordLoginAttempt(RECORD);

    clearLoginAttempt(RECORD);

    const later = recordLoginAttempt(RECORD);

    assert.deepEqual(await Promise.all([ earlier, later ]), [ false, true ], "only the record standing at the answer answers true");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and health.json holds it, unfinished");
  });

  test("a source play, a verified mark, a needs-sign-in mark and a snapshot each leave the record standing", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");

    markSourcePlayed("attempt-source", tuneOn("attempt.test", "attempt-source"), SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "a source play, which verifies the sign-in, leaves it");

    markSignInVerified(SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "a verified mark leaves it");

    markSignInNeedsLogin(SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "a needs-sign-in mark leaves it");

    getHealthSnapshot();

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "the snapshot's prune leaves it");
    assert.equal(await recordLoginAttempt(RECORD), false, "and the record still stands in memory");
  });

  test("the dismissal of the sign-in's needs-sign-in flag leaves the record standing", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");

    markSignInNeedsLogin(SIGN_IN);
    clearSignInNeedsLogin(SIGN_IN);

    assert.equal(getSignInState(SIGN_IN), null, "precondition: the dismissal removed the sign-in's entry");
    assert.equal(await recordLoginAttempt(RECORD), false, "the record still stands");

    // The dismissal armed the debounce, so the flush writes the maps as the dismissal left them.
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the dismissal");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and the file still holds it");
  });

  test("a verified entry's expiry leaves the record standing through the single-key read, the snapshot and a flush", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");

    markSignInVerified(SIGN_IN);
    clock.advance(PAST_TTL_MS);

    assert.equal(getSignInState(SIGN_IN), null, "precondition: the single-key read expired the verified entry");
    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "the record survives the read's deletion");

    getHealthSnapshot();

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "and the snapshot's prune");
    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "and the write chokepoint's prune");
  });

  test("answers false after a load that met health.json as a directory, and after one that met an unparseable file with no backup", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The load's lines are not under test here. */ });

    await mkdir(getHealthFilePath());
    await loadHealthState(null, clock);

    assert.equal(await recordLoginAttempt(RECORD), false, "a load that could not read the file allows no attempt");

    await rm(getHealthFilePath(), { force: true, recursive: true });
    await writeFile(getHealthFilePath(), "this-is-not-valid-json", "utf8");
    await loadHealthState(null, clock);

    assert.equal(await recordLoginAttempt(RECORD), false, "and neither does a load that found no usable copy of it");
  });

  test("answers false when the write is refused, keeps the record in memory, and a later write carries it", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // The first flush lands a write, so the version a refused write leaves standing is a landed one rather than none at all.
    assert.equal(await flushHealthStateNow(), true, "precondition: a write landed");

    await rm(getHealthFilePath(), { force: true });
    await mkdir(getHealthFilePath());

    assert.equal(await recordLoginAttempt(RECORD), false, "a write the store refuses answers false");
    assert.ok(warn.mock.calls.some((call) => call.arguments[0] === "Failed to write health state: %s."), "and the refusal is reported in the write's own line");
    assert.equal(await recordLoginAttempt(RECORD), false, "the record stands in memory, so the process makes no further attempt on the sign-in");

    await rm(getHealthFilePath(), { force: true, recursive: true });

    assert.equal(await flushHealthStateNow(), true, "the next write lands once the file can be written");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and carries the record");
  });

  test("a record beside an armed debounce lands at once and carries the change the debounce held", async () => {

    // The first flush puts the file in place, so what the record's write carried reads apart from a write the debounce left.
    await flushHealthStateNow();

    markSourcePlayed("armed-beside", tuneOn("armed-beside.test", "armed-beside"), null);

    assert.equal(clock.pending, 2, "precondition: the mark armed the debounce beside its source's lapse");
    assert.equal(await recordLoginAttempt(RECORD), true, "the record landed");
    assert.equal(clock.pending, 1, "the record's write retired the debounce, whose change it carried, leaving the lapse");

    const written = await readWritten();

    assert.deepEqual(written.signIns, { [RECORD.id]: { attempt: { end: "unfinished" } } }, "the file holds the record, alone in its sign-in's entry");
    assert.ok(written.sources["armed-beside"], "and the mark the debounce held");
  });

  test("lifting a record arms the debounce, and the next flush writes the maps without it, while lifting none arms nothing", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(clock.pending, 0, "precondition: nothing is armed");

    clearLoginAttempt(recordOf("never-recorded"));

    assert.equal(clock.pending, 0, "lifting a record that never stood arms nothing");

    clearLoginAttempt(RECORD);

    assert.equal(clock.pending, 1, "lifting the record armed the debounce");
    assert.equal(await flushHealthStateNow(), true, "the flush wrote the lift");
    assert.deepEqual(await writtenAttempts(), {}, "and the file no longer holds the record");
  });

  test("each end LOGIN_ATTEMPT_ENDS holds but too slow loads as itself, and an end it does not hold or a value that is no record loads as unfinished and stands",
    async () => {

      const members = Object.fromEntries(LOGIN_ATTEMPT_ENDS.filter((end) => end !== "tooSlow").map((end) => [ "member-" + end, { end } ]));
      const attempts = { ...members, "not-a-record": 7, "null-record": null, "unknown-end": { end: "stoppedByTheOwner" } };

      await writeFile(getHealthFilePath(), JSON.stringify({

        deliveredSizes: {},
        schemaVersion: CURRENT_SCHEMA_VERSION,
        signIns: Object.fromEntries(Object.entries(attempts).map(([ id, attempt ]) => [ id, { attempt } ])),
        sites: {},
        sources: {}
      }), "utf8");

      await loadHealthState(null, clock);

      const ids = Object.keys(attempts);

      assert.deepEqual(await Promise.all(ids.map(async (id) => recordLoginAttempt(recordOf(id)))), ids.map(() => false), "every record stands after the load");
      assert.deepEqual(await attemptsAfterWrite(), { ...members, "not-a-record": { end: "unfinished" }, "null-record": { end: "unfinished" },
        "unknown-end": { end: "unfinished" } }, "each member loads as itself, and the rest as unfinished");
    });

  test("a too-slow record loads with its whole count or a count of 1, stands for nothing, and an unfinished record carrying a count loads with none", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {

        "counted": { attempt: { end: "tooSlow", slowTries: 4 } },
        "fractional-count": { attempt: { end: "tooSlow", slowTries: 2.5 } },
        "no-count": { attempt: { end: "tooSlow" } },
        "text-count": { attempt: { end: "tooSlow", slowTries: "3" } },
        "unfinished-with-count": { attempt: { end: "unfinished", slowTries: 2 } },
        "zero-count": { attempt: { end: "tooSlow", slowTries: 0 } }
      },
      sites: {},
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual([ "counted", "fractional-count", "no-count", "text-count", "zero-count" ].map((id) => getLoginAttemptSlowTries(recordOf(id))), [ 4, 1, 1, 1, 1 ],
      "a positive whole count is kept, and any other gives way to the least a too-slow end carries");
    assert.equal(isLoginAttemptStanding(recordOf("counted")), false, "a too-slow record stands for nothing");
    assert.equal(getLoginAttemptSlowTries(recordOf("unfinished-with-count")), 0, "an unfinished record carries no count");
    assert.equal(isLoginAttemptStanding(recordOf("unfinished-with-count")), true, "and stands");
    assert.deepEqual((await attemptsAfterWrite())?.["unfinished-with-count"], { end: "unfinished" }, "and is written back with none");
    assert.deepEqual((await attemptsAfterWrite())?.["no-count"], { end: "tooSlow", slowTries: 1 }, "while a too-slow record is written back with its count");
  });

  test("the stops hold each stop, and the ends hold unfinished, each stop and too slow, in that order", () => {

    assert.deepEqual(LOGIN_ATTEMPT_STOPS, [ "needsPerson", "stayedSlow", "unrecognized" ]);
    assert.deepEqual(LOGIN_ATTEMPT_ENDS, [ "unfinished", "needsPerson", "stayedSlow", "unrecognized", "tooSlow" ]);
  });

  test("the stop test answers true for each stop alone, and false for unfinished, too slow and no record", () => {

    assert.deepEqual(LOGIN_ATTEMPT_ENDS.map(isLoginAttemptStop), [ false, true, true, true, false ], "each stop and no other end");
    assert.equal(isLoginAttemptStop(null), false, "and no record");
  });

  test("a record stands while it is unfinished or ends in a stop, and neither a too-slow record nor no record stands", async () => {

    assert.equal(isLoginAttemptStanding(RECORD), false, "no record stands");
    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(isLoginAttemptStanding(RECORD), true, "an unfinished record stands");

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      assert.equal(endLoginAttempt(RECORD, stop), true, "precondition: the " + stop + " stop ended the record");
      assert.equal(isLoginAttemptStanding(RECORD), true, "a record ending in " + stop + " stands");
    }

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the next record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), true, "precondition: the record ended too slow");
    assert.equal(isLoginAttemptStanding(RECORD), false, "a too-slow record stands for nothing");
  });

  test("a too-slow end on a standing unfinished record carries its count, arms the debounce, emits no health event and answers true", async () => {

    const events: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
      assert.equal(clock.pending, 0, "precondition: nothing is armed");
      assert.equal(getLoginAttemptSlowTries(RECORD), 0, "an unfinished record carries no count");
      assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "the too-slow end took the record");
      assert.equal(getLoginAttemptEnd(RECORD), "tooSlow", "which ends too slow");
      assert.equal(getLoginAttemptSlowTries(RECORD), 2, "carrying the count");
      assert.equal(clock.pending, 1, "the end armed the debounce");
      assert.equal(await flushHealthStateNow(), true, "the flush wrote the end");
      assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "and health.json holds the record with its count");
      assert.deepEqual(events, [], "and the end emitted no health event");
    } finally {

      unsubscribe();
    }
  });

  test("a too-slow end writes nothing and answers false with no record, on a stopped record and on a too-slow one", async () => {

    assert.equal(endLoginAttemptTooSlow(RECORD, 1), false, "no record took the end");
    assert.equal(getLoginAttemptEnd(RECORD), null, "and none was written");
    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), true, "precondition: the record ended too slow");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the end");
    assert.equal(endLoginAttemptTooSlow(RECORD, 2), false, "a too-slow record takes no other too-slow end");
    assert.equal(getLoginAttemptSlowTries(RECORD), 1, "and keeps its count");
    assert.equal(clock.pending, 0, "and nothing was armed");

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the next record landed");
    assert.equal(endLoginAttempt(RECORD, "needsPerson"), true, "precondition: the stop ended the record");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the stop");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), false, "a stopped record takes no too-slow end");
    assert.equal(getLoginAttemptEnd(RECORD), "needsPerson", "and keeps its stop");
    assert.equal(clock.pending, 0, "and nothing was armed");
  });

  test("a stop writes nothing on a too-slow record, which reads as none", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), true, "precondition: the record ended too slow");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the end");
    assert.equal(endLoginAttempt(RECORD, "unrecognized"), false, "a too-slow record takes no stop");
    assert.equal(getLoginAttemptEnd(RECORD), "tooSlow", "and keeps its end");
    assert.equal(getLoginAttemptSlowTries(RECORD), 1, "and its count");
    assert.equal(clock.pending, 0, "and nothing was armed");
  });

  test("a new record refuses each standing record and replaces a too-slow one whole, plain and unfinished, its count gone", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(await recordLoginAttempt(RECORD), false, "an unfinished record refuses another");

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      assert.equal(endLoginAttempt(RECORD, stop), true, "precondition: the " + stop + " stop ended the record");
      // eslint-disable-next-line no-await-in-loop -- Each stop is read in turn.
      assert.equal(await recordLoginAttempt(RECORD), false, "a record ending in " + stop + " refuses another");
    }

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the next record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "precondition: the record ended too slow");
    assert.equal(await recordLoginAttempt(RECORD), true, "a too-slow record leaves the way open");
    assert.equal(getLoginAttemptEnd(RECORD), "unfinished", "the new record is unfinished");
    assert.equal(getLoginAttemptSlowTries(RECORD), 0, "and carries no count");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and health.json holds it plain, with nothing flushed after the answer");
  });

  test("a source play and a verified mark each lift a too-slow record with its count, in the one event each already makes", async () => {

    const events: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      const verifies = [ (): void => { markSourcePlayed("attempt-source", tuneOn("attempt.test", "attempt-source"), SIGN_IN); },
        (): void => { markSignInVerified(SIGN_IN); } ];

      for(const verify of verifies) {

        // eslint-disable-next-line no-await-in-loop -- Each verified reading starts from a too-slow record of its own.
        assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
        assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "precondition: the record ended too slow");

        events.length = 0;
        verify();

        assert.equal(getLoginAttemptEnd(RECORD), null, "the verified reading lifted the too-slow record");
        assert.equal(getLoginAttemptSlowTries(RECORD), 0, "and its count");
        assert.equal(events.length, 1, "in the one event the reading makes");
        // eslint-disable-next-line no-await-in-loop -- The write is read before the next reading starts.
        assert.deepEqual(await attemptsAfterWrite(), {}, "and health.json holds no record of it");
      }
    } finally {

      unsubscribe();
    }
  });

  test("a source play that verifies no subject, a needs-sign-in mark and a verified mark of a site each leave a too-slow record and its count", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "precondition: the record ended too slow");

    markSourcePlayed("attempt-source", tuneOn("attempt.test", "attempt-source"), null);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "a play that verifies no subject leaves it");

    markSignInNeedsLogin(SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "a needs-sign-in mark leaves it");

    // A site holds no attempt record, so its verified reading lifts nothing, though its domain spells the record's id.
    markSignInVerified(site(RECORD.id));

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "a site's verified mark leaves it");
  });

  test("an end on a standing record takes the stop in place of unfinished, arms the debounce, emits no health event and answers whether the end changed",
    async () => {

      const events: unknown[] = [];
      const unsubscribe = subscribeToHealth((event) => {

        events.push(event);
      });

      try {

        assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
        assert.equal(clock.pending, 0, "precondition: nothing is armed");
        assert.equal(endLoginAttempt(RECORD, "needsPerson"), true, "the end changed the record");
        assert.equal(getLoginAttemptEnd(RECORD), "needsPerson", "and the record ends in the stop");
        assert.equal(clock.pending, 1, "the end armed the debounce");
        assert.equal(await flushHealthStateNow(), true, "the flush wrote the end");
        assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "needsPerson" } }, "and health.json holds the record with its stop");
        assert.equal(endLoginAttempt(RECORD, "needsPerson"), false, "the stop the record already holds changes nothing");
        assert.equal(clock.pending, 0, "and arms nothing");
        assert.equal(endLoginAttempt(RECORD, "unrecognized"), true, "another stop takes its place");
        assert.equal(getLoginAttemptEnd(RECORD), "unrecognized", "as the record's end");
        assert.deepEqual(events, [], "and no end emitted a health event");
      } finally {

        unsubscribe();
      }

      assert.equal(await recordLoginAttempt(RECORD), false, "the ended record still stands, so no other attempt records one");
    });

  test("an end with no record standing answers false, writes no record and arms nothing, before any record and after a lift alike", async () => {

    assert.equal(endLoginAttempt(RECORD, "unrecognized"), false, "no record took the end");
    assert.equal(getLoginAttemptEnd(RECORD), null, "and none was written");
    assert.equal(clock.pending, 0, "and nothing was armed");
    assert.equal(await recordLoginAttempt(RECORD), true, "so the next attempt records one");

    clearLoginAttempt(RECORD);

    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the lift");
    assert.equal(endLoginAttempt(RECORD, "needsPerson"), false, "a lifted record takes no end");
    assert.equal(clock.pending, 0, "and nothing was armed");
    assert.deepEqual(await writtenAttempts(), {}, "health.json holds no record");
  });

  test("the end reader answers null with no record, unfinished for a new record, the stop that ended it, and null once the record is lifted", async () => {

    assert.equal(getLoginAttemptEnd(RECORD), null, "no record stands");
    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(getLoginAttemptEnd(RECORD), "unfinished", "a new record is unfinished");
    assert.equal(endLoginAttempt(RECORD, "unrecognized"), true, "precondition: the end changed the record");
    assert.equal(getLoginAttemptEnd(RECORD), "unrecognized", "an ended record answers its stop");

    clearLoginAttempt(RECORD);

    assert.equal(getLoginAttemptEnd(RECORD), null, "and a lifted one answers null");
  });

  test("the stopped-record reader answers the id of each record whose attempt ends in a stop, and no unfinished record or record with none", async () => {

    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [], "no record stands");

    for(const id of [ "unfinished", "needs-person", "unrecognized" ]) {

      // eslint-disable-next-line no-await-in-loop
      assert.equal(await recordLoginAttempt(recordOf(id)), true, "precondition: the record on " + id + " landed");
    }

    assert.equal(endLoginAttempt(recordOf("needs-person"), "needsPerson"), true, "precondition: the needs-person stop ended its record");
    assert.equal(endLoginAttempt(recordOf("unrecognized"), "unrecognized"), true, "precondition: the unrecognized stop ended its record");

    assert.deepEqual(getSignInsWithStoppedLoginAttempts().toSorted(), [ "needs-person", "unrecognized" ], "each stopped record, and no unfinished one");
  });

  test("the stopped-record reader leaves out a too-slow record, which is no stop", async () => {

    assert.equal(await recordLoginAttempt(recordOf("too-slow")), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(recordOf("too-slow"), 3), true, "precondition: the record ended too slow");
    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [], "a too-slow record is no stopped one");
  });

  test("a stopped record stays in the reader through a dismissal and a mark, leaves it with the lift, and the read emits no health event", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttempt(RECORD, "needsPerson"), true, "precondition: the stop ended the record");

    markSignInNeedsLogin(SIGN_IN, { ask: "oneTimeCode" });
    clearSignInNeedsLogin(SIGN_IN);

    assert.equal(getSignInState(SIGN_IN), null, "precondition: the dismissal cleared the flag");
    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [RECORD.id], "the dismissal leaves the stopped record");

    markSignInVerified(SIGN_IN);

    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [RECORD.id], "a verified mark leaves it too");

    const events: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      getSignInsWithStoppedLoginAttempts();
    } finally {

      unsubscribe();
    }

    assert.deepEqual(events, [], "the read emitted no health event");

    clearLoginAttempt(RECORD);

    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [], "the lift takes the record off the reader");
  });
});

describe("the TV provider link entry", () => {

  // The site the rows link, a channel website no sign-in record holds, and a record whose entry the file rows name.
  const DOMAIN = "tv-everywhere-login.test";
  const SITE = site(DOMAIN);

  // A week and a day, past the verified entry's TTL.
  const PAST_TTL_MS = 8 * 24 * 60 * 60 * 1000;

  // The running PrismCast version, which stamps every end a row writes.
  const VERSION = getPackageVersion();

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("the start lands at once, refuses while an end stands, and lands again once the end is lifted", async () => {

    // The first flush puts the file in place, so a start the verb left to the debounce reads absent below rather than failing the read.
    await flushHealthStateNow();

    assert.equal(await recordTvEverywhereLoginStart(SITE), true, "a start lands");
    assert.deepEqual((await readWritten()).sites[DOMAIN], { link: { end: "unfinished", endedAt: BASE_TIME_MS, endedBy: VERSION } },
      "and the file holds it, stamped on the store's clock, with nothing flushed after the answer");
    assert.equal(await recordTvEverywhereLoginStart(SITE), false, "a standing start refuses another");
    assert.equal(endTvEverywhereLogin(SITE, "noService"), true, "precondition: a stop takes the start's place");
    assert.equal(await recordTvEverywhereLoginStart(SITE), false, "and a stop refuses a start as well");

    liftTvEverywhereLoginEnd(SITE);

    assert.equal(await recordTvEverywhereLoginStart(SITE), true, "a lifted end allows the next start");
  });

  test("the start answers false when a verified mark lifts it before its write copies the maps", async () => {

    const started = recordTvEverywhereLoginStart(SITE);

    markSignInVerified(SITE);

    assert.equal(await started, false, "a start lifted before its write answers false");
    assert.equal(getLinkEntry(SITE), null, "and no entry stands");
  });

  test("an end is written whatever the entry holds, a start standing or none, and answers whether it changed", async () => {

    assert.equal(endTvEverywhereLogin(SITE, "unrecognized"), true, "an end with no start standing is written");
    assert.deepEqual(getLinkEntry(SITE), { end: "unrecognized", endedAt: BASE_TIME_MS, endedBy: VERSION }, "as the entry's end, stamped on the store's clock");
    assert.equal(endTvEverywhereLogin(SITE, "unrecognized"), false, "the same end again changes nothing");

    liftTvEverywhereLoginEnd(SITE);

    assert.equal(await recordTvEverywhereLoginStart(SITE), true, "precondition: a start lands");
    assert.equal(endTvEverywhereLogin(SITE, "needsPerson"), true, "an end over a standing start is written");
    assert.deepEqual(getLinkEntry(SITE), { end: "needsPerson", endedAt: BASE_TIME_MS, endedBy: VERSION }, "in the start's place");
  });

  test("the lift removes any end and leaves the provider notes standing", () => {

    noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    endTvEverywhereLogin(SITE, "noService");
    liftTvEverywhereLoginEnd(SITE);

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", refused: ["cox"] }, "the end is gone and the notes stand");
  });

  test("each note keeps its lists: a linked note names the provider and takes it off the refused and needs-person lists, and the others join their own list " +
    "once and leave the other", () => {

    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");

    assert.deepEqual(getLinkEntry(SITE), { needsPerson: ["sling"], refused: ["cox"] }, "each id joins its list once");

    noteTvEverywhereLoginProvider(SITE, "sling", "refused");

    assert.deepEqual(getLinkEntry(SITE), { refused: [ "cox", "sling" ] }, "a refused note takes its id off the needs-person list");

    noteTvEverywhereLoginProvider(SITE, "cox", "needsPerson");

    assert.deepEqual(getLinkEntry(SITE), { needsPerson: ["cox"], refused: ["sling"] }, "and a needs-person note takes its id off the refused list");

    noteTvEverywhereLoginProvider(SITE, "sling", "linked");

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "sling", needsPerson: ["cox"] }, "a linked note names the provider and takes it off the refused list");

    noteTvEverywhereLoginProvider(SITE, "cox", "linked");

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "cox" }, "and a later linked note replaces it, taking its own id off the needs-person list");
  });

  test("the clear removes the refused and needs-person lists and leaves the end and the linked provider", () => {

    noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
    endTvEverywhereLogin(SITE, "noService");
    clearTvEverywhereLoginNotes(SITE);

    assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: BASE_TIME_MS, endedBy: VERSION, linkedBy: "hulu" });
  });

  test("a verified mark lifts the end inside its one event, the notes standing, a record's and a site's alike", async () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      for(const subject of [ SITE, signInOf("foxone") ]) {

        captured.length = 0;

        noteTvEverywhereLoginProvider(subject, "hulu", "linked");
        // eslint-disable-next-line no-await-in-loop
        assert.equal(await recordTvEverywhereLoginStart(subject), true, "precondition: a start lands");

        markSignInVerified(subject);

        assert.equal(captured.length, 1, "the mark emits its one event and the link verbs none");
        assert.deepEqual(getLinkEntry(subject), { linkedBy: "hulu" }, "the end is lifted and the linked provider stands");
      }
    } finally {

      unsubscribe();
    }
  });

  test("a dismissal, a needs-sign-in mark, the prune and an expired verified state each leave the entry standing", async () => {

    endTvEverywhereLogin(SITE, "needsPerson");
    markSignInNeedsLogin(SITE, { providerLink: true });
    clearSignInNeedsLogin(SITE);
    markSignInVerified(SITE);

    // The verified mark lifted the end, so the rows below read the entry the notes leave.
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    clock.advance(PAST_TTL_MS);
    getHealthSnapshot();
    await flushHealthStateNow();

    assert.equal(getSignInState(SITE), null, "precondition: the verified state expired");
    assert.deepEqual(getLinkEntry(SITE), { refused: ["cox"] }, "the entry stands");
    assert.deepEqual((await readWritten()).sites[DOMAIN], { link: { refused: ["cox"] } }, "and is written as the site's link alone");
  });

  test("the load adopts a valid entry whole and leaves out each field that reads otherwise, and a value that is no entry", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: { foxone: { link: { end: "unfinished", linkedBy: "yttv" } } },
      sites: {

        "malformed.test": { link: { end: "givenUp", linkedBy: 7, needsPerson: [ "sling", 3 ], refused: [ "cox", "cox" ] } },
        "no-entry.test": { link: "linked" },
        "valid.test": { link: { end: "noService", linkedBy: "hulu", needsPerson: ["sling"], refused: ["cox"] }, state: { status: "needsLogin",
          timestamp: BASE_TIME_MS } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(getLinkEntry(signInOf("foxone")), { end: "unfinished", linkedBy: "yttv" }, "a record's entry loads whole");
    assert.deepEqual(getLinkEntry(site("valid.test")), { end: "noService", linkedBy: "hulu", needsPerson: ["sling"], refused: ["cox"] }, "and so does a site's");
    assert.deepEqual(getLinkEntry(site("malformed.test")), { refused: ["cox"] }, "a field that reads otherwise is left out, and a list keeps each id once");
    assert.equal(getLinkEntry(site("no-entry.test")), null, "a value that is no entry loads none");
  });

  test("a site holding an entry and no state is written as its link alone, and a subject holding none is written with no link", async () => {

    endTvEverywhereLogin(SITE, "noService");
    markSignInNeedsLogin(site("no-link.test"));
    markSignInNeedsLogin(signInOf("no-link"));
    await flushHealthStateNow();

    const { signIns, sites } = await readWritten();

    assert.deepEqual(sites[DOMAIN], { link: { end: "noService", endedAt: BASE_TIME_MS, endedBy: VERSION } }, "the linked site is written as its link alone");
    assert.deepEqual(sites["no-link.test"], { state: { status: "needsLogin", timestamp: BASE_TIME_MS } }, "a site with no entry is written with no link");
    assert.deepEqual(signIns["no-link"], { state: { status: "needsLogin", timestamp: BASE_TIME_MS } }, "and so is a record");
  });

  test("the subjects with a TV Everywhere login's stop are listed records first, and an unfinished end is no stop", async () => {

    endTvEverywhereLogin(SITE, "noService");
    endTvEverywhereLogin(signInOf("foxone"), "needsPerson");

    assert.equal(await recordTvEverywhereLoginStart(site("started.test")), true, "precondition: a start lands");
    assert.deepEqual(getSubjectsWithTvEverywhereLoginStops(), [ signInOf("foxone"), SITE ]);
  });

  test("the stops hold each stop, and the ends hold unfinished and each stop, in that order", () => {

    assert.deepEqual(TV_EVERYWHERE_LOGIN_STOPS, [ "needsPerson", "noAnswer", "noService", "unrecognized" ]);
    assert.deepEqual(TV_EVERYWHERE_LOGIN_ENDS, [ "unfinished", "needsPerson", "noAnswer", "noService", "unrecognized" ]);
  });

  test("a start and an end stamp the instant they are handed and the running version and keep the retries, and one handed no instant reads the store's clock",
    async () => {

      assert.equal(await recordTvEverywhereLoginStart(SITE, BASE_TIME_MS + 1000), true, "precondition: a start lands");
      assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: BASE_TIME_MS + 1000, endedBy: VERSION }, "the start carries its instant and version");
      assert.equal(endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS + 2000), true, "the stop is written over the start");
      assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: BASE_TIME_MS + 2000, endedBy: VERSION }, "and carries its own instant");

      liftTvEverywhereLoginEndForRetry(SITE, "delay");

      assert.equal(await recordTvEverywhereLoginStart(SITE, BASE_TIME_MS + 3000), true, "precondition: the retry's start lands");
      assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: BASE_TIME_MS + 3000, endedBy: VERSION, retries: 1 }, "the start keeps the retries");
      assert.equal(endTvEverywhereLogin(SITE, "needsPerson", BASE_TIME_MS + 4000), true, "the retry's stop is written");
      assert.deepEqual(getLinkEntry(SITE), { end: "needsPerson", endedAt: BASE_TIME_MS + 4000, endedBy: VERSION, retries: 1 }, "and so does the end");

      clock.advance(5000);
      endTvEverywhereLogin(SITE, "noAnswer");

      assert.equal(getLinkEntry(SITE)?.endedAt, BASE_TIME_MS + 5000, "an end handed no instant reads the store's clock");
    });

  test("the end's instant, its version and the retries round-trip a write and a load, and the load leaves out each that reads otherwise", async () => {

    noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
    endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS + 1000);
    liftTvEverywhereLoginEndForRetry(SITE, "delay");
    endTvEverywhereLogin(SITE, "unrecognized", BASE_TIME_MS + 2000);
    await flushHealthStateNow();

    const written = { end: "unrecognized", endedAt: BASE_TIME_MS + 2000, endedBy: VERSION, linkedBy: "hulu", retries: 1 };

    assert.deepEqual((await readWritten()).sites[DOMAIN], { link: written }, "the write carries every field");

    await loadHealthState(null, clock);

    assert.deepEqual(getLinkEntry(SITE), written, "and the load keeps every field the write wrote");

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {},
      sites: {

        "invalid.test": { link: { end: "noAnswer", endedAt: -1, endedBy: "", retries: 1.5 } },
        "mistyped.test": { link: { end: "noService", endedAt: "soon", endedBy: 7, retries: -1 } },
        "zero.test": { link: { end: "needsPerson", endedAt: 0, endedBy: "0.1.0", retries: 0 } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(getLinkEntry(site("invalid.test")), { end: "noAnswer" }, "a negative instant, an empty version and a fractional count are left out");
    assert.deepEqual(getLinkEntry(site("mistyped.test")), { end: "noService" }, "and so are fields of the wrong type and a negative count");
    assert.deepEqual(getLinkEntry(site("zero.test")), { end: "needsPerson", endedAt: 0, endedBy: "0.1.0" }, "the epoch is an instant, and no retries reads absent");
  });

  test("a verified mark and the person's lift each clear the end, its stamp and the retries, leaving the linked provider and the notes", () => {

    for(const lift of [ (): void => { markSignInVerified(SITE); }, (): void => { liftTvEverywhereLoginEnd(SITE); } ]) {

      noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
      endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
      liftTvEverywhereLoginEndForRetry(SITE, "delay");
      endTvEverywhereLogin(SITE, "unrecognized", BASE_TIME_MS);
      noteTvEverywhereLoginProvider(SITE, "cox", "refused");

      assert.equal(getLinkEntry(SITE)?.retries, 1, "precondition: a retry was counted");

      lift();

      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", refused: ["cox"] }, "the end and the whole schedule are gone");

      liftTvEverywhereLoginEndForRetry(SITE, "version");
      endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
      liftTvEverywhereLoginEndForRetry(SITE, "delay");

      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", retries: 1 }, "precondition: a count stands with no end");

      lift();

      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "and a count standing with no end is cleared too");

      clearTvEverywhereLoginNotes(SITE);
    }
  });

  test("the clear of the provider notes keeps the end, its stamp and the retries", () => {

    endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
    liftTvEverywhereLoginEndForRetry(SITE, "delay");
    endTvEverywhereLogin(SITE, "needsPerson", BASE_TIME_MS + 1000);
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
    clearTvEverywhereLoginNotes(SITE);

    assert.deepEqual(getLinkEntry(SITE), { end: "needsPerson", endedAt: BASE_TIME_MS + 1000, endedBy: VERSION, retries: 1 });
  });

  test("a retry's lift clears the end, its stamp and the provider notes, keeps the linked provider and counts the retry, a version's retry restarting the count",
    async () => {

      const captured: HealthEvent[] = [];
      const unsubscribe = subscribeToHealth((event) => {

        captured.push(event);
      });

      try {

        noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
        noteTvEverywhereLoginProvider(SITE, "cox", "refused");
        noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
        endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", retries: 1 }, "the first retry is counted and the refused and needs-person lists are cleared");

        endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.equal(getLinkEntry(SITE)?.retries, 2, "the next retry counts one more");

        assert.equal(await recordTvEverywhereLoginStart(SITE, BASE_TIME_MS), true, "precondition: a start lands");

        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.equal(getLinkEntry(SITE)?.retries, 3, "an unfinished start is lifted for a retry as a stop is");

        endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
        liftTvEverywhereLoginEndForRetry(SITE, "version");

        assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "a version's retry restarts the count");

        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "with no end standing, a retry's lift changes nothing");
        assert.equal(captured.length, 0, "and no verb emitted a health event");

        await flushHealthStateNow();

        assert.deepEqual((await readWritten()).sites[DOMAIN], { link: { linkedBy: "hulu" } }, "the lift reaches health.json");
      } finally {

        unsubscribe();
      }
    });

  test("the subjects with a TV Everywhere login's end are listed records first, an unfinished start among them", async () => {

    endTvEverywhereLogin(SITE, "noService");
    noteTvEverywhereLoginProvider(site("noted.test"), "cox", "refused");
    endTvEverywhereLogin(signInOf("foxone"), "needsPerson");

    assert.equal(await recordTvEverywhereLoginStart(site("started.test")), true, "precondition: a start lands");
    assert.deepEqual(getSubjectsWithTvEverywhereLoginEnds(), [ signInOf("foxone"), SITE, site("started.test") ], "an entry holding no end is not listed");
  });
});
