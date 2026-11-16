/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.test.ts: Unit tests for the providers' registry of sign-in records. Each record a provider's folder declares is held to its literal, every field
 * written out as the record's file declares it, and to the identity its tuning module carries: its id the module's slug, its name the label, its start page
 * the login page the guide URL's site row declares, or the guide URL where the row declares none, and its state key the registrable domain of that URL, the
 * key the health store files its state under. Each row of the sign-in rows table is held to its literal, every field written out as the table declares it,
 * a route offering its automatic login included, to no module naming it, and to the site row whose service tag is its id sitting on the domain that is its
 * state key. The registry is held to list the folders' records in the coordinator's provider order, each module naming its record by identity, and then
 * the rows in their table's order, each id once; its lookup by id to answer nothing for an id no record holds; and its lookup by state key to answer each
 * key's records in the list's order and nothing for a key no record holds. The coordinator's lookup by a record's id is held to answer the module naming
 * that record, and nothing for a row's id or an id no record holds. With every provider module registered, the startup validation of the builtin profiles,
 * the site rows and the catalog channels is held to pass.
 */
import { SIGN_INS, getSignIn, getSignInsForStateKey } from "./index.ts";
import { describe, test } from "node:test";
import { getDomainConfig, validateProfiles } from "../config/profiles.ts";
import { getProviderBySlug, getProviderForSignIn, getProviderSlugs } from "../browser/channelSelection.ts";
import { SIGN_IN_ROWS } from "./signIns.ts";
import { SITE_ROWS } from "./sites.ts";
import type { SignIn } from "../types/index.ts";
import assert from "node:assert/strict";
import { extractDomain } from "../utils/index.ts";
import { readFiosSessionExpiry } from "./fios/signIn.ts";

// Every record a provider's folder declares as its file declares it, each field written out, in the coordinator's provider order.
const FOLDER_RECORDS: readonly SignIn[] = [
  { id: "cox", name: "Cox Contour TV", route: "chromeFill", startPage: "https://watchtv.cox.com/listings", stateKey: "cox.com",
    wall: { selectors: ["#okta-signin-password"] } },
  { id: "directv", name: "DirecTV Stream", route: "askChrome", startPage: "https://stream.directv.com", stateKey: "directv.com",
    wall: { selectors: ["input[type=\"email\"][autocomplete=\"username\"]"] } },
  { id: "fios", name: "Fios TV", renewal: { holdMs: 30000, leadMs: 240000, readExpiry: readFiosSessionExpiry, url: "https://tv.verizon.com/watch/home/" },
    startPage: "https://tv.verizon.com/watch/home/", stateKey: "verizon.com", wall: { hosts: ["secure.verizon.com"], selectors: ["#signInDiv .signInButton"] } },
  { id: "foxone", name: "Fox One", startPage: "https://www.fox.com", stateKey: "fox.com", wall: { selectors: ["#email-input"] } },
  { id: "hbomax", name: "HBO Max", route: "chromeFill", startPage: "https://play.hbomax.com/channels", stateKey: "hbomax.com",
    steps: { agree: "#modal-test-id-consent-modal button" }, wall: { selectors: ["a[href^=\"https://auth.hbomax.com/login\"]"] } },
  { id: "hulu", name: "Hulu", route: "askChrome", startPage: "https://www.hulu.com/hub/home", stateKey: "hulu.com",
    steps: { close: "#exit-intent-modal button.modal--close" },
    wall: { askPages: [{ ask: "oneTimeCode", page: "auth.hulu.com/web/login/enter-passcode" }], selectors: ["a.navigation__logged-out-button"] } },
  { id: "sling", name: "Sling TV", route: "chromeFill", signedOutMarkers: ["div.icon-style.profile"], startPage: "https://www.sling.com/sign-in",
    stateKey: "sling.com" },
  { id: "spectrum", name: "Spectrum TV", startPage: "https://watch.spectrum.net/guide", stateKey: "spectrum.net", wall: { selectors: ["#cc-user-password"] } },
  { id: "xfinity", name: "Xfinity Stream", route: "askChrome", settled: { host: "xtvapi.cloudtv.comcast.net", path: "/partner/drm/create-session/" },
    startPage: "https://www.xfinity.com/stream/listings", stateKey: "xfinity.com", steps: { remember: "input[name=\"rm\"]" },
    wall: { selectors: ["tv-page-grid-preview div.unauth tv-anchor.sign-in"] } },
  { id: "yttv", name: "YouTube TV", startPage: "https://tv.youtube.com/live", stateKey: "youtube.com", wall: { selectors: ["a.lb-button--signin"] } }
];

// Every row of the sign-in rows table as the table declares it, each field written out, in its order.
const ROW_RECORDS: readonly SignIn[] = [
  { id: "disneyplus", name: "Disney+", route: "askChrome", startPage: "https://www.disneyplus.com/identity/login", stateKey: "disneyplus.com",
    steps: { choice: "[data-testid=\"passwordless-login-with-pwd-btn\"]" } },
  { id: "paramountplus", name: "Paramount+", route: "chromeFill", signedInMarkers: ["a.js-user-logout"],
    startPage: "https://www.paramountplus.com/account/signin/", stateKey: "paramountplus.com" }
];

describe("the sign-in records", () => {

  for(const expected of FOLDER_RECORDS) {

    test("the " + expected.name + " record declares its literal and carries its module's identity", () => {

      const record = getSignIn(expected.id);
      const provider = getProviderBySlug(expected.id);

      assert.ok(record, "a record holds the id " + expected.id);
      assert.ok(provider, "a module carries the slug " + expected.id);
      assert.deepEqual(record, expected, "every field equals its literal");
      assert.equal(record.id, provider.slug, "the record's id is its module's slug");
      assert.equal(record.name, provider.label, "its name is the module's label");
      assert.equal(record.startPage, getDomainConfig(provider.guideUrl)?.loginUrl ?? provider.guideUrl,
        "its start page is the login page its guide's site row declares, or the module's guide URL where the row declares none");
      assert.equal(record.stateKey, extractDomain(provider.guideUrl), "its state key is the registrable domain of the module's guide URL");
      assert.equal(provider.signIn, record, "and the module names this record");
    });
  }

  for(const expected of ROW_RECORDS) {

    test("the " + expected.name + " row declares its literal with no module, its id the tag of the site row on its state key", () => {

      const record = getSignIn(expected.id);

      assert.ok(record, "a record holds the id " + expected.id);
      assert.deepEqual(record, expected, "every field equals its literal, a route offering its automatic login included");
      assert.equal(getProviderBySlug(expected.id), undefined, "no module carries its id as a slug");
      assert.equal(getProviderForSignIn(expected.id), undefined, "and no module names the record");
      assert.equal(SITE_ROWS[record.stateKey]?.serviceTag, record.id, "the site row on its state key carries its id as the service tag");
      assert.equal(extractDomain(record.startPage), record.stateKey, "and its start page sits on that registrable domain");
    });
  }
});

describe("the sign-in registry", () => {

  test("lists the folders' records in the coordinator's provider order, then the rows in their table's order", () => {

    const ids = SIGN_INS.map((signIn) => signIn.id);

    assert.deepEqual(ids, [ ...getProviderSlugs(), ...SIGN_IN_ROWS.map((signIn) => signIn.id) ], "the modules' slugs in order, then the rows' ids");
    assert.deepEqual(ids, [ ...FOLDER_RECORDS, ...ROW_RECORDS ].map((record) => record.id), "and the records the literals hold");
    assert.deepEqual(SIGN_INS.slice(FOLDER_RECORDS.length), SIGN_IN_ROWS, "the rows are the table's own records");

    for(const signIn of SIGN_INS.slice(0, FOLDER_RECORDS.length)) {

      assert.equal(getProviderBySlug(signIn.id)?.signIn, signIn, "the module of " + signIn.id + " names its record");
    }
  });

  test("holds each id once", () => {

    const ids = SIGN_INS.map((signIn) => signIn.id);

    assert.equal(new Set(ids).size, ids.length, "each id names a single record");
  });

  test("answers no record for an id no record holds", () => {

    assert.equal(getSignIn("no-such-sign-in"), undefined, "an id no record holds");
    assert.equal(getSignIn(""), undefined, "and the empty id");
  });

  test("answers each state key's records in the list's order, a folder's and a row's alike", () => {

    for(const signIn of SIGN_INS) {

      const records = getSignInsForStateKey(signIn.stateKey);

      assert.deepEqual(records, SIGN_INS.filter((candidate) => candidate.stateKey === signIn.stateKey), "the records under " + signIn.stateKey + ", in order");
      assert.ok(records.includes(signIn), "among them the record " + signIn.id + " itself");
    }

    assert.deepEqual(getSignInsForStateKey("disneyplus.com").map((signIn) => signIn.id), ["disneyplus"], "a row's key answers its row");
    assert.deepEqual(getSignInsForStateKey("hulu.com").map((signIn) => signIn.id), ["hulu"], "and a folder's key its record");
  });

  test("answers no record for a state key no record holds", () => {

    assert.deepEqual(getSignInsForStateKey("no-such-key.test"), [], "a key no record holds");
    assert.deepEqual(getSignInsForStateKey("watch.sling.com"), [], "a host under a record's key, which is no key itself");
    assert.deepEqual(getSignInsForStateKey(""), [], "and the empty key");
  });
});

describe("the module naming a sign-in record", () => {

  test("is the coordinator's answer for each folder record's id", () => {

    for(const { id } of FOLDER_RECORDS) {

      const signIn = getSignIn(id);
      const provider = getProviderForSignIn(id);

      assert.ok(signIn, "a record holds the id " + id);
      assert.ok(provider, "a module names the record " + id);
      assert.equal(provider.signIn, signIn, "the module " + provider.slug + " names that record");
      assert.equal(provider, getProviderBySlug(provider.slug), "and it is the registered module, found by its own slug");
    }
  });

  test("is no module for a row's id or an id no record holds", () => {

    for(const { id } of ROW_RECORDS) {

      assert.equal(getProviderForSignIn(id), undefined, "no module names the row " + id);
    }

    assert.equal(getProviderForSignIn("no-such-sign-in"), undefined, "an id no record holds");
    assert.equal(getProviderForSignIn(""), undefined, "and the empty id");
  });
});

describe("the builtin profiles with every provider module registered", () => {

  test("each builtin and provider profile's extends, each site row and each catalog channel names a profile that resolves, so startup validation passes", () => {

    // Importing the coordinator registers every provider module's profile, as the running server's import graph does, and the user store is empty in this
    // process, so the startup validation reads the builtin tables alone and throws on any name among them that resolves to no profile.
    assert.doesNotThrow(() => validateProfiles(), "the builtin profiles, the site rows and the catalog channels all resolve");
  });
});
