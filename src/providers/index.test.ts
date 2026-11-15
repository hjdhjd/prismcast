/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.test.ts: Unit tests for the providers' registry of sign-in records. Each record is held to its literal, every field written out as the record's file
 * declares it, and to the identity its tuning module carries: its id the module's slug, its name the label, its start page the guide URL and its state key the
 * registrable domain of that URL, the key the health store files its state under. The registry is held to list a record for every module and a module for
 * every record, in the coordinator's provider order, each module naming its record by identity, and its lookup by id to answer nothing for an id no record holds.
 * The coordinator's lookup by a record's id is held to answer the module naming that record, and nothing for an id no record holds.
 */
import { SIGN_INS, getSignIn } from "./index.ts";
import { describe, test } from "node:test";
import { getProviderBySlug, getProviderForSignIn, getProviderSlugs } from "../browser/channelSelection.ts";
import type { SignIn } from "../types/index.ts";
import assert from "node:assert/strict";
import { extractDomain } from "../utils/index.ts";
import { readFiosSessionExpiry } from "./fios/signIn.ts";

// Every record as its file declares it, each field written out, in the coordinator's provider order.
const RECORDS: readonly SignIn[] = [
  { id: "cox", name: "Cox Contour TV", route: "chromeFill", startPage: "https://watchtv.cox.com/listings", stateKey: "cox.com",
    wall: { selectors: ["#okta-signin-password"] } },
  { id: "directv", name: "DirecTV Stream", route: "askChrome", startPage: "https://stream.directv.com/guide", stateKey: "directv.com",
    wall: { selectors: ["input[type=\"email\"][autocomplete=\"username\"]"] } },
  { id: "fios", name: "Fios TV", renewal: { holdMs: 30000, leadMs: 240000, readExpiry: readFiosSessionExpiry, url: "https://tv.verizon.com/watch/home/" },
    startPage: "https://tv.verizon.com/watch/guide/", stateKey: "verizon.com", wall: { hosts: ["secure.verizon.com"], selectors: ["#signInDiv .signInButton"] } },
  { id: "foxone", name: "Fox One", startPage: "https://www.fox.com/live/channels", stateKey: "fox.com", wall: { selectors: ["#email-input"] } },
  { id: "hbomax", name: "HBO Max", route: "chromeFill", startPage: "https://play.hbomax.com/channels", stateKey: "hbomax.com",
    steps: { agree: "#modal-test-id-consent-modal button" }, wall: { selectors: ["a[href^=\"https://auth.hbomax.com/login\"]"] } },
  { id: "hulu", name: "Hulu", route: "askChrome", startPage: "https://www.hulu.com/live", stateKey: "hulu.com",
    wall: { askPages: [{ ask: "oneTimeCode", page: "auth.hulu.com/web/login/enter-passcode" }], selectors: ["a.navigation__logged-out-button"] } },
  { id: "sling", name: "Sling TV", startPage: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z", stateKey: "sling.com" },
  { id: "spectrum", name: "Spectrum TV", startPage: "https://watch.spectrum.net/guide", stateKey: "spectrum.net", wall: { selectors: ["#cc-user-password"] } },
  { id: "xfinity", name: "Xfinity Stream", route: "askChrome", startPage: "https://www.xfinity.com/stream/listings", stateKey: "xfinity.com",
    steps: { remember: "input[name=\"rm\"]" }, wall: { selectors: ["tv-page-grid-preview div.unauth tv-anchor.sign-in"] } },
  { id: "yttv", name: "YouTube TV", startPage: "https://tv.youtube.com/live", stateKey: "youtube.com", wall: { selectors: ["a.lb-button--signin"] } }
];

describe("the sign-in records", () => {

  for(const expected of RECORDS) {

    test("the " + expected.name + " record declares its literal and carries its module's identity", () => {

      const record = getSignIn(expected.id);
      const provider = getProviderBySlug(expected.id);

      assert.ok(record, "a record holds the id " + expected.id);
      assert.ok(provider, "a module carries the slug " + expected.id);
      assert.deepEqual(record, expected, "every field equals its literal");
      assert.equal(record.id, provider.slug, "the record's id is its module's slug");
      assert.equal(record.name, provider.label, "its name is the module's label");
      assert.equal(record.startPage, provider.guideUrl, "its start page is the module's guide URL");
      assert.equal(record.stateKey, extractDomain(provider.guideUrl), "its state key is the registrable domain of the module's guide URL");
      assert.equal(provider.signIn, record, "and the module names this record");
    });
  }
});

describe("the sign-in registry", () => {

  test("lists a record for every module and a module for every record, in the coordinator's provider order", () => {

    assert.deepEqual(SIGN_INS.map((signIn) => signIn.id), getProviderSlugs(), "the records' ids are the modules' slugs, in order");
    assert.deepEqual(SIGN_INS.map((signIn) => signIn.id), RECORDS.map((record) => record.id), "and the records the literals hold");

    for(const signIn of SIGN_INS) {

      assert.equal(getProviderBySlug(signIn.id)?.signIn, signIn, "the module of " + signIn.id + " names its record");
    }
  });

  test("answers no record for an id no record holds", () => {

    assert.equal(getSignIn("no-such-sign-in"), undefined, "an id no record holds");
    assert.equal(getSignIn(""), undefined, "and the empty id");
  });
});

describe("the module naming a sign-in record", () => {

  test("is the coordinator's answer for each record's id", () => {

    for(const signIn of SIGN_INS) {

      const provider = getProviderForSignIn(signIn.id);

      assert.ok(provider, "a module names the record " + signIn.id);
      assert.equal(provider.signIn, signIn, "the module " + provider.slug + " names that record");
      assert.equal(provider, getProviderBySlug(provider.slug), "and it is the registered module, found by its own slug");
    }
  });

  test("is no module for an id no record holds", () => {

    assert.equal(getProviderForSignIn("no-such-sign-in"), undefined, "an id no record holds");
    assert.equal(getProviderForSignIn(""), undefined, "and the empty id");
  });
});
