/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * registry.test.ts: Unit tests for the providers' registry of sign-in records. Each record a provider's folder declares is held to its literal, every field
 * written out as the record's file declares it, and to the identity its tuning module carries: its id the module's slug, its name the label, its start page
 * the login page the guide URL's site row declares, or the guide URL where the row declares none, its domain the registrable domain of that URL, and its id
 * the service tag of that site row. Each row of the sign-in rows table is held to its literal, every field written out as the table declares it, a route
 * offering its automatic login included, to no module naming it, and to the site row whose service tag is its id sitting on its domain. The registry is held to
 * list the folders'
 * records in the coordinator's provider order, each module naming its record by identity, and then the rows in their table's order, each id once, with an id
 * two records declare refused at import; its lookup by id to answer nothing for an id no record holds; and its lookup by domain to answer each record for its
 * own domain and nothing for a host under it, a domain no record holds or the empty domain, each domain held by one record, with a domain two records declare
 * refused at import. The builtin site table is held to the bare sling.com row as the one declaring a sign-in, Sling's, with a row declaring an id no record
 * holds refused at import. The coordinator's lookup by a record's id is held to answer the module naming that record, and nothing for a row's id or an id no
 * record holds. With every provider module registered, the startup validation of the builtin profiles, the site rows and the catalog channels is held to pass.
 * The TV provider table is held to its literal, each id naming a record, its ids in the order their services' display names sort, and an id no record holds or
 * one it lists twice refused at import.
 */

import { DOMAIN_CONFIG, SIGN_INS, TV_PROVIDERS, getSignIn, getSignInForDomain } from "./registry.ts";
import { describe, test } from "node:test";
import { getDomainConfig, validateProfiles } from "../config/profiles/profiles.ts";
import { getProviderBySlug, getProviderForSignIn, getProviderSlugs } from "../browser/tuning/channelSelection.ts";
import { ENGLISH_COLLATION } from "../utils/rules/collation.shared.ts";
import { SIGN_IN_ROWS } from "./signIns.ts";
import { SITE_ROWS } from "./sites.ts";
import type { SignIn } from "../types/index.ts";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { extractDomain } from "../utils/index.ts";
import { promisify } from "node:util";
import { readFiosSessionExpiry } from "./fios/signIn.ts";

// The bound on a child that imports the registry and does nothing else. It is many times what the registry's declarations take to load, and it sits under the
// runner's per-test timeout so a row reports a child that never ended itself.
const IMPORT_BOUND_MS = 10000;

const execFileAsync = promisify(execFile);

/**
 * Imports the providers' registry in a child process whose module hook answers one declaration file with the given source in place of its own, and reports how
 * the import ended, so a row reads the registry's import-time refusal of a declaration no real file makes.
 * @param file - The declaration file the hook answers for, as the tail of its URL (e.g., "/providers/signIns.ts").
 * @param source - The module source the hook answers with.
 * @returns "imported" when the registry imported, or the child's standard error when the import failed.
 */
async function importRegistryWith(file: string, source: string): Promise<string> {

  // The child runs as a plain process rather than as one of the runner's test processes, so the runner's marker for those is not passed on.
  const env = { ...process.env };

  delete env["NODE_TEST_CONTEXT"];

  const script = "import { registerHooks } from \"node:module\";\n" +
    "registerHooks({ load: (url, context, nextLoad) => url.endsWith(" + JSON.stringify(file) + ") ? { format: \"module\", shortCircuit: true, source: " +
    JSON.stringify(source) + " } : nextLoad(url, context) });\n" +
    "await import(" + JSON.stringify(new URL("./registry.ts", import.meta.url).href) + ");\n";

  try {

    await execFileAsync(process.execPath, [ "--input-type=module", "--eval", script ], { env, timeout: IMPORT_BOUND_MS });

    return "imported";
  } catch(error) {

    return String((error as { stderr?: string }).stderr);
  }
}

// Every record a provider's folder declares as its file declares it, each field written out, in the coordinator's provider order.
const FOLDER_RECORDS: readonly SignIn[] = [
  { domain: "cox.com", id: "cox", name: "Cox Contour TV", route: "chromeFill", startPage: "https://watchtv.cox.com/listings",
    wall: { selectors: ["#okta-signin-password"] } },
  { domain: "directv.com", id: "directv", name: "DirecTV Stream", route: "askChrome", startPage: "https://stream.directv.com",
    wall: { selectors: ["input[type=\"email\"][autocomplete=\"username\"]"] } },
  { domain: "discovery.com", id: "discovery", name: "Discovery Networks", startPage: "https://play.discovery.com/auth/providers",
    steps: { agree: "div[role=\"alertdialog\"][data-testid=\"consent-modal-dialog\"] button[data-testid=\"consent-modal-button-0\"]" },
    tvProviderLink: { kind: "picker" }, wall: { selectors: ["section[data-testid^=\"schedule-page-multilevel-\"] a[href*=\"/auth/providers\"]"] } },
  { domain: "verizon.com", id: "fios", name: "Fios TV",
    renewal: { holdMs: 75000, leadMs: 330000, readExpiry: readFiosSessionExpiry, url: "https://tv.verizon.com/watch/home/" },
    startPage: "https://tv.verizon.com/watch/home/", wall: { hosts: ["secure.verizon.com"], selectors: ["#signInDiv .signInButton"] } },
  { domain: "fox.com", id: "foxone", name: "Fox One", startPage: "https://www.fox.com", tvProviderLink: { kind: "control", text: "TV Provider" },
    wall: { selectors: ["#email-input"] } },
  { domain: "hbomax.com", id: "hbomax", name: "HBO Max", route: "chromeFill", startPage: "https://play.hbomax.com/channels",
    steps: { agree: "#modal-test-id-consent-modal button" }, wall: { selectors: ["a[href^=\"https://auth.hbomax.com/login\"]"] } },
  { domain: "hulu.com", id: "hulu", name: "Hulu", route: "askChrome", startPage: "https://www.hulu.com/hub/home",
    steps: { close: "#exit-intent-modal button.modal--close" },
    wall: { askPages: [{ ask: "oneTimeCode", page: "auth.hulu.com/web/login/enter-passcode" }], selectors: ["a.navigation__logged-out-button"] } },
  { domain: "sling.com", id: "sling", name: "Sling TV", route: "chromeFill", signedOutMarkers: ["div.icon-style.profile"],
    startPage: "https://www.sling.com/sign-in" },
  { domain: "spectrum.net", id: "spectrum", name: "Spectrum TV", startPage: "https://watch.spectrum.net/guide", wall: { selectors: ["#cc-user-password"] } },
  { domain: "xfinity.com", id: "xfinity", name: "Xfinity Stream", route: "askChrome",
    settled: { host: "xtvapi.cloudtv.comcast.net", path: "/partner/drm/create-session/" }, startPage: "https://www.xfinity.com/stream/listings",
    steps: { remember: "input[name=\"rm\"]" }, wall: { selectors: ["tv-page-grid-preview div.unauth tv-anchor.sign-in"] } },
  { domain: "youtube.com", id: "yttv", name: "YouTube TV", startPage: "https://tv.youtube.com/live", wall: { selectors: ["a.lb-button--signin"] } }
];

// Every row of the sign-in rows table as the table declares it, each field written out, in its order.
const ROW_RECORDS: readonly SignIn[] = [
  { domain: "disneyplus.com", id: "disneyplus", name: "Disney+", route: "askChrome", startPage: "https://www.disneyplus.com/identity/login",
    steps: { choice: "[data-testid=\"passwordless-login-with-pwd-btn\"]" } },
  { domain: "paramountplus.com", id: "paramountplus", name: "Paramount+", route: "chromeFill", signedInMarkers: ["a.js-user-logout"],
    startPage: "https://www.paramountplus.com/account/signin/" }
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
      assert.equal(record.domain, extractDomain(provider.guideUrl), "its domain is the registrable domain of the module's guide URL");
      assert.equal(getDomainConfig(provider.guideUrl)?.serviceTag, record.id, "the site row of its guide carries its id as the service tag");
      assert.equal(provider.signIn, record, "and the module names this record");
    });
  }

  for(const expected of ROW_RECORDS) {

    test("the " + expected.name + " row declares its literal with no module, its id the tag of the site row on its domain", () => {

      const record = getSignIn(expected.id);

      assert.ok(record, "a record holds the id " + expected.id);
      assert.deepEqual(record, expected, "every field equals its literal, a route offering its automatic login included");
      assert.equal(getProviderBySlug(expected.id), undefined, "no module carries its id as a slug");
      assert.equal(getProviderForSignIn(expected.id), undefined, "and no module names the record");
      assert.equal(SITE_ROWS[record.domain]?.serviceTag, record.id, "the site row on its domain carries its id as the service tag");
      assert.equal(extractDomain(record.startPage), record.domain, "and its start page sits on that registrable domain");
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

  test("answers each record by its own domain, a folder's and a row's alike", () => {

    for(const signIn of SIGN_INS) {

      assert.equal(getSignInForDomain(signIn.domain), signIn, "the domain " + signIn.domain + " answers the record " + signIn.id);
    }

    assert.equal(getSignInForDomain("disneyplus.com")?.id, "disneyplus", "a row's domain answers its row");
    assert.equal(getSignInForDomain("hulu.com")?.id, "hulu", "and a folder's domain its record");
  });

  test("answers no record by domain for a host under a record's domain, a domain no record holds, or the empty domain", () => {

    assert.equal(getSignInForDomain("watch.sling.com"), undefined, "a host under a record's domain, which is no record's domain itself");
    assert.equal(getSignInForDomain("no-such-domain.test"), undefined, "a domain no record holds");
    assert.equal(getSignInForDomain(""), undefined, "and the empty domain");
  });

  test("holds each domain under one record", () => {

    const domains = SIGN_INS.map((signIn) => signIn.domain);

    assert.equal(new Set(domains).size, domains.length, "each domain names a single record");
  });

  test("refuses at import a domain two records declare, naming the domain and both records", async () => {

    const doubled = "export const SIGN_IN_ROWS = [ { domain: \"hulu.com\", id: \"doubled\", name: \"Doubled\", startPage: \"https://www.hulu.com/\" } ];";

    assert.equal(await importRegistryWith("/providers/signIns.ts", "export const SIGN_IN_ROWS = [];"), "imported",
      "precondition: the registry imports in the child with the rows table answered by the hook");
    assert.ok((await importRegistryWith("/providers/signIns.ts", doubled)).includes("The sign-in records hulu and doubled both declare the domain hulu.com."),
      "a row declaring Hulu's domain is refused at import, naming the domain and both records");
  });

  test("refuses at import an id two records declare, naming the id and both records by name", async () => {

    const doubled = "export const SIGN_IN_ROWS = [ { domain: \"doubled.test\", id: \"hulu\", name: \"Doubled\", startPage: \"https://www.doubled.test/\" } ];";

    assert.equal(await importRegistryWith("/providers/signIns.ts", "export const SIGN_IN_ROWS = [];"), "imported",
      "precondition: the registry imports in the child with the rows table answered by the hook");
    assert.ok((await importRegistryWith("/providers/signIns.ts", doubled)).includes("The sign-in records Hulu and Doubled both declare the id hulu."),
      "a row declaring Hulu's id is refused at import, naming the id and both records");
  });

  test("holds the bare sling.com row as the one builtin site row declaring a sign-in, Sling's, on a row with no service tag", () => {

    const declaring = Object.entries(DOMAIN_CONFIG).flatMap(([ domain, { signInId } ]) => ((signInId === undefined) ? [] : [[ domain, signInId ]]));

    assert.deepEqual(declaring, [[ "sling.com", "sling" ]], "the bare sling.com row alone declares a sign-in, and it is Sling's");
    assert.equal(DOMAIN_CONFIG["sling.com"]?.serviceTag, undefined, "and that row carries no service tag, so its tag names no record");
  });

  test("refuses at import a site row declaring a sign-in no record holds, naming the row and the id", async () => {

    const declaring = (id: string): string => "export const slingSites = { \"sling.com\": { service: \"Sling TV\", signInId: " + JSON.stringify(id) + " } };";

    assert.equal(await importRegistryWith("/providers/sling/sites.ts", declaring("sling")), "imported",
      "precondition: the registry imports in the child with Sling's site rows answered by the hook, the row declaring Sling's record");
    assert.ok((await importRegistryWith("/providers/sling/sites.ts", declaring("no-such-sign-in"))).includes("The site row for sling.com declares the sign-in " +
      "no-such-sign-in, which no record holds."), "a row declaring an id no record holds is refused at import, naming the row and the id");
  });
});

describe("the TV provider table", () => {

  test("lists each TV provider as the table declares it, every id naming a record the registry lists", () => {

    assert.deepEqual(TV_PROVIDERS, [
      { id: "cox", names: ["Cox"] },
      { id: "directv", names: ["DIRECTV"] },
      { id: "fios", names: [ "Fios", "Verizon" ] },
      { id: "hulu", names: ["Hulu"] },
      { id: "sling", names: ["Sling TV"] },
      { id: "spectrum", names: [ "Spectrum", "Charter Spectrum" ] },
      { id: "xfinity", names: ["Xfinity"] },
      { id: "yttv", loginHosts: ["accounts.google.com"], names: ["YouTube TV"] }
    ], "every row equals its literal");

    for(const { id } of TV_PROVIDERS) {

      assert.ok(getSignIn(id), "a record holds the id " + id);
    }
  });

  test("runs its ids in the order their services' display names sort, the order Your Services shows them in with no list saved", () => {

    // A service's display name is the first site row carrying its tag that names a service, the rule the service list reads it by.
    const displayNames = new Map<string, string>();

    for(const { service, serviceTag } of Object.values(DOMAIN_CONFIG)) {

      if((serviceTag !== undefined) && (service !== undefined) && !displayNames.has(serviceTag)) {

        displayNames.set(serviceTag, service);
      }
    }

    const names = TV_PROVIDERS.map(({ id }) => {

      const name = displayNames.get(id);

      assert.ok(name, "a site row names the service of " + id);

      return name;
    });

    assert.deepEqual(names, names.toSorted(ENGLISH_COLLATION.compare), "the display names in the table's order sort as the service list sorts them");
  });

  test("refuses at import an id no record holds and an id it lists twice, naming the id", async () => {

    const table = (ids: readonly string[]): string => "export const TV_PROVIDERS = [ " + ids.map((id) => "{ id: " + JSON.stringify(id) + ", names: [\"Stub\"] }")
      .join(", ") + " ];";

    assert.equal(await importRegistryWith("/providers/tvProviders.ts", table(["hulu"])), "imported",
      "precondition: the registry imports in the child with the TV provider table answered by the hook");
    assert.ok((await importRegistryWith("/providers/tvProviders.ts", table(["no-such-sign-in"]))).includes("The TV provider table lists the sign-in " +
      "no-such-sign-in, which no record holds."), "an id no record holds is refused at import, naming the id");
    assert.ok((await importRegistryWith("/providers/tvProviders.ts", table([ "hulu", "hulu" ]))).includes("The TV provider table lists the sign-in hulu twice."),
      "and an id listed twice is refused at import, naming the id");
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
