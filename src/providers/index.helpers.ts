/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.helpers.ts: Test-only sign-in record double for the stub providers the suites build. Co-located with index.ts, whose records the double stands in for.
 * Consumed by each suite whose stub provider reaches code that reads the provider's sign-in record. Excluded from the build emit by the *.helpers.ts pattern in
 * tsconfig.build.json.
 */
import type { SignIn } from "../types/index.ts";
import { extractDomain } from "../utils/index.ts";

// The fixed stand-ins for an identity field a stub provider does not carry, so every double holds each field a record requires.
const STAND_IN = { guideUrl: "https://www.stub-sign-in.test/guide", label: "Stub Service", slug: "stub-sign-in" };

/**
 * Builds a sign-in record double for a stub provider, derived from the stub's own identity as each module's record is: its id the slug, its name the label, its
 * start page the guide URL and its state key the registrable domain of that URL. So a stub states its slug, label and guide URL once, and an assertion naming
 * its label reads the record's name unchanged. A field the stub does not carry takes a fixed stand-in, and the overrides land on top: the route, the wall, the
 * steps and the renewal a row declares, or an id apart from the slug.
 * @param stub - The stub provider, of which its slug, label and guide URL are read.
 * @param stub.guideUrl - The stub's guide URL, the record's start page and the source of its state key.
 * @param stub.label - The stub's label, the record's name.
 * @param stub.slug - The stub's slug, the record's id.
 * @param overrides - The record's fields a row sets beyond the derived ones.
 * @returns The record double.
 */
export function makeSignIn(stub: { readonly guideUrl?: string; readonly label?: string; readonly slug?: string }, overrides: Partial<SignIn> = {}): SignIn {

  const startPage = stub.guideUrl ?? STAND_IN.guideUrl;

  return { id: stub.slug ?? STAND_IN.slug, name: stub.label ?? STAND_IN.label, startPage, stateKey: extractDomain(startPage), ...overrides };
}
