/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * registry.ts: The providers' registry, which lists every sign-in record, each provider folder's and each row's, composes the builtin site table from each
 * provider's site rows and the rows table, and holds the TV provider table to the records it lists.
 */

import type { BuiltinDomainConfig, SignIn, SignInSubject, TvProvider } from "../types/index.ts";
import { SIGN_IN_ROWS } from "./signIns.ts";
import { SITE_ROWS } from "./sites.ts";
import { TV_PROVIDERS } from "./tvProviders.ts";
import { coxSignIn } from "./cox/signIn.ts";
import { coxSites } from "./cox/sites.ts";
import { directvSignIn } from "./directv/signIn.ts";
import { directvSites } from "./directv/sites.ts";
import { discoverySignIn } from "./discovery/signIn.ts";
import { discoverySites } from "./discovery/sites.ts";
import { fiosSignIn } from "./fios/signIn.ts";
import { fiosSites } from "./fios/sites.ts";
import { foxSignIn } from "./foxone/signIn.ts";
import { foxSites } from "./foxone/sites.ts";
import { hboSignIn } from "./hbomax/signIn.ts";
import { hboSites } from "./hbomax/sites.ts";
import { huluSignIn } from "./hulu/signIn.ts";
import { huluSites } from "./hulu/sites.ts";
import { slingSignIn } from "./sling/signIn.ts";
import { slingSites } from "./sling/sites.ts";
import { spectrumSignIn } from "./spectrum/signIn.ts";
import { spectrumSites } from "./spectrum/sites.ts";
import { xfinitySignIn } from "./xfinity/signIn.ts";
import { xfinitySites } from "./xfinity/sites.ts";
import { yttvSignIn } from "./yttv/signIn.ts";
import { yttvSites } from "./yttv/sites.ts";

/* The registry holds declarations alone. It imports the types and the declaration files beside it, never a tuning module, so the configuration layer and the
 * routes read what it holds without reaching the browser code a tuning module imports.
 */

/**
 * Composes the builtin site table from its sources, in code-point order of domain, so every walk of the table meets its rows in one order whichever source
 * declares each. A domain has one declaration, so a domain more than one source declares throws at import, naming the domain, rather than a later row
 * replacing an earlier one unseen.
 * @param sources - The rows table and each provider's site rows.
 * @returns The builtin site table.
 */
function composeSiteTable(sources: readonly Readonly<Record<string, BuiltinDomainConfig>>[]): Record<string, BuiltinDomainConfig> {

  const table: Record<string, BuiltinDomainConfig> = {};

  for(const [ domain, row ] of sources.flatMap((source) => Object.entries(source)).toSorted(([left], [right]) => ((left < right) ? -1 : 1))) {

    if(Object.hasOwn(table, domain)) {

      throw new Error("The site row for " + domain + " is declared twice.");
    }

    table[domain] = row;
  }

  return table;
}

/**
 * A sign-in record with the subject its state is filed under, the one value every address of the record resolves to.
 */
interface IndexedSignIn {

  // The record, as the registry lists it.
  readonly signIn: SignIn;

  // The record's subject, frozen, so every reader shares the one value and none can change it.
  readonly subject: SignInSubject;
}

/**
 * Indexes the sign-in records by a field each declares, its id or its registrable domain. A value of the field belongs to one record, so a value two records
 * declare throws at import, naming the value and both records, rather than one record answering for the other's unseen. The refusal names each record by its id,
 * and by its name where the id is the doubled value, since there the ids cannot tell the pair apart.
 * @param entries - Every sign-in record with its subject, in the list's order.
 * @param field - The field the records are indexed by.
 * @returns The entries by the field's value.
 */
function indexSignIns(entries: readonly IndexedSignIn[], field: "domain" | "id"): ReadonlyMap<string, IndexedSignIn> {

  const index = new Map<string, IndexedSignIn>();
  const nameOf = ({ signIn }: IndexedSignIn): string => ((field === "id") ? signIn.name : signIn.id);

  for(const entry of entries) {

    const key = entry.signIn[field];
    const holder = index.get(key);

    if(holder) {

      throw new Error("The sign-in records " + nameOf(holder) + " and " + nameOf(entry) + " both declare the " + field + " " + key + ".");
    }

    index.set(key, entry);
  }

  return index;
}

/**
 * Holds every builtin site row's declared sign-in to a record the registry lists. A row declaring an id no record holds throws at import, naming the row and the
 * id, rather than its sources belonging to no record unseen.
 * @param table - The builtin site table.
 */
function checkDeclaredSignIns(table: Readonly<Record<string, BuiltinDomainConfig>>): void {

  for(const [ domain, { signInId } ] of Object.entries(table)) {

    if((signInId !== undefined) && !getSignIn(signInId)) {

      throw new Error("The site row for " + domain + " declares the sign-in " + signInId + ", which no record holds.");
    }
  }
}

/**
 * Holds every row of the TV provider table to a record the registry lists, each once. A row naming an id no record holds, or an id an earlier row names, throws
 * at import, naming the id, rather than the table offering a provider no sign-in stands behind, or offering one twice, unseen.
 * @param providers - The TV provider table.
 */
function checkTvProviders(providers: readonly TvProvider[]): void {

  const listed = new Set<string>();

  for(const { id } of providers) {

    if(!getSignIn(id)) {

      throw new Error("The TV provider table lists the sign-in " + id + ", which no record holds.");
    }

    if(listed.has(id)) {

      throw new Error("The TV provider table lists the sign-in " + id + " twice.");
    }

    listed.add(id);
  }
}

/* This mapping associates domain keys with site profiles, service display names, and service list tags. Most keys are concise second-level domains
 * (e.g., "nbc.com", "foodnetwork.com") matching the output of extractDomain(). Keys can also be full hostnames (e.g., "tv.youtube.com") for subdomain-specific
 * overrides - domain resolution in config/profiles/profiles.ts tries the full hostname first, then falls back to the concise domain, so "tv.youtube.com" takes precedence
 * over "youtube.com" when the URL matches.
 *
 * Domains without a profile entry will use DEFAULT_SITE_PROFILE, which works for most standard video players. Domains with no service field configured, or with
 * no entry in this map at all, will display the concise domain string (e.g., a hypothetical "example.com") in the UI. Entries with a serviceTag participate in
 * the service list system - channels whose canonical URL maps to a tagged domain are identified as belonging to that subscription service rather than being
 * tagged as "direct" (free network sites).
 *
 * An entry with a profilePicker declares the site's "who's watching" screen, which the profile picker pass in browser/page/profilePicker.ts answers. Only a builtin
 * entry carries one, because it names selectors on the site's own markup, which is why this table is typed as BuiltinDomainConfig rather than DomainConfig.
 */
export const DOMAIN_CONFIG: Record<string, BuiltinDomainConfig> = composeSiteTable([ SITE_ROWS, coxSites, directvSites, discoverySites, fiosSites, foxSites,
  hboSites, huluSites, slingSites, spectrumSites, xfinitySites, yttvSites ]);

// Every sign-in record: each one a provider's folder declares, in the order the channel selection coordinator lists the providers, then each row of the
// sign-in rows table, in its order. The list is fixed at import, so a record read from it holds for the life of the process.
export const SIGN_INS: readonly SignIn[] = [
  coxSignIn, directvSignIn, discoverySignIn, fiosSignIn, foxSignIn, hboSignIn, huluSignIn, slingSignIn, spectrumSignIn, xfinitySignIn, yttvSignIn, ...SIGN_IN_ROWS
];

/* Each record with its subject, built once from the list and frozen, and the records by id and by the domain each declares, each index derived once from those
 * entries, so a record's read by id or by domain costs one lookup and answers the one subject value its record holds. They are a record's indexes: every
 * lookup of a record by id or by domain, a provider module's and a subject's included, reads one of them.
 */
const indexedSignIns: readonly IndexedSignIn[] = SIGN_INS.map((signIn) => ({ signIn, subject: Object.freeze({ id: signIn.id, kind: "signIn" }) }));
const signInsById = indexSignIns(indexedSignIns, "id");
const signInsByDomain = indexSignIns(indexedSignIns, "domain");

// The site table's declared sign-ins and the TV provider table are checked once the records are indexed, so a row naming no record refuses the import as a
// doubled id or domain does.
checkDeclaredSignIns(DOMAIN_CONFIG);
checkTvProviders(TV_PROVIDERS);

// The TV provider table, re-exported from the registry that holds it to the records, so every reader takes the checked table.
export { TV_PROVIDERS };

/**
 * Looks up a sign-in record by its id, for the paths that start from a service's id with no tuning module in hand.
 * @param id - The record's id (e.g., "hulu", "foxone").
 * @returns The record, or undefined when no record holds the id.
 */
export function getSignIn(id: string): SignIn | undefined {

  return signInsById.get(id)?.signIn;
}

/**
 * Looks up a sign-in record's name by its id, for the names a log line or a page shows...an id no record holds stands as its own name.
 * @param id - The record's id (e.g., "hulu", "foxone").
 * @returns The record's name, or the id when no record holds it.
 */
export function getSignInName(id: string): string {

  return getSignIn(id)?.name ?? id;
}

/**
 * Looks up the sign-in record declaring a registrable domain as its own, for the paths that start from an address with no record in hand, whether a provider's
 * folder or a row declares the record. A domain belongs to one record at most, which the index holds from import.
 * @param domain - The registrable domain (e.g., "hulu.com", "disneyplus.com"), as extractDomain() reads it.
 * @returns The record, or undefined when no record holds the domain.
 */
export function getSignInForDomain(domain: string): SignIn | undefined {

  return signInsByDomain.get(domain)?.signIn;
}

/**
 * Looks up the subject a sign-in record's state is filed under, by the record's id: the one frozen value the registry keeps for the record from import, so
 * every address of the record resolves to the same value and no reader can change it.
 * @param id - The record's id (e.g., "hulu", "foxone").
 * @returns The record's subject, or undefined when no record holds the id.
 */
export function getSignInSubject(id: string): SignInSubject | undefined {

  return signInsById.get(id)?.subject;
}

/**
 * Looks up the subject of the sign-in record declaring a registrable domain as its own: the same frozen value getSignInSubject answers for the record's id.
 * @param domain - The registrable domain (e.g., "hulu.com", "disneyplus.com"), as extractDomain() reads it.
 * @returns The record's subject, or undefined when no record holds the domain.
 */
export function getSignInSubjectForDomain(domain: string): SignInSubject | undefined {

  return signInsByDomain.get(domain)?.subject;
}
