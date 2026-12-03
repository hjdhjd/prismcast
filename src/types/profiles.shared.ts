/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.shared.ts: The service pack format's field names, which the server's ServicePack types with their checked values and the page's pack import reads, each
 * value unchecked, as it previews a pack file.
 */

/**
 * A service pack's fields by name, each holding whatever a pack file wrote there. The server's ServicePack extends this with each field's checked type once the
 * import has validated it, and the page's preview reads a file's fields through it before anything is checked, so a field the format names is one field to both.
 */
export interface ServicePackFields {

  // The channel definitions the pack adds alongside its profiles.
  readonly channels?: unknown;

  // The domain-to-profile mappings the pack carries.
  readonly domains?: unknown;

  // The service's name, shown during import.
  readonly name?: unknown;

  // The profile definitions the pack carries.
  readonly profiles?: unknown;

  // The pack format's version.
  readonly version?: unknown;
}
