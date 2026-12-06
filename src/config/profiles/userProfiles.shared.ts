/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userProfiles.shared.ts: The custom profile key's format and length rule, which the profile store's validateProfileKey enforces and the page's profile wizard
 * reads as it checks a new profile's name.
 */

// The longest key a custom profile can carry. validateProfileKey refuses a longer one and the wizard's first step reads it, so the two cannot drift apart.
export const PROFILE_KEY_MAX_LENGTH = 50;

// The profile key's format: a letter first, then letters, digits and hyphens, never ending with a hyphen. validateProfileKey and the wizard's first step each test a
// key against it whole.
export const PROFILE_KEY_PATTERN = /^[a-zA-Z]([a-zA-Z0-9-]*[a-zA-Z0-9])?$/;
