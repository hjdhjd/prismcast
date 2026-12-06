/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.shared.ts: The custom profile routes' answers and the profile wizard's registries as they cross the wire, which the routes send and the page reads, the
 * bodies the profile routes read untrusted as the page's profile modules post them, the name of the wizard's data block, which the server writes into the page
 * and the wizard reads, and the ids of Export, of the pack import's picker and of the profile dialogs, which the server renders and the page's profile modules
 * show, hide, open, fill and read as those answers land.
 */

import type { DataBlock } from "../kit/dataBlock.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";

/**
 * The id of Custom Profiles' Export button, which the server renders hidden while the user holds no profile of their own and the page shows or hides as each
 * profile write's answer places the panel.
 */
export const PROFILE_EXPORT_BUTTON_ID = "export-profiles-btn";

/**
 * The id of Export Service Profiles, the dialog Export opens, which the server renders in the Custom Profiles panel while the user holds a profile of their own.
 */
export const PROFILE_EXPORT_DIALOG_ID = "export-modal";

/**
 * The ids of the profile dialogs and of the parts the page's profile modules read, which the server passes to each dialog's render and writes into its body:
 * Export Service Profiles' list and choices, its dialog's own id standing above as the panel reads it; Import Service Pack's dialog and the body its preview
 * fills; the profile test's dialog, its Check Selectors and the results the check draws; and the profile wizard's dialog, its content, error line and title and
 * the navigation and save buttons its steps show and hide.
 */
export const PROFILE_DIALOG_IDS = {

  export: {

    includeChannels: "export-include-channels",
    profileList: "export-profile-list",
    selectAll: "export-select-all",
    selectAllRow: "export-select-all-row"
  },
  import: {

    body: "import-modal-body",
    dialog: "import-modal"
  },
  test: {

    check: "test-check-btn",
    dialog: "test-modal",
    results: "test-selector-results"
  },
  wizard: {

    back: "wizard-back",
    content: "wizard-content",
    dialog: "wizard-modal",
    error: "wizard-error",
    next: "wizard-next",
    save: "wizard-save",
    saveTest: "wizard-save-test",
    title: "wizard-title"
  }
} as const;

/**
 * The id of the pack import's hidden picker, which the server renders beside Custom Profiles' Import and whose pick the page previews in Import Service Pack.
 */
export const PROFILE_IMPORT_PICKER_ID = "import-pack-file";

/**
 * The selectors a profile's test checks against the page it opened, by their names.
 */
export type TestSelectors = Readonly<Record<string, string>>;

/**
 * What a save of the profile wizard's profile posts: its domain mappings by domain, the profile's name and the profile.
 */
export interface ProfileSaveBody {

  readonly domains: Record<string, Record<string, unknown>>;
  readonly key: string;
  readonly profile: Record<string, unknown>;
}

/**
 * What a profile test's start posts: the address of the site the test opens.
 */
export interface ProfileTestBody {

  readonly url: string;
}

/**
 * What a profile test's check posts: the selectors it checks against the page the test opened.
 */
export interface ProfileCheckBody {

  readonly selectors: TestSelectors;
}

/**
 * One field the profile wizard renders and round-trips. The same descriptor shape types both the per-strategy field lists (WIZARD_STRATEGIES) and the flat
 * profile-field registry (WIZARD_FIELDS), so the client renders either from one data-driven convention: a "boolean" field is a checkbox described by its description,
 * a "text" field is an input described by its hint. placeholder is a text-arm convention (a boolean field never carries one). required is honored only by the
 * strategy fields' step-2 validation, and selector only by Save & Test, which reads the flagged fields of the chosen strategy and of the profile.
 */
export interface WizardFieldDescriptor {

  // Longer explanatory text shown beneath a boolean field's checkbox.
  readonly description?: string;

  // Short hint shown beneath a text field's input.
  readonly hint?: string;

  // The profile (or channelSelection sub-field) key this descriptor reads and writes.
  readonly id: string;

  // The field's visible label.
  readonly label: string;

  // Placeholder text for a text field's input.
  readonly placeholder?: string;

  // Whether step-2 validation requires a strategy text field to be non-empty.
  readonly required?: boolean;

  // Whether Save & Test checks the field's text as a CSS selector.
  readonly selector?: boolean;

  // Whether the field is a checkbox ("boolean") or a text input ("text").
  readonly type: "boolean" | "text";
}

/**
 * One user-configurable channel-selection strategy in the wizard: its id, display name, description, and the fields it exposes.
 */
export interface WizardStrategy {

  // Short description of when to use the strategy.
  readonly description: string;

  // The strategy's configurable fields, rendered in step 2.
  readonly fields: readonly WizardFieldDescriptor[];

  // The strategy identifier persisted as channelSelection.strategy.
  readonly id: string;

  // The strategy's display name.
  readonly name: string;
}

/**
 * One category of the profile wizard's base profiles, in the order the wizard shows them, as the profile catalog declares it.
 */
export interface WizardCategory {

  // The category's description, shown beneath its title.
  readonly description: string;

  // The category's key, which the wizard's base profiles are grouped by.
  readonly key: string;

  // The category's title.
  readonly title: string;
}

/**
 * One builtin profile the profile wizard offers to extend.
 */
export interface WizardProfileOption {

  // What the profile is for.
  readonly description: string;

  // The profile's name, which a profile that extends it names.
  readonly name: string;

  // The profile's short summary, shown beside its name.
  readonly summary: string;
}

/**
 * The builtin profiles the profile wizard offers to extend, by the key of their category.
 */
export type WizardProfiles = Readonly<Record<string, readonly WizardProfileOption[]>>;

/**
 * The profile wizard's data block, which the page draws the wizard's steps from.
 */
export interface ProfileWizardData {

  // The base profiles' categories, in the order the first step shows them.
  readonly categories: readonly WizardCategory[];

  // The profile fields the third step offers.
  readonly fields: readonly WizardFieldDescriptor[];

  // The builtin profiles a custom one may extend, by category.
  readonly profiles: WizardProfiles;

  // The channel selection strategies the second step offers.
  readonly strategies: readonly WizardStrategy[];
}

/**
 * The profile wizard's data block's name.
 */
export const PROFILE_WIZARD_DATA: DataBlock<ProfileWizardData> = { id: "profile-wizard-data" };

/**
 * A stored domain mapping as the profiles route lists it, which the wizard writes back whole, so every field it does not render round-trips as it stands.
 */
export type DomainMapping = Readonly<Record<string, unknown>>;

/**
 * A stored profile's channel selection: its strategy, and each of the strategy's fields by its id.
 */
export interface StoredChannelSelection {

  readonly [field: string]: unknown;
  readonly strategy?: string;
}

/**
 * A stored profile as the profiles route lists it: the profile it extends, its description and its channel selection, and every other field by its id.
 */
export interface StoredProfile {

  readonly [field: string]: unknown;
  readonly channelSelection?: StoredChannelSelection;
  readonly description?: string;
  readonly extends?: string;
}

/**
 * One domain a listed profile maps, with its whole stored mapping and the fields the wizard renders read flat from it.
 */
export interface ProfileDomain {

  // The whole stored mapping, which an edit writes back with only the rendered fields changed.
  readonly config: DomainMapping;

  // The domain.
  readonly domain: string;

  // The mapping's icon address, empty when it carries none.
  readonly iconUrl: string;

  // The mapping's service name, empty when it carries none.
  readonly service: string;

  // The mapping's service tag, empty when it carries none.
  readonly serviceTag: string;
}

/**
 * One custom profile as the profiles route lists it.
 */
export interface ProfileSummary {

  // How many channels name the profile.
  readonly channelCount: number;

  // Each domain mapped to the profile.
  readonly domains: readonly ProfileDomain[];

  // The profile the custom one extends.
  readonly extends: string;

  // The profile's name.
  readonly key: string;

  // The stored profile.
  readonly profile: StoredProfile;

  // The profile's channel selection strategy, or inherited when it names none.
  readonly strategy: string;
}

/**
 * What the profiles route lists: every custom profile, and every stored domain mapping by its domain.
 */
export interface ProfileListing {

  readonly domains: Readonly<Record<string, DomainMapping>>;
  readonly profiles: readonly ProfileSummary[];
}

/**
 * What a write of the custom profiles answers with beside its message and its patch: the Custom Profiles panel, the Services panel and its link, each drawn after
 * the write.
 */
export interface ProfilePanels {

  readonly linkHtml: Markup;
  readonly panelHtml: Markup;
  readonly servicesPanelHtml: Markup;
}

/**
 * What a profile's save or deletion answers with: the profile's name and the panels drawn after the write.
 */
export interface ProfileWrite extends ProfilePanels {

  readonly key: string;
}

/**
 * The counts a service pack's import answers with: what it added, and the warnings of what it could not.
 */
export interface PackImportSummary {

  readonly channelsAdded: number;
  readonly domainsAdded: number;
  readonly profilesAdded: number;
  readonly warnings: readonly string[];
}

/**
 * What a service pack's import answers with: the panels drawn after it, its counts and its warnings.
 */
export interface PackImport extends ProfilePanels {

  readonly summary: PackImportSummary;
  readonly warnings: readonly string[];
}

/**
 * What a selector check answers with: each selector's count of matching elements on the page under test, and whether it parsed.
 */
export interface SelectorCheck {

  readonly results: Readonly<Record<string, { readonly count: number; readonly valid: boolean }>>;
}

/**
 * What the end of a profile test answers with: the Custom Profiles panel drawn after it.
 */
export interface ProfileTestEnd {

  readonly panelHtml: Markup;
}
