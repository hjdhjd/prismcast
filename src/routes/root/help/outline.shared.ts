/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * outline.shared.ts: Help's outline: its sections, the groups each holds and the pieces of each group in the order Help's list shows them, which is the one list
 * of piece ids every link into Help is typed against, the server's markup and the page's tab selection reading it alike.
 */

/* A piece's id is the last part of its address ("#help/add-to-plex"), the id of its panel past the group's prefix, and the id of its heading, so an address
 * naming the id alone opens the piece as the address of an element does. The API section's pieces take the ids of the API's addresses, "#api" and
 * "#api-<group>", so a bookmark of one opens its piece, and "#api" opens the section's first piece, whose id it is.
 */

// Help's sections in the order its list shows them. A section's groups each hold pieces, and a group with no title is the only one its section holds.
export const HELP_SECTIONS = [

  {

    groups: [{ pieces: [ "what-prismcast-does", "what-you-need", "choose-services", "add-to-channels-dvr", "add-to-plex", "run-as-service",
      "add-to-dock-or-home-screen" ], title: null }],
    id: "get-started",
    title: "Get Started"
  },
  {

    groups: [
      { pieces: [ "turn-channels-on-or-off", "add-your-own-channel", "give-a-channel-sources", "replace-a-predefined-channel", "number-channels", "tag-playlists" ],
        title: "Channels" },
      { pieces: [ "rank-services", "log-in-to-a-service", "turn-on-automatic-login", "tv-everywhere-login", "rank-sources" ], title: "Services and logins" },
      { pieces: [ "build-a-profile", "find-a-channel-selector", "share-service-packs" ], title: "Sites PrismCast does not know" },
      { pieces: [ "choose-a-quality-preset", "update-prismcast", "back-up-or-move", "read-the-logs" ], title: "Quality and upkeep" }
    ],
    id: "guides",
    title: "Guides"
  },
  {

    groups: [{ pieces: [ "cannot-find-chrome", "port-in-use", "macos-blocks-node", "chrome-offline", "no-login-window", "windows-without-monitor",
      "all-tuners-in-use", "plex-cannot-play", "channel-not-found", "keeps-asking-to-log-in", "automatic-login-stops", "home-network-only", "first-tune-slow",
      "every-tune-slow", "whos-watching", "known-limitations" ], title: null }],
    id: "troubleshooting",
    title: "Troubleshooting"
  },
  {

    groups: [{ pieces: [ "tune-times", "capture-limits", "automatic-login-exposure", "displays-and-remote-access", "platform-notes", "profile-list",
      "backup-contents" ], title: null }],
    id: "reference",
    title: "Reference"
  },
  {

    groups: [{ pieces: [ "api", "api-streaming", "api-playlist", "api-channels", "api-services", "api-profiles", "api-auth", "api-management", "api-settings",
      "api-diagnostics" ], title: null }],
    id: "api",
    title: "API"
  }
] as const;

/**
 * A section of Help's list.
 */
export type HelpSection = (typeof HELP_SECTIONS)[number];

/**
 * The id of a section of Help's list.
 */
export type HelpSectionId = HelpSection["id"];

/**
 * The id of a piece of Help.
 */
export type HelpPieceId = HelpSection["groups"][number]["pieces"][number];

/**
 * The ids of the pieces a section of Help holds, which the section's module writes a piece for each of.
 */
export type HelpPiecesOf<Section extends HelpSectionId> = Extract<HelpSection, { readonly id: Section }>["groups"][number]["pieces"][number];

// The id of Help's home view, the view Help opens on while no piece is chosen.
export const HELP_HOME = "home";

/**
 * A view of Help: its home or one of its pieces.
 */
export type HelpView = HelpPieceId | typeof HELP_HOME;

// Every piece's id, in the order Help's list shows them.
export const HELP_PIECE_IDS: readonly HelpPieceId[] = HELP_SECTIONS.flatMap((section) => section.groups.flatMap((group) => group.pieces));
