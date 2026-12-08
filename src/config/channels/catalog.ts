/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * catalog.ts: Channel definitions for PrismCast.
 */

import type { CanonicalChannel, ChannelDefinition, ChannelMap, ServiceVariant, VariantChannel } from "../../types/index.ts";
import { CHANNEL_BINDING_KEYS } from "../../types/index.ts";

// Predefined tag vocabulary. These tags ship with PrismCast and are assigned to predefined channel definitions below. Users can delete predefined tags from
// their registry (they're tracked in channels.json deletedTags) and create their own tags. The runtime vocabulary is: (PREDEFINED_TAGS - deletedTags) + userTags.
export const PREDEFINED_TAGS: readonly string[] =
  [ "Documentary", "Entertainment", "HBO", "Kids", "Lifestyle", "Local", "Movies", "News", "Showtime", "Sports", "Starz" ];

// Site service key. When a channel has its own streaming website, this key is used in the services map. The site service always wins as canonical.
const SITE_KEY = "site";

/* Nested channel definitions. Each entry maps a channel key to a ChannelDefinition with identity fields (name, stationId) and a services map keyed by service
 * slug. The "site" key represents the channel's own streaming website. All other keys are multi-service platform slugs, such as cox, directv, disneyplus,
 * fios, foxone, hulu, paramountplus, sling, spectrum, usa, xfinity, and yttv.
 *
 * At module load, the flattener compiles these nested definitions into the flat ChannelMap consumed by the rest of the codebase. Each variant entry gets
 * canonicalKey set to its parent definition's key, which buildServiceGroups in services.ts uses to assemble service groups.
 *
 * Canonical resolution rules:
 * 1. If "site" exists in services, the canonical always gets the site URL.
 * 2. Otherwise, the service whose key sorts first alphabetically (computed, not source-order) becomes canonical.
 *
 * Adding a service whose slug sorts after the current canonical never changes it; introducing a "site" entry or an alphabetically-earlier slug does.
 *
 * Pacific timezone support:
 * - pacificStationId on an East ChannelDefinition triggers auto-generation of a Pacific sibling.
 * - Manual Pacific definitions (keys ending in "p") can pre-declare overrides (e.g., West-specific channelSelectors).
 * - Pacific generation merges inherited services from the East definition into the Pacific definition, skipping services whose channelSelector ends with the word
 *   East or West, and never overwriting existing Pacific services. See generatePacificDefinitions() for full rules.
 *
 * FAST channels: This list contains only traditional linear TV networks and public broadcasters - no FAST (Free Ad-Supported Streaming Television) channels.
 * FAST channels from platforms like Pluto TV or Tubi should not be added here. Users who want FAST content can add them as user-defined channels through the
 * web UI or user channels file, or preferably use dedicated high-quality integrations such as Plex Channels, Pluto for Channels, or Tubi for Channels.
 */
/* eslint-disable @hjdhjd/blank-line-after-open-brace, @stylistic/comma-dangle, sort-keys */
const BASE_CHANNEL_DEFINITIONS: Record<string, ChannelDefinition> = {

  abc: {
    name: "ABC",
    tags: ["Local"],
    services: {
      cox: { channelSelector: "ABC", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "ABC", url: "https://stream.directv.com" },
      fios: { channelSelector: "ABC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "ABC", url: "https://www.hulu.com/live" },
      site: { url: "https://abc.com/watch-live" },
      sling: { channelSelector: "ABC", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "ABC", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "ABC", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ABC", url: "https://tv.youtube.com/live" },
    },
  },

  abcnews: {
    name: "ABC News Live",
    tags: ["News"],
    stationId: "113380",
    services: {
      cox: { channelSelector: "ABCNL", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "ABC News Live", url: "https://stream.directv.com" },
      hulu: { channelSelector: "ABC News Live", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "ABC News Live", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      xfinity: { channelSelector: "ABCNL", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ABC News Live", url: "https://tv.youtube.com/live" },
    },
  },

  ae: {
    name: "A&E",
    tags: [ "Documentary", "Entertainment" ],
    pacificStationId: "57439",
    stationId: "51529",
    services: {
      cox: { channelSelector: "A&E", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "A&E", url: "https://stream.directv.com" },
      fios: { channelSelector: "A&E", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "A&E", url: "https://www.hulu.com/live" },
      site: { url: "https://play.aetv.com/live" },
      sling: { channelSelector: "A&E", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "A&E", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "A&E", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "A&E", url: "https://tv.youtube.com/live" },
    },
  },

  ahc: {
    name: "American Heroes",
    tags: ["Documentary"],
    stationId: "78808",
    services: {
      cox: { channelSelector: "American Heroes", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "AHCTV", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "AHC", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "American Heroes Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "American Heroes", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  amc: {
    name: "AMC",
    tags: [ "Entertainment", "Movies" ],
    pacificStationId: "78836",
    stationId: "59337",
    services: {
      cox: { channelSelector: "AMC", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "AMC", url: "https://stream.directv.com" },
      fios: { channelSelector: "AMC", url: "https://tv.verizon.com/watch/guide/" },
      sling: { channelSelector: "AMC", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "AMC", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "AMC", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "AMC", url: "https://tv.youtube.com/live" },
    },
  },

  amcthrillers: {
    name: "AMC Thrillers",
    tags: [ "Entertainment", "Movies" ],
    stationId: "115678",
    services: {
      sling: { channelSelector: "AMC Thrillers", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      yttv: { channelSelector: "AMC Thrillers", url: "https://tv.youtube.com/live" },
    },
  },

  animal: {
    name: "Animal Planet",
    tags: ["Documentary"],
    pacificStationId: "68785",
    stationId: "57394",
    services: {
      cox: { channelSelector: "Animal Planet", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Animal Planet", url: "https://stream.directv.com" },
      fios: { channelSelector: "ANPL", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Animal Planet", url: "https://www.hulu.com/live" },
      site: { channelSelector: "Animal Planet", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "Animal Planet", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Animal Planet", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Animal Planet", url: "https://tv.youtube.com/live" },
    },
  },

  axstv: {
    name: "AXS TV",
    tags: [ "Entertainment", "Sports" ],
    stationId: "28506",
    services: {
      cox: { channelSelector: "AXS TV", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "AXS TV", url: "https://stream.directv.com" },
      spectrum: { channelSelector: "AXS TV", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "AXS TV", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  bbcamerica: {
    name: "BBC America",
    tags: ["Entertainment"],
    pacificStationId: "76739",
    stationId: "64492",
    services: {
      cox: { channelSelector: "BBC America", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "BBC America", url: "https://stream.directv.com" },
      fios: { channelSelector: "BBC AM", url: "https://tv.verizon.com/watch/guide/" },
      sling: { channelSelector: "BBC America", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "BBC America", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "BBC America", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "BBC America", url: "https://tv.youtube.com/live" },
    },
  },

  bbcnews: {
    name: "BBC News (North America)",
    tags: ["News"],
    stationId: "101449",
    services: {
      cox: { channelSelector: "BBC News", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "BBC News", url: "https://stream.directv.com" },
      fios: { channelSelector: "BBC News", url: "https://tv.verizon.com/watch/guide/" },
      sling: { channelSelector: "BBC News", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "BBC World News", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "BBC News", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "BBC News", url: "https://tv.youtube.com/live" },
    },
  },

  bet: {
    name: "BET",
    tags: ["Entertainment"],
    pacificStationId: "64673",
    stationId: "63236",
    services: {
      cox: { channelSelector: "BET", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "BET", url: "https://stream.directv.com" },
      fios: { channelSelector: "BET", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "BET", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "BET", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "BET", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "BET", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "BET", url: "https://tv.youtube.com/live" },
    },
  },

  bether: {
    name: "BET Her",
    tags: ["Entertainment"],
    pacificStationId: "97360",
    stationId: "63220",
    services: {
      cox: { channelSelector: "BET Her", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "BET Her", url: "https://stream.directv.com" },
      fios: { channelSelector: "BET Her", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "BET Her", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "BET Her", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "BET Her", url: "https://tv.youtube.com/live" },
    },
  },

  bigten: {
    name: "Big 10",
    tags: ["Sports"],
    stationId: "58321",
    services: {
      cox: { channelSelector: "Big Ten Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Big Ten", url: "https://stream.directv.com" },
      foxone: { channelSelector: "BTN", url: "https://www.fox.com/live/channels" },
      hulu: { channelSelector: "Big Ten Network", url: "https://www.hulu.com/live" },
      site: { url: "https://www.foxsports.com/live/btn" },
      spectrum: { channelSelector: "Big Ten Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Big Ten Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "BTN", url: "https://tv.youtube.com/live" },
    },
  },

  bloomberg: {
    name: "Bloomberg Television",
    tags: ["News"],
    stationId: "71799",
    services: {
      cox: { channelSelector: "Bloomberg", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Bloomberg TV", url: "https://stream.directv.com" },
      fios: { channelSelector: "Bloom", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Bloomberg Television", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Bloomberg TV+", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Bloomberg TV", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Bloomberg", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Bloomberg TV+", url: "https://tv.youtube.com/live" },
    },
  },

  bloombergoriginals: {
    name: "Bloomberg Originals",
    tags: ["News"],
    stationId: "175656",
    services: {
      yttv: { channelSelector: "Bloomberg Originals", url: "https://tv.youtube.com/live" },
    },
  },

  bravo: {
    name: "Bravo",
    tags: ["Entertainment"],
    stationId: "58625",
    services: {
      cox: { channelSelector: "Bravo", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Bravo", url: "https://stream.directv.com" },
      fios: { channelSelector: "BRAVO", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Bravo", url: "https://www.hulu.com/live" },
      site: { url: "https://www.nbc.com/live?brand=bravo&callsign=bravo_east" },
      sling: { channelSelector: "Bravo", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Bravo", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Bravo", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Bravo", url: "https://tv.youtube.com/live" },
    },
  },

  bravop: {
    name: "Bravo (Pacific)",
    tags: ["Entertainment"],
    stationId: "73994",
    services: {
      site: { url: "https://www.nbc.com/live?brand=bravo&callsign=bravo_west" },
    },
  },

  cartoon: {
    name: "Cartoon Network",
    tags: ["Kids"],
    pacificStationId: "67703",
    stationId: "60048",
    services: {
      cox: { channelSelector: "Cartoon Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Cartoon Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "CARTOON", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Cartoon Network (East)", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "Cartoon Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Cartoon Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Cartoon Network", url: "https://tv.youtube.com/live" },
    },
  },

  cartoonp: {
    name: "Cartoon Network (Pacific)",
    tags: ["Kids"],
    stationId: "67703",
    services: {
      hulu: { channelSelector: "Cartoon Network (West)", url: "https://www.hulu.com/live" },
    },
  },

  cbs: {
    name: "CBS",
    tags: ["Local"],
    services: {
      cox: { channelSelector: "CBS", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "CBS", url: "https://stream.directv.com" },
      fios: { channelSelector: "CBS", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "CBS", url: "https://www.hulu.com/live" },
      paramountplus: { url: "https://www.paramountplus.com/live-tv/" },
      site: { url: "https://www.cbs.com/live-tv/stream/tveverywhere/" },
      spectrum: { channelSelector: "CBS", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "CBS", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "CBS", url: "https://tv.youtube.com/live" },
    },
  },

  cbsnews: {
    name: "CBS News 24/7",
    tags: ["News"],
    stationId: "104846",
    services: {
      hulu: { channelSelector: "CBS News 24/7", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "CBS News 24/7", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  cbssports: {
    name: "CBS Sports Network",
    tags: ["Sports"],
    stationId: "59250",
    services: {
      cox: { channelSelector: "CBS Sports Network", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "CBSSN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "CBS Sports Network", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "CBS Sports Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "CBS Sports Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "CBS Sports Network", url: "https://tv.youtube.com/live" },
    },
  },

  cmt: {
    name: "CMT",
    tags: ["Entertainment"],
    pacificStationId: "64610",
    stationId: "59440",
    services: {
      cox: { channelSelector: "CMT", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "CMT", url: "https://stream.directv.com" },
      fios: { channelSelector: "CMT", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "CMT", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "CMT", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "CMT", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "CMT", url: "https://tv.youtube.com/live" },
    },
  },

  cnbc: {
    name: "CNBC",
    tags: ["News"],
    stationId: "58780",
    services: {
      cox: { channelSelector: "CNBC", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "CNBC", url: "https://stream.directv.com" },
      fios: { channelSelector: "CNBC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "CNBC", url: "https://www.hulu.com/live" },
      site: { url: "https://www.cnbc.com/live-tv" },
      spectrum: { channelSelector: "CNBC", url: "https://watch.spectrum.net/guide" },
      usa: { channelSelector: "CNBC_US", url: "https://www.usanetwork.com/live" },
      xfinity: { channelSelector: "CNBC", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "CNBC", url: "https://tv.youtube.com/live" },
    },
  },

  cnbcworld: {
    name: "CNBC World",
    tags: ["News"],
    stationId: "26849",
    services: {
      directv: { channelSelector: "CNBC World", url: "https://stream.directv.com" },
      fios: { channelSelector: "CNBC WRL", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "CNBC World", url: "https://watch.spectrum.net/guide" },
    },
  },

  cnn: {
    name: "CNN",
    tags: ["News"],
    stationId: "58646",
    services: {
      cox: { channelSelector: "CNN", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "CNN", url: "https://stream.directv.com" },
      fios: { channelSelector: "CNN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "CNN", url: "https://www.hulu.com/live" },
      site: { url: "https://www.cnn.com/videos/cnn" },
      sling: { channelSelector: "CNN", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "CNN", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "CNN", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "CNN", url: "https://tv.youtube.com/live" },
    },
  },

  cnni: {
    name: "CNN International",
    tags: ["News"],
    stationId: "83110",
    services: {
      directv: { channelSelector: "CNNi HD East", url: "https://stream.directv.com" },
      fios: { channelSelector: "CNN IN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "CNN International", url: "https://www.hulu.com/live" },
      site: { url: "https://www.cnn.com/videos/cnn-i" },
      yttv: { channelSelector: "CNN International", url: "https://tv.youtube.com/live" },
    },
  },

  comedycentral: {
    name: "Comedy Central",
    tags: ["Entertainment"],
    pacificStationId: "64599",
    stationId: "62420",
    services: {
      cox: { channelSelector: "Comedy Central", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Comedy Central", url: "https://stream.directv.com" },
      fios: { channelSelector: "COMEDY", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Comedy Central", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Comedy Central", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Comedy Central", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Comedy Central", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Comedy Central", url: "https://tv.youtube.com/live" },
    },
  },

  cooking: {
    name: "Cooking",
    tags: ["Lifestyle"],
    stationId: "68065",
    services: {
      cox: { channelSelector: "Cooking Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Cooking Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "Cooking", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "Cooking Channel", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "Cooking Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Cooking Channel", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  cspan: {
    name: "C-SPAN",
    tags: ["News"],
    stationId: "68344",
    services: {
      cox: { channelSelector: "C-SPAN", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "C-SPAN", url: "https://stream.directv.com" },
      fios: { channelSelector: "CSPAN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "C-SPAN", url: "https://www.hulu.com/live" },
      site: { url: "https://www.c-span.org/networks/?autoplay=true&channel=c-span" },
      spectrum: { channelSelector: "C-SPAN", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "C-SPAN", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "C-SPAN", url: "https://tv.youtube.com/live" },
    },
  },

  cspan2: {
    name: "C-SPAN 2",
    tags: ["News"],
    stationId: "68334",
    services: {
      cox: { channelSelector: "CPN2D", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "C-SPAN2", url: "https://stream.directv.com" },
      fios: { channelSelector: "CSPAN2", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "C-SPAN2", url: "https://www.hulu.com/live" },
      site: { url: "https://www.c-span.org/networks/?autoplay=true&channel=c-span-2" },
      spectrum: { channelSelector: "C-SPAN 2", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "CPN2D", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "C-SPAN2", url: "https://tv.youtube.com/live" },
    },
  },

  cspan3: {
    name: "C-SPAN 3",
    tags: ["News"],
    stationId: "68332",
    services: {
      cox: { channelSelector: "CPN3H", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "CSPAN3", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "C-SPAN3", url: "https://www.hulu.com/live" },
      site: { url: "https://www.c-span.org/networks/?autoplay=true&channel=c-span-3" },
      spectrum: { channelSelector: "C-SPAN 3", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "CPN3H", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "C-SPAN3", url: "https://tv.youtube.com/live" },
    },
  },

  cw: {
    name: "CW",
    tags: ["Local"],
    services: {
      cox: { channelSelector: "CW TV", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "CW", url: "https://stream.directv.com" },
      fios: { channelSelector: "CW", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "CW", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "CW", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "CW TV", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "CW", url: "https://tv.youtube.com/live" },
    },
  },

  destinationamerica: {
    name: "Destination America",
    tags: ["Documentary"],
    stationId: "60468",
    services: {
      cox: { channelSelector: "Destination America", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Destination America HD", url: "https://stream.directv.com" },
      fios: { channelSelector: "DestAm", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "Destination America", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "Destination America", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Destination America", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  discovery: {
    name: "Discovery",
    tags: ["Documentary"],
    pacificStationId: "80399",
    stationId: "56905",
    services: {
      cox: { channelSelector: "Discovery Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Discovery", url: "https://stream.directv.com" },
      fios: { channelSelector: "DISC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Discovery", url: "https://www.hulu.com/live" },
      site: { channelSelector: "Discovery", url: "https://play.discovery.com/schedule" },
      sling: { channelSelector: "Discovery", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Discovery Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Discovery Channel", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Discovery Channel", url: "https://tv.youtube.com/live" },
    },
  },

  discoverylife: {
    name: "Discovery Life",
    tags: ["Documentary"],
    stationId: "92204",
    services: {
      cox: { channelSelector: "Discovery Life", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Discovery Life", url: "https://stream.directv.com" },
      fios: { channelSelector: "Disc Life", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "Discovery Life", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "Discovery Life", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Discovery Life", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  discoveryturbo: {
    name: "Discovery Turbo",
    tags: ["Documentary"],
    stationId: "31046",
    services: {
      cox: { channelSelector: "Discovery Turbo", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Discovery Turbo", url: "https://stream.directv.com" },
      fios: { channelSelector: "Discovery Turbo", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Discovery Turbo", url: "https://www.hulu.com/live" },
      site: { channelSelector: "Discovery Turbo", url: "https://play.discovery.com/schedule" },
      sling: { channelSelector: "Discovery Turbo", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Discovery Turbo", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Discovery Turbo", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Discovery Turbo", url: "https://tv.youtube.com/live" },
    },
  },

  disney: {
    name: "Disney",
    tags: ["Kids"],
    pacificStationId: "63320",
    stationId: "59684",
    services: {
      cox: { channelSelector: "Disney Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Disney Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "DISNEY", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Disney Channel", url: "https://www.hulu.com/live" },
      site: { url: "https://disneynow.com/watch-live?brand=004" },
      sling: { channelSelector: "Disney Channel", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Disney Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Disney Channel", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Disney Channel", url: "https://tv.youtube.com/live" },
    },
  },

  disneyjr: {
    name: "Disney Jr.",
    tags: ["Kids"],
    pacificStationId: "75004",
    stationId: "74885",
    services: {
      cox: { channelSelector: "Disney Jr.", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Disney Junior", url: "https://stream.directv.com" },
      hulu: { channelSelector: "Disney Junior", url: "https://www.hulu.com/live" },
      site: { url: "https://disneynow.com/watch-live?brand=008" },
      spectrum: { channelSelector: "Disney Junior", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Disney Jr.", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Disney Junior", url: "https://tv.youtube.com/live" },
    },
  },

  disneyxd: {
    name: "Disney XD",
    tags: ["Kids"],
    pacificStationId: "63322",
    stationId: "60006",
    services: {
      cox: { channelSelector: "Disney XD", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "DIS XD", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Disney XD", url: "https://www.hulu.com/live" },
      site: { url: "https://disneynow.com/watch-live?brand=009" },
      spectrum: { channelSelector: "Disney XD", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Disney XD", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Disney XD", url: "https://tv.youtube.com/live" },
    },
  },

  e: {
    name: "E!",
    tags: ["Entertainment"],
    stationId: "61812",
    services: {
      cox: { channelSelector: "E!", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "E!", url: "https://stream.directv.com" },
      fios: { channelSelector: "E!", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "E!", url: "https://www.hulu.com/live" },
      site: { channelSelector: "E-_East", url: "https://www.usanetwork.com/live" },
      sling: { channelSelector: "E!", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "E!", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "E!", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "E!", url: "https://tv.youtube.com/live" },
    },
  },

  ep: {
    name: "E! (Pacific)",
    tags: ["Entertainment"],
    stationId: "91579",
    services: {
      site: { channelSelector: "E-_West", url: "https://www.usanetwork.com/live" },
    },
  },

  espn: {
    name: "ESPN",
    tags: ["Sports"],
    stationId: "32645",
    services: {
      cox: { channelSelector: "ESPN", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "ESPN", url: "https://stream.directv.com" },
      disneyplus: { channelSelector: "poster_linear_espn_none", url: "https://www.disneyplus.com/browse/live" },
      fios: { channelSelector: "ESPN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "ESPN", url: "https://www.hulu.com/live" },
      site: { url: "https://www.espn.com/watch/player?network=espn" },
      sling: { channelSelector: "ESPN", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "ESPN", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "ESPN", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ESPN", url: "https://tv.youtube.com/live" },
    },
  },

  espn2: {
    name: "ESPN2",
    tags: ["Sports"],
    stationId: "45507",
    services: {
      cox: { channelSelector: "ES2HD", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "ESPN2", url: "https://stream.directv.com" },
      disneyplus: { channelSelector: "poster_linear_espn2_none", url: "https://www.disneyplus.com/browse/live" },
      fios: { channelSelector: "ESPN2", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "ESPN2", url: "https://www.hulu.com/live" },
      site: { url: "https://www.espn.com/watch/player?network=espn2" },
      sling: { channelSelector: "ESPN2", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "ESPN2", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "ES2HD", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ESPN2", url: "https://tv.youtube.com/live" },
    },
  },

  espnacc: {
    name: "ACC Network",
    tags: ["Sports"],
    stationId: "111871",
    services: {
      cox: { channelSelector: "ACC Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "ACC Network", url: "https://stream.directv.com" },
      disneyplus: { channelSelector: "poster_linear_acc-network_none", url: "https://www.disneyplus.com/browse/live" },
      fios: { channelSelector: "ACCNet", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "ACC Network", url: "https://www.hulu.com/live" },
      site: { url: "https://www.espn.com/watch/player?network=acc" },
      spectrum: { channelSelector: "ACC Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "ACC Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ACC Network", url: "https://tv.youtube.com/live" },
    },
  },

  espndeportes: {
    name: "ESPN Deportes",
    tags: ["Sports"],
    stationId: "71914",
    services: {
      cox: { channelSelector: "ESPN Deportes", url: "https://watchtv.cox.com/listings" },
      disneyplus: { channelSelector: "poster_linear_espn-deportes_none", url: "https://www.disneyplus.com/browse/live" },
      fios: { channelSelector: "ESPNde", url: "https://tv.verizon.com/watch/guide/" },
      site: { url: "https://www.espn.com/watch/player?network=espndeportes" },
      spectrum: { channelSelector: "ESPN Deportes", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "ESPN Deportes", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ESPN Deportes", url: "https://tv.youtube.com/live" },
    },
  },

  espnews: {
    name: "ESPNews",
    tags: ["Sports"],
    stationId: "59976",
    services: {
      cox: { channelSelector: "ESWHD", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "ESPNews", url: "https://stream.directv.com" },
      disneyplus: { channelSelector: "poster_linear_espnews_none", url: "https://www.disneyplus.com/browse/live" },
      fios: { channelSelector: "ESPNews", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "ESPNEWS", url: "https://www.hulu.com/live" },
      site: { url: "https://www.espn.com/watch/player?network=espnews" },
      spectrum: { channelSelector: "ESPNews", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "ESWHD", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ESPNEWS", url: "https://tv.youtube.com/live" },
    },
  },

  espnsec: {
    name: "SEC Network",
    tags: ["Sports"],
    stationId: "89714",
    services: {
      cox: { channelSelector: "SEC", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "SEC Network", url: "https://stream.directv.com" },
      disneyplus: { channelSelector: "poster_linear_sec-network_none", url: "https://www.disneyplus.com/browse/live" },
      fios: { channelSelector: "SEC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "SEC Network", url: "https://www.hulu.com/live" },
      site: { url: "https://www.espn.com/watch/player?network=sec" },
      spectrum: { channelSelector: "SEC Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "SEC", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "SEC Network", url: "https://tv.youtube.com/live" },
    },
  },

  espnu: {
    name: "ESPNU",
    tags: ["Sports"],
    stationId: "60696",
    services: {
      cox: { channelSelector: "ESPNU", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "ESPNU", url: "https://stream.directv.com" },
      disneyplus: { channelSelector: "poster_linear_espnu_none", url: "https://www.disneyplus.com/browse/live" },
      fios: { channelSelector: "ESPN U", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "ESPNU", url: "https://www.hulu.com/live" },
      site: { url: "https://www.espn.com/watch/player?network=espnu" },
      spectrum: { channelSelector: "ESPNU", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "ESPNU", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ESPNU", url: "https://tv.youtube.com/live" },
    },
  },

  fbc: {
    name: "Fox Business",
    tags: ["News"],
    stationId: "58718",
    services: {
      cox: { channelSelector: "Fox Business", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Fox Business Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "FoxBus", url: "https://tv.verizon.com/watch/guide/" },
      foxone: { channelSelector: "FBN", url: "https://www.fox.com/live/channels" },
      hulu: { channelSelector: "Fox Business", url: "https://www.hulu.com/live" },
      site: { url: "https://www.foxbusiness.com/video/5640669329001" },
      spectrum: { channelSelector: "Fox Business Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Fox Business", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Fox Business", url: "https://tv.youtube.com/live" },
    },
  },

  fnc: {
    name: "Fox News",
    tags: ["News"],
    stationId: "60179",
    services: {
      cox: { channelSelector: "Fox News", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Fox News Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "FOXNEWS", url: "https://tv.verizon.com/watch/guide/" },
      foxone: { channelSelector: "FNC", url: "https://www.fox.com/live/channels" },
      hulu: { channelSelector: "Fox News", url: "https://www.hulu.com/live" },
      site: { url: "https://www.foxnews.com/video/5614615980001" },
      sling: { channelSelector: "Fox News", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Fox News Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Fox News", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Fox News", url: "https://tv.youtube.com/live" },
    },
  },

  food: {
    name: "Food Network",
    tags: ["Lifestyle"],
    pacificStationId: "82119",
    stationId: "50747",
    services: {
      cox: { channelSelector: "Food Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Food Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "FOOD", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Food Network", url: "https://www.hulu.com/live" },
      site: { channelSelector: "Food Network", url: "https://play.discovery.com/schedule" },
      sling: { channelSelector: "Food Network", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Food Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Food Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Food Network", url: "https://tv.youtube.com/live" },
    },
  },

  fox: {
    name: "Fox",
    tags: ["Local"],
    services: {
      cox: { channelSelector: "Fox", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "FOX", url: "https://stream.directv.com" },
      fios: { channelSelector: "FOX", url: "https://tv.verizon.com/watch/guide/" },
      foxone: { channelSelector: "FOXD2C", url: "https://www.fox.com/live/channels" },
      hulu: { channelSelector: "Fox", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "FOX", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "FOX", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Fox", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "FOX", url: "https://tv.youtube.com/live" },
    },
  },

  foxdeportes: {
    name: "Fox Deportes",
    tags: ["Sports"],
    stationId: "72189",
    services: {
      cox: { channelSelector: "Fox Deportes", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "FxDeporte", url: "https://tv.verizon.com/watch/guide/" },
      foxone: { channelSelector: "FOXD", url: "https://www.fox.com/live/channels" },
      site: { url: "https://www.foxsports.com/live/foxdep" },
      spectrum: { channelSelector: "FOX Deportes", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Fox Deportes", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Fox Deportes", url: "https://tv.youtube.com/live" },
    },
  },

  foxsoccerplus: {
    name: "Fox Soccer Plus",
    tags: ["Sports"],
    stationId: "66879",
    services: {
      fios: { channelSelector: "FoxSoc+", url: "https://tv.verizon.com/watch/guide/" },
      site: { url: "https://www.foxsports.com/live/fsp" },
      yttv: { channelSelector: "FOX Soccer Plus", url: "https://tv.youtube.com/live" },
    },
  },

  france24: {
    name: "France 24",
    tags: ["News"],
    stationId: "60961",
    services: {
      site: { url: "https://www.france24.com/en/live" },
      sling: { channelSelector: "France 24 (English)", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  france24fr: {
    name: "France 24 (French)",
    tags: ["News"],
    stationId: "58685",
    services: {
      site: { url: "https://www.france24.com/fr/direct" },
      sling: { channelSelector: "France 24", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  freeform: {
    name: "Freeform",
    tags: ["Entertainment"],
    stationId: "59615",
    services: {
      cox: { channelSelector: "Freeform", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Freeform HD", url: "https://stream.directv.com" },
      fios: { channelSelector: "Freeform", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Freeform", url: "https://www.hulu.com/live" },
      site: { url: "https://www.freeform.com/watch-live/885c669e-fa9a-4039-b42e-6c85c90cc86d" },
      spectrum: { channelSelector: "Freeform", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Freeform", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Freeform", url: "https://tv.youtube.com/live" },
    },
  },

  freeformp: {
    name: "Freeform (Pacific)",
    tags: ["Entertainment"],
    stationId: "63324",
    services: {
      site: { url: "https://www.freeform.com/watch-live/3507c750-e86a-4c0f-8ff4-dd23c4859009" },
    },
  },

  fs1: {
    name: "FS1",
    tags: ["Sports"],
    stationId: "82547",
    services: {
      cox: { channelSelector: "FOX Sports 1", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "FOX Sports 1", url: "https://stream.directv.com" },
      fios: { channelSelector: "FS1", url: "https://tv.verizon.com/watch/guide/" },
      foxone: { channelSelector: "FS1", url: "https://www.fox.com/live/channels" },
      hulu: { channelSelector: "FS1", url: "https://www.hulu.com/live" },
      site: { url: "https://www.foxsports.com/live/fs1" },
      sling: { channelSelector: "FOX Sports 1", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "FS1", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "FOX Sports 1", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "FS1", url: "https://tv.youtube.com/live" },
    },
  },

  fs2: {
    name: "FS2",
    tags: ["Sports"],
    stationId: "59305",
    services: {
      cox: { channelSelector: "FOX Sports 2", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "FOX Sports 2", url: "https://stream.directv.com" },
      fios: { channelSelector: "FoxSport2", url: "https://tv.verizon.com/watch/guide/" },
      foxone: { channelSelector: "FS2", url: "https://www.fox.com/live/channels" },
      hulu: { channelSelector: "FS2", url: "https://www.hulu.com/live" },
      site: { url: "https://www.foxsports.com/live/fs2" },
      spectrum: { channelSelector: "Fox Sports 2", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "FOX Sports 2", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "FS2", url: "https://tv.youtube.com/live" },
    },
  },

  fx: {
    name: "FX",
    tags: ["Entertainment"],
    stationId: "58574",
    services: {
      cox: { channelSelector: "FX", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "FX", url: "https://stream.directv.com" },
      fios: { channelSelector: "FX", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "FX", url: "https://www.hulu.com/live" },
      site: { url: "https://abc.com/watch-live/93256af4-5e80-4558-aa2e-2bdfffa119a0" },
      sling: { channelSelector: "FX", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "FX", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "FX", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "FX", url: "https://tv.youtube.com/live" },
    },
  },

  fxm: {
    name: "FXM",
    tags: ["Movies"],
    pacificStationId: "98488",
    stationId: "70253",
    services: {
      cox: { channelSelector: "FXM", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "FX Movie Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "FXM", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "FXM", url: "https://www.hulu.com/live" },
      site: { url: "https://abc.com/watch-live/d298ab7e-c6b1-4efa-ac6e-a52dceed92ee" },
      spectrum: { channelSelector: "FXM", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "FXM", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "FXM", url: "https://tv.youtube.com/live" },
    },
  },

  fxp: {
    name: "FX (Pacific)",
    tags: ["Entertainment"],
    stationId: "59814",
    services: {
      site: { url: "https://abc.com/watch-live/2cee3401-f63b-42d0-b32e-962fef610b9e" },
    },
  },

  fxx: {
    name: "FXX",
    tags: ["Entertainment"],
    stationId: "66379",
    services: {
      cox: { channelSelector: "FXX", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "FXX", url: "https://stream.directv.com" },
      fios: { channelSelector: "FXX", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "FXX", url: "https://www.hulu.com/live" },
      site: { url: "https://abc.com/watch-live/49f4a471-8d36-4728-8457-ea65cbbc84ea" },
      spectrum: { channelSelector: "FXX", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "FXX", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "FXX", url: "https://tv.youtube.com/live" },
    },
  },

  fxxp: {
    name: "FXX (Pacific)",
    tags: ["Entertainment"],
    stationId: "82571",
    services: {
      site: { url: "https://abc.com/watch-live/e4c83395-62ed-4a49-829a-c55ab3c33e7d" },
    },
  },

  fyi: {
    name: "FYI",
    tags: ["Entertainment"],
    pacificStationId: "92372",
    stationId: "58988",
    services: {
      cox: { channelSelector: "FYI", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "FYI", url: "https://stream.directv.com" },
      fios: { channelSelector: "fyi", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "FYI", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "FYI", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "FYI", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  gameshow: {
    name: "Game Show Network",
    tags: ["Entertainment"],
    pacificStationId: "90210",
    stationId: "68827",
    services: {
      cox: { channelSelector: "Game Show Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "GSN HD", url: "https://stream.directv.com" },
      fios: { channelSelector: "GMSHW", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Game Show Network", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "Game Show Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Game Show Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Game Show Network", url: "https://tv.youtube.com/live" },
    },
  },

  golf: {
    name: "Golf",
    tags: ["Sports"],
    stationId: "61854",
    services: {
      cox: { channelSelector: "Golf Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Golf Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "GOLF", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Golf Channel", url: "https://www.hulu.com/live" },
      site: { url: "https://www.golfchannel.com/watch/live" },
      spectrum: { channelSelector: "Golf Channel", url: "https://watch.spectrum.net/guide" },
      usa: { channelSelector: "gc", url: "https://www.usanetwork.com/live" },
      xfinity: { channelSelector: "Golf Channel", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Golf Channel", url: "https://tv.youtube.com/live" },
    },
  },

  hallmark: {
    name: "Hallmark",
    tags: ["Entertainment"],
    pacificStationId: "66415",
    stationId: "66268",
    services: {
      cox: { channelSelector: "Hallmark Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Hallmark Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "HALMRK", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Hallmark Channel", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "Hallmark Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Hallmark Channel", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Hallmark Channel", url: "https://tv.youtube.com/live" },
    },
  },

  hallmarkfamily: {
    name: "Hallmark Family",
    tags: ["Entertainment"],
    stationId: "105723",
    services: {
      cox: { channelSelector: "HFM", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "Hallmark Family", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "Hallmark Family", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "HFM", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Hallmark Family", url: "https://tv.youtube.com/live" },
    },
  },

  hallmarkmystery: {
    name: "Hallmark Mystery",
    tags: ["Entertainment"],
    pacificStationId: "66412",
    stationId: "46710",
    services: {
      cox: { channelSelector: "HMYS", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "Hallmark Mystery", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Hallmark Mystery", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "Hallmark Mystery", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "HMYS", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Hallmark Mystery", url: "https://tv.youtube.com/live" },
    },
  },

  hbo: {
    name: "HBO",
    tags: [ "HBO", "Movies" ],
    stationId: "19548",
    services: {
      cox: { channelSelector: "HBO", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "HBO", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "HBO", url: "https://play.hbomax.com/channels" },
      xfinity: { channelSelector: "HBO", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "HBO East", url: "https://tv.youtube.com/live" },
    },
  },

  hbocomedy: {
    name: "HBO Comedy",
    tags: [ "HBO", "Movies" ],
    stationId: "59839",
    services: {
      cox: { channelSelector: "HBOCH", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "HBOCOM", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "HBO Comedy", url: "https://play.hbomax.com/channels" },
      xfinity: { channelSelector: "HBOCH", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "HBO Comedy East", url: "https://tv.youtube.com/live" },
    },
  },

  hbodrama: {
    name: "HBO Drama",
    tags: [ "HBO", "Movies" ],
    stationId: "59363",
    services: {
      cox: { channelSelector: "HBOSH", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "HBODRMA", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "HBO Drama", url: "https://play.hbomax.com/channels" },
      xfinity: { channelSelector: "HBOSH", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "HBO Drama East", url: "https://tv.youtube.com/live" },
    },
  },

  hbohits: {
    name: "HBO Hits",
    tags: [ "HBO", "Movies" ],
    stationId: "59368",
    services: {
      cox: { channelSelector: "HBO2H", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "HBOHITS", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "HBO Hits", url: "https://play.hbomax.com/channels" },
      xfinity: { channelSelector: "HBO2H", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "HBO Hits East", url: "https://tv.youtube.com/live" },
    },
  },

  hbomovies: {
    name: "HBO Movies",
    tags: [ "HBO", "Movies" ],
    stationId: "59845",
    services: {
      cox: { channelSelector: "HBOZH", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "HBOMOV", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "HBO Movies", url: "https://play.hbomax.com/channels" },
      xfinity: { channelSelector: "HBOZH", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "HBO Movies East", url: "https://tv.youtube.com/live" },
    },
  },

  hgtv: {
    name: "HGTV",
    tags: ["Lifestyle"],
    pacificStationId: "87317",
    stationId: "49788",
    services: {
      cox: { channelSelector: "HGTV", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "HGTV", url: "https://stream.directv.com" },
      fios: { channelSelector: "HGTV", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "HGTV", url: "https://www.hulu.com/live" },
      site: { channelSelector: "HGTV", url: "https://play.discovery.com/schedule" },
      sling: { channelSelector: "HGTV", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "HGTV", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "HGTV", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "HGTV", url: "https://tv.youtube.com/live" },
    },
  },

  history: {
    name: "History",
    tags: ["Documentary"],
    pacificStationId: "88545",
    stationId: "57708",
    services: {
      cox: { channelSelector: "History", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "HISTORY", url: "https://stream.directv.com" },
      fios: { channelSelector: "HIST", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "The HISTORY Channel", url: "https://www.hulu.com/live" },
      site: { url: "https://play.history.com/live" },
      sling: { channelSelector: "History", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "History", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "History", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  hln: {
    name: "HLN",
    tags: ["News"],
    stationId: "64549",
    services: {
      cox: { channelSelector: "HLN", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "HLN", url: "https://stream.directv.com" },
      fios: { channelSelector: "HLN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "HLN", url: "https://www.hulu.com/live" },
      site: { url: "https://www.cnn.com/videos/hln" },
      sling: { channelSelector: "HLN", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "HLN", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "HLN", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "HLN", url: "https://tv.youtube.com/live" },
    },
  },

  id: {
    name: "Investigation Discovery",
    tags: ["Documentary"],
    pacificStationId: "80309",
    stationId: "65342",
    services: {
      cox: { channelSelector: "Investigation Discovery", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Investigation Discovery", url: "https://stream.directv.com" },
      fios: { channelSelector: "ID", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Investigation Discovery", url: "https://www.hulu.com/live" },
      site: { channelSelector: "ID", url: "https://play.discovery.com/schedule" },
      sling: { channelSelector: "Investigation Discovery", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Investigation Discovery", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Investigation Discovery", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "ID", url: "https://tv.youtube.com/live" },
    },
  },

  ifc: {
    name: "IFC",
    tags: [ "Entertainment", "Movies" ],
    pacificStationId: "109735",
    stationId: "59444",
    services: {
      cox: { channelSelector: "IFC", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "IFC", url: "https://stream.directv.com" },
      fios: { channelSelector: "IFC", url: "https://tv.verizon.com/watch/guide/" },
      sling: { channelSelector: "IFC", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "IFC", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "IFC", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "IFC", url: "https://tv.youtube.com/live" },
    },
  },

  indieplex: {
    name: "IndiePlex",
    tags: [ "Movies", "Starz" ],
    stationId: "65795",
    services: {
      fios: { channelSelector: "IndiePlex", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "IndiePlex (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "IndiePlex", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "IndiePlex", url: "https://watch.spectrum.net/guide" },
    },
  },

  indieplexp: {
    name: "IndiePlex (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "65796",
    services: {
      hulu: { channelSelector: "IndiePlex (West)", url: "https://www.hulu.com/live" },
    },
  },

  lifetime: {
    name: "Lifetime",
    tags: ["Entertainment"],
    pacificStationId: "60250",
    stationId: "60150",
    services: {
      cox: { channelSelector: "Lifetime", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Lifetime", url: "https://stream.directv.com" },
      fios: { channelSelector: "Lifetm", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Lifetime", url: "https://www.hulu.com/live" },
      site: { url: "https://play.mylifetime.com/live" },
      sling: { channelSelector: "Lifetime", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Lifetime", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Lifetime", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  lmn: {
    name: "Lifetime Movie Network",
    tags: [ "Entertainment", "Movies" ],
    pacificStationId: "92373",
    stationId: "55887",
    services: {
      cox: { channelSelector: "Lifetime Movies", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Lifetime Movie Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "LMN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "LMN", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "LMN", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Lifetime Movies", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  magnolia: {
    name: "Magnolia Network",
    tags: ["Lifestyle"],
    pacificStationId: "122081",
    stationId: "67375",
    services: {
      cox: { channelSelector: "Magnolia Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Magnolia Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "Magnolia Network", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Magnolia Network", url: "https://www.hulu.com/live" },
      site: { channelSelector: "Magnolia", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "Magnolia Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Magnolia Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Magnolia Network", url: "https://tv.youtube.com/live" },
    },
  },

  mgmplus: {
    name: "MGM+",
    tags: ["Movies"],
    pacificStationId: "95927",
    stationId: "65687",
    services: {
      cox: { channelSelector: "MGM+", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "MGM+", url: "https://stream.directv.com" },
      fios: { channelSelector: "MGM+", url: "https://tv.verizon.com/watch/guide/" },
      xfinity: { channelSelector: "MGM+", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  mlb: {
    name: "MLB Network",
    tags: ["Sports"],
    stationId: "62081",
    services: {
      cox: { channelSelector: "MLB Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "MLB Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "MLBN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "MLB Network", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "MLB Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "MLB Network", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  movieplex: {
    name: "MoviePlex",
    tags: [ "Movies", "Starz" ],
    stationId: "83075",
    services: {
      hulu: { channelSelector: "MoviePlex (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "MoviePlex", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Movieplex", url: "https://watch.spectrum.net/guide" },
    },
  },

  movieplexp: {
    name: "MoviePlex (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "105963",
    services: {
      hulu: { channelSelector: "MoviePlex (West)", url: "https://www.hulu.com/live" },
    },
  },

  msg: {
    name: "MSG",
    tags: ["Sports"],
    stationId: "35402",
    services: {
      directv: { channelSelector: "MSG", url: "https://stream.directv.com" },
      fios: { channelSelector: "MSG", url: "https://tv.verizon.com/watch/guide/" },
    },
  },

  msgsn: {
    name: "MSG Sportsnet",
    tags: ["Sports"],
    stationId: "35383",
    services: {
      directv: { channelSelector: "MSG Sportsnet HD 635", url: "https://stream.directv.com" },
      fios: { channelSelector: "MSG Plus", url: "https://tv.verizon.com/watch/guide/" },
    },
  },

  msnow: {
    name: "MS NOW",
    tags: ["News"],
    stationId: "64241",
    services: {
      cox: { channelSelector: "MS NOW", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "MS Now", url: "https://stream.directv.com" },
      fios: { channelSelector: "MS NOW", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "MS NOW", url: "https://www.hulu.com/live" },
      site: { url: "https://www.ms.now/live" },
      sling: { channelSelector: "MS NOW", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "MS NOW", url: "https://watch.spectrum.net/guide" },
      usa: { channelSelector: "image-23", url: "https://www.usanetwork.com/live" },
      xfinity: { channelSelector: "MS NOW", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "MS NOW", url: "https://tv.youtube.com/live" },
    },
  },

  mtv: {
    name: "MTV",
    tags: ["Entertainment"],
    pacificStationId: "64630",
    stationId: "60964",
    services: {
      cox: { channelSelector: "MTV", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "MTV", url: "https://stream.directv.com" },
      fios: { channelSelector: "MTV", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "MTV", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "MTV", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "MTV", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "MTV", url: "https://tv.youtube.com/live" },
    },
  },

  mtv2: {
    name: "MTV2",
    tags: ["Entertainment"],
    pacificStationId: "75506",
    stationId: "75077",
    services: {
      cox: { channelSelector: "MTV2", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "MTV2", url: "https://stream.directv.com" },
      fios: { channelSelector: "MTV2", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "MTV2", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "MTV2", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  mtvclassic: {
    name: "MTV Classic",
    tags: ["Entertainment"],
    stationId: "92240",
    services: {
      cox: { channelSelector: "MTV Classic", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "MTV Classic", url: "https://stream.directv.com" },
      fios: { channelSelector: "MTVClassic", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "MTV Classic", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "MTV Classic", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  natgeo: {
    name: "National Geographic",
    tags: ["Documentary"],
    stationId: "49438",
    services: {
      cox: { channelSelector: "Nat Geo", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "National Geographic Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "NG", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "National Geographic", url: "https://www.hulu.com/live" },
      site: { url: "https://www.nationalgeographic.com/tv/watch-live/0826a9a3-3384-4bb5-8841-91f01cb0e3a7" },
      sling: { channelSelector: "National Geographic", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "National Geographic", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Nat Geo", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Nat Geo", url: "https://tv.youtube.com/live" },
    },
  },

  natgeop: {
    name: "National Geographic (Pacific)",
    tags: ["Documentary"],
    stationId: "71601",
    services: {
      site: { url: "https://www.nationalgeographic.com/tv/watch-live/91456580-f32f-417c-8e1a-9f82640832a7" },
    },
  },

  natgeowild: {
    name: "Nat Geo Wild",
    tags: ["Documentary"],
    stationId: "67331",
    services: {
      cox: { channelSelector: "National Geographic WILD", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Nat Geo WILD", url: "https://stream.directv.com" },
      fios: { channelSelector: "NG Wild", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Nat Geo WILD", url: "https://www.hulu.com/live" },
      site: { url: "https://www.nationalgeographic.com/tv/watch-live/239b9590-583f-4955-a499-22e9eefff9cf" },
      spectrum: { channelSelector: "NatGeo Wild", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "National Geographic WILD", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Nat Geo WILD", url: "https://tv.youtube.com/live" },
    },
  },

  nba: {
    name: "NBA TV",
    tags: ["Sports"],
    stationId: "45526",
    services: {
      cox: { channelSelector: "NBA TV", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "NBA TV", url: "https://stream.directv.com" },
      fios: { channelSelector: "NBA TV", url: "https://tv.verizon.com/watch/guide/" },
      site: { url: "https://www.nba.com/watch/nba-tv" },
      spectrum: { channelSelector: "NBA TV", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "NBA TV", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "NBA TV", url: "https://tv.youtube.com/live" },
    },
  },

  nbc: {
    name: "NBC",
    tags: ["Local"],
    services: {
      cox: { channelSelector: "NBC", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "NBC", url: "https://stream.directv.com" },
      fios: { channelSelector: "NBC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "NBC", url: "https://www.hulu.com/live" },
      site: { url: "https://www.nbc.com/live?brand=nbc&callsign=nbc" },
      sling: { channelSelector: "NBC", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "NBC", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "NBC", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "NBC", url: "https://tv.youtube.com/live" },
    },
  },

  nbcnews: {
    name: "NBC News Now",
    tags: ["News"],
    stationId: "114174",
    services: {
      cox: { channelSelector: "NBC News NOW", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "NBC News Now", url: "https://stream.directv.com" },
      hulu: { channelSelector: "NBC News NOW", url: "https://www.hulu.com/live" },
      site: { url: "https://www.nbc.com/live?brand=nbc-news&callsign=nbcnews" },
      sling: { channelSelector: "NBC News Now", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      xfinity: { channelSelector: "NBC News NOW", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "NBC News NOW", url: "https://tv.youtube.com/live" },
    },
  },

  nbcsbayarea: {
    name: "NBC Sports Bay Area",
    tags: ["Sports"],
    stationId: "63138",
    services: {
      site: { url: "https://www.nbc.com/live?brand=rsn-bay-area&callsign=nbcsbayarea" },
    },
  },

  nbcsboston: {
    name: "NBC Sports Boston",
    tags: ["Sports"],
    stationId: "49198",
    services: {
      site: { url: "https://www.nbc.com/live?brand=rsn-boston&callsign=nbcsboston" },
    },
  },

  nbcscalifornia: {
    name: "NBC Sports California",
    tags: ["Sports"],
    stationId: "45540",
    services: {
      site: { url: "https://www.nbc.com/live?brand=rsn-california&callsign=nbcscalifornia" },
    },
  },

  nbcsn: {
    name: "NBC Sports Network",
    tags: ["Sports"],
    stationId: "194412",
    services: {
      yttv: { channelSelector: "NBC Sports Network", url: "https://tv.youtube.com/live" },
    },
  },

  nbcsphiladelphia: {
    name: "NBC Sports Philadelphia",
    tags: ["Sports"],
    stationId: "32571",
    services: {
      site: { url: "https://www.nbc.com/live?brand=rsn-philadelphia&callsign=nbcsphiladelphia" },
    },
  },

  necn: {
    name: "NECN",
    tags: ["News"],
    stationId: "66278",
    services: {
      site: { url: "https://www.nbc.com/live?brand=necn&callsign=necn" },
    },
  },

  nfl: {
    name: "NFL Network",
    tags: ["Sports"],
    stationId: "45399",
    services: {
      cox: { channelSelector: "NFL Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "NFL Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "NFLNET", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "NFL Network", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "NFL Network", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "NFL Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "NFL Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "NFL Network", url: "https://tv.youtube.com/live" },
    },
  },

  nhl: {
    name: "NHL Network",
    tags: ["Sports"],
    stationId: "58690",
    services: {
      cox: { channelSelector: "NHL Network", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "NHL Network HD", url: "https://stream.directv.com" },
      fios: { channelSelector: "NHL Net", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "NHL Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "NHL Network", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  own: {
    name: "OWN",
    tags: ["Lifestyle"],
    stationId: "70388",
    services: {
      cox: { channelSelector: "OWN", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "OWN", url: "https://stream.directv.com" },
      fios: { channelSelector: "OWN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Oprah Winfrey Network", url: "https://www.hulu.com/live" },
      site: { channelSelector: "OWN", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "OWN", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "OWN", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "OWN", url: "https://tv.youtube.com/live" },
    },
  },

  oxygen: {
    name: "Oxygen",
    tags: ["Entertainment"],
    stationId: "70522",
    services: {
      cox: { channelSelector: "Oxygen True Crime", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Oxygen True Crime", url: "https://stream.directv.com" },
      fios: { channelSelector: "OXYGEN", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Oxygen True Crime", url: "https://www.hulu.com/live" },
      site: { channelSelector: "Oxygen_East", url: "https://www.usanetwork.com/live" },
      spectrum: { channelSelector: "Oxygen", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Oxygen True Crime", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Oxygen True Crime", url: "https://tv.youtube.com/live" },
    },
  },

  oxygenp: {
    name: "Oxygen (Pacific)",
    tags: ["Entertainment"],
    stationId: "74032",
    services: {
      site: { channelSelector: "Oxygen_West", url: "https://www.usanetwork.com/live" },
    },
  },

  paramount: {
    name: "Paramount Network",
    tags: ["Entertainment"],
    stationId: "59186",
    services: {
      cox: { channelSelector: "Paramount Network", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "PARAMNT", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Paramount Network", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "Paramount Network", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Paramount Network", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Paramount", url: "https://tv.youtube.com/live" },
    },
  },

  paramountp: {
    name: "Paramount (Pacific)",
    tags: ["Entertainment"],
    stationId: "64593",
    services: {
      yttv: { channelSelector: "Paramount Network", url: "https://tv.youtube.com/live" },
    },
  },

  pbs: {
    name: "PBS",
    tags: ["Local"],
    services: {
      cox: { channelSelector: "PBS", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "PBS", url: "https://stream.directv.com" },
      fios: { channelSelector: "PBS", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "PBS", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "PBS", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "PBS", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "PBS", url: "https://tv.youtube.com/live" },
    },
  },

  pbschicago: {
    name: "PBS Chicago (WTTW)",
    tags: ["Local"],
    stationId: "30415",
    services: {
      hulu: { channelSelector: "PBS", url: "https://www.hulu.com/live" },
      site: { url: "https://www.wttw.com/wttw-live-stream" },
    },
  },

  pbslakeshore: {
    name: "PBS Lakeshore (WYIN)",
    tags: ["Local"],
    stationId: "49237",
    services: {
      hulu: { channelSelector: "Lakeshore PBS", url: "https://www.hulu.com/live" },
      site: { url: "https://video.lakeshorepbs.org/livestream" },
    },
  },

  retroplex: {
    name: "RetroPlex",
    tags: [ "Movies", "Starz" ],
    stationId: "65791",
    services: {
      fios: { channelSelector: "RetroPlex", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "RetroPlex (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "RetroPlex", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "RetroPlex", url: "https://watch.spectrum.net/guide" },
    },
  },

  retroplexp: {
    name: "RetroPlex (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "65793",
    services: {
      hulu: { channelSelector: "RetroPlex (West)", url: "https://www.hulu.com/live" },
    },
  },

  science: {
    name: "Science",
    tags: ["Documentary"],
    stationId: "57390",
    services: {
      cox: { channelSelector: "Science Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Science", url: "https://stream.directv.com" },
      fios: { channelSelector: "SCI", url: "https://tv.verizon.com/watch/guide/" },
      site: { channelSelector: "SCI", url: "https://play.discovery.com/schedule" },
      spectrum: { channelSelector: "Science", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Science Channel", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  showtime: {
    name: "Showtime",
    tags: [ "Movies", "Showtime" ],
    stationId: "91620",
    services: {
      cox: { channelSelector: "PSHOh", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "Paramount+ SHOWTIME", url: "https://tv.verizon.com/watch/guide/" },
      paramountplus: { url: "https://www.paramountplus.com/live-tv/stream/showtime-east" },
      xfinity: { channelSelector: "PSHOh", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Showtime East", url: "https://tv.youtube.com/live" },
    },
  },

  showtimep: {
    name: "Showtime (Pacific)",
    tags: [ "Movies", "Showtime" ],
    stationId: "91621",
    services: {
      fios: { channelSelector: "Paramount+ with Showtime (West)", url: "https://tv.verizon.com/watch/guide/" },
      paramountplus: { url: "https://www.paramountplus.com/live-tv/stream/showtime-west" },
    },
  },

  smithsonian: {
    name: "Smithsonian Channel",
    tags: ["Documentary"],
    pacificStationId: "82695",
    stationId: "58532",
    services: {
      cox: { channelSelector: "Smithsonian", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Smithsonian Channel HD", url: "https://stream.directv.com" },
      fios: { channelSelector: "Smithson", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Smithsonian Channel", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "Smithsonian Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Smithsonian", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Smithsonian Channel", url: "https://tv.youtube.com/live" },
    },
  },

  sny: {
    name: "SportsNet New York",
    tags: ["Sports"],
    stationId: "50038",
    services: {
      directv: { channelSelector: "SportsNet New York HD 639", url: "https://stream.directv.com" },
      fios: { channelSelector: "SNY", url: "https://tv.verizon.com/watch/guide/" },
    },
  },

  starz: {
    name: "Starz",
    tags: [ "Movies", "Starz" ],
    stationId: "34941",
    services: {
      cox: { channelSelector: "STARZ", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "STARZ", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ (East)", url: "https://www.hulu.com/live" },
      site: { url: "https://www.starz.com/us/en/play/2" },
      sling: { channelSelector: "STARZ", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      xfinity: { channelSelector: "STARZ", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  starzcinema: {
    name: "Starz Cinema",
    tags: [ "Movies", "Starz" ],
    stationId: "67236",
    services: {
      fios: { channelSelector: "STRZCI", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Cinema (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Cinema", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzcinemap: {
    name: "Starz Cinema (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "67365",
    services: {
      hulu: { channelSelector: "STARZ Cinema (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzcomedy: {
    name: "Starz Comedy",
    tags: [ "Movies", "Starz" ],
    stationId: "57569",
    services: {
      fios: { channelSelector: "STRZCO", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Comedy (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Comedy", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzcomedyp: {
    name: "Starz Comedy (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "57575",
    services: {
      hulu: { channelSelector: "STARZ Comedy (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzedge: {
    name: "Starz Edge",
    tags: [ "Movies", "Starz" ],
    stationId: "57573",
    services: {
      fios: { channelSelector: "STRZEG", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Edge (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Edge", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzedgep: {
    name: "Starz Edge (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "57578",
    services: {
      hulu: { channelSelector: "STARZ Edge (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzencore: {
    name: "Starz Encore",
    tags: [ "Movies", "Starz" ],
    stationId: "36225",
    services: {
      cox: { channelSelector: "STZEH", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "STZENC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      xfinity: { channelSelector: "STZEH", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  starzencoreaction: {
    name: "Starz Encore Action",
    tags: [ "Movies", "Starz" ],
    stationId: "72015",
    services: {
      cox: { channelSelector: "STZAH", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "STZEAC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Action (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore Action", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      xfinity: { channelSelector: "STZAH", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  starzencoreactionp: {
    name: "Starz Encore Action (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "103833",
    services: {
      hulu: { channelSelector: "STARZ Encore Action (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzencoreblack: {
    name: "Starz Encore Black",
    tags: [ "Movies", "Starz" ],
    stationId: "72014",
    services: {
      cox: { channelSelector: "STZBH", url: "https://watchtv.cox.com/listings" },
      fios: { channelSelector: "STZEBK", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Black (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore Black", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      xfinity: { channelSelector: "STZBH", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  starzencoreblackp: {
    name: "Starz Encore Black (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "103834",
    services: {
      hulu: { channelSelector: "STARZ Encore Black (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzencoreclassic: {
    name: "Starz Encore Classic",
    tags: [ "Movies", "Starz" ],
    stationId: "83404",
    services: {
      fios: { channelSelector: "STZECL", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Classic (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore Classic", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzencoreclassicp: {
    name: "Starz Encore Classic (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "97233",
    services: {
      hulu: { channelSelector: "STARZ Encore Classic (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzencoreespanol: {
    name: "Starz Encore Español",
    tags: [ "Movies", "Starz" ],
    stationId: "72016",
    services: {
      fios: { channelSelector: "STZESP", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Español (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore Español", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzencoreespanolp: {
    name: "Starz Encore Español (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "104730",
    services: {
      hulu: { channelSelector: "STARZ Encore Español (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzencorefamily: {
    name: "Starz Encore Family",
    tags: [ "Kids", "Movies", "Starz" ],
    stationId: "14886",
    services: {
      fios: { channelSelector: "STZEFM", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Family (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore Family", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzencorefamilyp: {
    name: "Starz Encore Family (Pacific)",
    tags: [ "Kids", "Movies", "Starz" ],
    stationId: "103829",
    services: {
      hulu: { channelSelector: "STARZ Encore Family (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzencorep: {
    name: "Starz Encore (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "67237",
    services: {
      fios: { channelSelector: "STZENw", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore (West)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore West", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzencoresuspense: {
    name: "Starz Encore Suspense",
    tags: [ "Movies", "Starz" ],
    stationId: "83076",
    services: {
      fios: { channelSelector: "STZESU", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Suspense (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore Suspense", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzencoresuspensep: {
    name: "Starz Encore Suspense (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "103836",
    services: {
      hulu: { channelSelector: "STARZ Encore Suspense (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzencorewesterns: {
    name: "Starz Encore Westerns",
    tags: [ "Movies", "Starz" ],
    stationId: "14765",
    services: {
      fios: { channelSelector: "STZEWS", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Westerns (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Encore Westerns", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzencorewesternsp: {
    name: "Starz Encore Westerns (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "103856",
    services: {
      fios: { channelSelector: "STZEWw", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Encore Westerns (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzinblack: {
    name: "Starz in Black",
    tags: [ "Movies", "Starz" ],
    stationId: "67235",
    services: {
      fios: { channelSelector: "STRZBL", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ in Black (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz in Black", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzinblackp: {
    name: "Starz in Black (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "67367",
    services: {
      hulu: { channelSelector: "STARZ in Black (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzkids: {
    name: "Starz Kids",
    tags: [ "Kids", "Starz" ],
    stationId: "57581",
    services: {
      fios: { channelSelector: "STRZKF", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ Kids (East)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz Kids", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  starzkidsp: {
    name: "Starz Kids (Pacific)",
    tags: [ "Kids", "Starz" ],
    stationId: "57583",
    services: {
      hulu: { channelSelector: "STARZ Kids (West)", url: "https://www.hulu.com/live" },
    },
  },

  starzp: {
    name: "Starz (Pacific)",
    tags: [ "Movies", "Starz" ],
    stationId: "34949",
    services: {
      fios: { channelSelector: "STARZw", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "STARZ (West)", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "Starz West", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    },
  },

  sundancetv: {
    name: "SundanceTV",
    tags: ["Movies"],
    pacificStationId: "78806",
    stationId: "71280",
    services: {
      cox: { channelSelector: "SundanceTV", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Sundance TV", url: "https://stream.directv.com" },
      fios: { channelSelector: "SUND", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "SundanceTV", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "SundanceTV", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "SundanceTV", url: "https://tv.youtube.com/live" },
    },
  },

  syfy: {
    name: "Syfy",
    tags: ["Entertainment"],
    stationId: "58623",
    services: {
      cox: { channelSelector: "SYFY", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Syfy", url: "https://stream.directv.com" },
      fios: { channelSelector: "Syfy", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "SYFY", url: "https://www.hulu.com/live" },
      site: { channelSelector: "Syfy_East", url: "https://www.usanetwork.com/live" },
      sling: { channelSelector: "SYFY", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Syfy", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "SYFY", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "SYFY", url: "https://tv.youtube.com/live" },
    },
  },

  syfyp: {
    name: "Syfy (Pacific)",
    tags: ["Entertainment"],
    stationId: "65626",
    services: {
      site: { channelSelector: "Syfy_West", url: "https://www.usanetwork.com/live" },
    },
  },

  tbs: {
    name: "TBS",
    tags: ["Entertainment"],
    stationId: "58515",
    services: {
      cox: { channelSelector: "TBS", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "TBS", url: "https://stream.directv.com" },
      fios: { channelSelector: "TBS", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "TBS (East)", url: "https://www.hulu.com/live" },
      site: { url: "https://www.tbs.com/watchtbs/east" },
      sling: { channelSelector: "TBS", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "TBS", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "TBS", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "TBS", url: "https://tv.youtube.com/live" },
    },
  },

  tbsp: {
    name: "TBS (Pacific)",
    tags: ["Entertainment"],
    stationId: "67890",
    services: {
      hulu: { channelSelector: "TBS (West)", url: "https://www.hulu.com/live" },
      site: { url: "https://www.tbs.com/watchtbs/west" },
    },
  },

  tcm: {
    name: "TCM",
    tags: ["Movies"],
    stationId: "64312",
    services: {
      cox: { channelSelector: "TCM", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "TCM", url: "https://stream.directv.com" },
      fios: { channelSelector: "TCM", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "TCM (East)", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "TCM", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "TCM", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Turner Classic Movies", url: "https://tv.youtube.com/live" },
    },
  },

  // TCM's Pacific feed reuses the same Gracenote station ID as the East feed - no separate Pacific station ID exists for this network. tvgShift: 3
  // corrects the guide times for the three-hour offset this reuse creates.
  tcmp: {
    name: "TCM (Pacific)",
    tags: ["Movies"],
    stationId: "64312",
    tvgShift: 3,
    services: {
      hulu: { channelSelector: "TCM (West)", url: "https://www.hulu.com/live" },
    },
  },

  tennis: {
    name: "Tennis Channel",
    tags: ["Sports"],
    stationId: "60316",
    services: {
      cox: { channelSelector: "Tennis Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Tennis Channel HD", url: "https://stream.directv.com" },
      fios: { channelSelector: "TENNIS", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "Tennis Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Tennis Channel", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Tennis Channel", url: "https://tv.youtube.com/live" },
    },
  },

  tennis2: {
    name: "Tennis Channel 2",
    tags: ["Sports"],
    stationId: "137752",
    services: {
      cox: { channelSelector: "T2", url: "https://watchtv.cox.com/listings" },
      hulu: { channelSelector: "Tennis Channel 2", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "T2", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      xfinity: { channelSelector: "T2", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "T2", url: "https://tv.youtube.com/live" },
    },
  },

  tlc: {
    name: "TLC",
    tags: ["Lifestyle"],
    pacificStationId: "79911",
    stationId: "57391",
    services: {
      cox: { channelSelector: "TLC", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "TLC", url: "https://stream.directv.com" },
      fios: { channelSelector: "TLC", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "TLC", url: "https://www.hulu.com/live" },
      site: { channelSelector: "TLC", url: "https://play.discovery.com/schedule" },
      sling: { channelSelector: "TLC", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "TLC", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "TLC", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "TLC", url: "https://tv.youtube.com/live" },
    },
  },

  tnt: {
    name: "TNT",
    tags: ["Entertainment"],
    stationId: "42642",
    services: {
      cox: { channelSelector: "TNT", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "TNT", url: "https://stream.directv.com" },
      fios: { channelSelector: "TNT", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "TNT (East)", url: "https://www.hulu.com/live" },
      site: { url: "https://www.tntdrama.com/watchtnt/east" },
      sling: { channelSelector: "TNT", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "TNT", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "TNT", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "TNT", url: "https://tv.youtube.com/live" },
    },
  },

  tntp: {
    name: "TNT (Pacific)",
    tags: ["Entertainment"],
    stationId: "61340",
    services: {
      hulu: { channelSelector: "TNT (West)", url: "https://www.hulu.com/live" },
      site: { url: "https://www.tntdrama.com/watchtnt/west" },
    },
  },

  travel: {
    name: "Travel",
    tags: ["Lifestyle"],
    pacificStationId: "64525",
    stationId: "59303",
    services: {
      cox: { channelSelector: "Travel Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "Travel Channel", url: "https://stream.directv.com" },
      fios: { channelSelector: "TRAVEL", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Travel Channel", url: "https://www.hulu.com/live" },
      site: { channelSelector: "TRVL Channel", url: "https://play.discovery.com/schedule" },
      sling: { channelSelector: "Travel Channel", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Travel Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Travel Channel", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "Travel Channel", url: "https://tv.youtube.com/live" },
    },
  },

  trutv: {
    name: "truTV",
    tags: ["Entertainment"],
    pacificStationId: "65717",
    stationId: "64490",
    services: {
      cox: { channelSelector: "truTV", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "truTV", url: "https://stream.directv.com" },
      fios: { channelSelector: "truTV", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "truTV (East)", url: "https://www.hulu.com/live" },
      site: { url: "https://www.trutv.com/watchtrutv/east" },
      sling: { channelSelector: "truTV", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "truTV", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "truTV", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "truTV", url: "https://tv.youtube.com/live" },
    },
  },

  trutvp: {
    name: "truTV (Pacific)",
    tags: ["Entertainment"],
    stationId: "65717",
    services: {
      hulu: { channelSelector: "truTV (West)", url: "https://www.hulu.com/live" },
    },
  },

  tvland: {
    name: "TV Land",
    tags: ["Entertainment"],
    pacificStationId: "74134",
    stationId: "73541",
    services: {
      cox: { channelSelector: "TV Land", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "TV Land", url: "https://stream.directv.com" },
      fios: { channelSelector: "TVLAND", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "TV Land", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "TV Land", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "TV Land", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "TV Land", url: "https://tv.youtube.com/live" },
    },
  },

  usa: {
    name: "USA Network",
    tags: ["Entertainment"],
    stationId: "58452",
    services: {
      cox: { channelSelector: "USA", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "USA Network", url: "https://stream.directv.com" },
      fios: { channelSelector: "USA", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "USA", url: "https://www.hulu.com/live" },
      site: { channelSelector: "USA_East", url: "https://www.usanetwork.com/live" },
      sling: { channelSelector: "USA", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "USA", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "USA", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "USA", url: "https://tv.youtube.com/live" },
    },
  },

  usap: {
    name: "USA Network (Pacific)",
    tags: ["Entertainment"],
    stationId: "74030",
    services: {
      site: { channelSelector: "USA_West", url: "https://www.usanetwork.com/live" },
    },
  },

  vh1: {
    name: "VH1",
    tags: ["Entertainment"],
    pacificStationId: "64634",
    stationId: "60046",
    services: {
      cox: { channelSelector: "VH1", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "VH1", url: "https://stream.directv.com" },
      fios: { channelSelector: "VH1", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "VH1", url: "https://www.hulu.com/live" },
      site: { url: "https://www.vh1.com/live-tv" },
      spectrum: { channelSelector: "VH1", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "VH1", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "VH1", url: "https://tv.youtube.com/live" },
    },
  },

  vice: {
    name: "Vice",
    tags: ["Entertainment"],
    pacificStationId: "92375",
    stationId: "65732",
    services: {
      cox: { channelSelector: "VICE", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "VICE", url: "https://stream.directv.com" },
      fios: { channelSelector: "VICE", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "Vice", url: "https://www.hulu.com/live" },
      sling: { channelSelector: "VICE", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      spectrum: { channelSelector: "Vice", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "VICE", url: "https://www.xfinity.com/stream/listings" },
    },
  },

  weather: {
    name: "The Weather Channel",
    tags: ["News"],
    stationId: "58812",
    services: {
      cox: { channelSelector: "Weather Channel", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "The Weather Channel HD", url: "https://stream.directv.com" },
      fios: { channelSelector: "Weather", url: "https://tv.verizon.com/watch/guide/" },
      hulu: { channelSelector: "The Weather Channel", url: "https://www.hulu.com/live" },
      spectrum: { channelSelector: "The Weather Channel", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "Weather Channel", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "The Weather Channel", url: "https://tv.youtube.com/live" },
    },
  },

  wetv: {
    name: "WE tv",
    tags: ["Entertainment"],
    pacificStationId: "108192",
    stationId: "59296",
    services: {
      cox: { channelSelector: "WE tv", url: "https://watchtv.cox.com/listings" },
      directv: { channelSelector: "WE TV", url: "https://stream.directv.com" },
      fios: { channelSelector: "WE tv", url: "https://tv.verizon.com/watch/guide/" },
      spectrum: { channelSelector: "WE tv", url: "https://watch.spectrum.net/guide" },
      xfinity: { channelSelector: "WE tv", url: "https://www.xfinity.com/stream/listings" },
      yttv: { channelSelector: "WE tv", url: "https://tv.youtube.com/live" },
    },
  },

  yes: {
    name: "YES Network",
    tags: ["Sports"],
    stationId: "63558",
    services: {
      directv: { channelSelector: "Yes Network HD", url: "https://stream.directv.com" },
      spectrum: { channelSelector: "YES Network", url: "https://watch.spectrum.net/guide" },
    },
  },
};
/* eslint-enable @hjdhjd/blank-line-after-open-brace, @stylistic/comma-dangle, sort-keys */

// Pacific channel auto-generation.

/* A provider's selector names a timezone feed when it ends with the word East or West - "HBO East", "Oxygen_West", "Cartoon Network (East)". The separator before
 * the word and the optional parentheses are the whole shape: providers spell the marker as a trailing word set off by a space or an underscore, sometimes wrapped
 * in parentheses, and never as a bare suffix on the preceding word.
 *
 * Anchoring on that trailing word is what distinguishes a timezone feed from a channel whose name merely contains the letters. "Starz Encore Westerns" is a
 * distinct network carried on Sling, not the West feed of Starz Encore, so it merges into the Pacific definition like any other service; a substring rule drops it
 * and leaves the Pacific channel without its Sling binding. The same holds for "Northwest Sports" and "MidWest Sports" shapes a provider may add later.
 */
const TIMEZONE_SELECTOR_PATTERN = /[ _](?:\((?:East|West)\)|East|West)$/i;

/**
 * Reports whether a provider's channel selector names an East or West timezone feed, which is what keeps such a service out of an auto-generated Pacific
 * definition: the Pacific channel needs the provider's West selector, which only a manual Pacific entry can supply.
 * @param channelSelector - The provider's selector text for one service variant.
 * @returns True when the selector names a timezone feed.
 */
export function isTimezoneSpecificSelector(channelSelector: string): boolean {

  return TIMEZONE_SELECTOR_PATTERN.test(channelSelector);
}

/* PrismCast automatically generates Pacific timezone channel definitions to reduce manual maintenance. Generation runs at module load, producing definitions
 * that are functionally identical to hand-written ones. Generated definitions never override manually-defined ones - if a key already exists in
 * BASE_CHANNEL_DEFINITIONS, the manual definition takes precedence.
 *
 * Step 1 - Generate Pacific ChannelDefinitions from East entries with pacificStationId:
 *
 *   When an East definition has a pacificStationId field and no "{key}p" entry exists in BASE_CHANNEL_DEFINITIONS, a new Pacific ChannelDefinition is created
 *   with the Pacific station ID, " (Pacific)" appended to the name, and an empty services map (to be filled by Step 2).
 *
 *   Example - adding pacificStationId to the East definition:
 *     animal: { name: "Animal Planet", tags: ["Documentary"], pacificStationId: "68785", stationId: "57394", services: { ... } }
 *   Auto-generates:
 *     animalp: { name: "Animal Planet (Pacific)", tags: ["Documentary"], stationId: "68785", services: {} }
 *
 * Step 2 - Merge East services into Pacific definitions:
 *
 *   For every Pacific definition "{key}p" (manual or generated), if a corresponding East definition "{key}" exists, its services are merged into the Pacific
 *   definition. Services are skipped if: (a) they already exist in the Pacific definition, or (b) their channelSelector names a timezone feed (these have
 *   timezone-specific entries and need manual Pacific definitions with the correct West selector). isTimezoneSpecificSelector holds that second rule.
 *
 *   Example - East services merged into auto-generated Pacific:
 *     animal's cox service: { channelSelector: "Animal Planet", url: "https://watchtv.cox.com/listings" }
 *   Merges into animalp as:
 *     animalp's cox service: { channelSelector: "Animal Planet", url: "https://watchtv.cox.com/listings" }
 *
 * Adding a new channel with Pacific support:
 *
 *   1. Look up both East and Pacific HD station IDs in Gracenote (http://localhost:8089/tms/stations/<search>).
 *   2. Add the East definition with both IDs: mychannel: { name: "...", pacificStationId: "PACIFIC_ID", stationId: "EAST_ID", services: { ... } }
 *   3. The system auto-generates mychannelp (Pacific definition) and merges all compatible services.
 *   4. If the Pacific version needs a different URL or channelSelector for specific services, define mychannelp manually with those overrides.
 */
function generatePacificDefinitions(definitions: Record<string, ChannelDefinition>): Record<string, ChannelDefinition> {

  const generated: Record<string, ChannelDefinition> = {};

  // Step 1: Generate Pacific ChannelDefinitions from East entries with pacificStationId.
  for(const [ key, def ] of Object.entries(definitions)) {

    if(!def.pacificStationId) {

      continue;
    }

    const pacificKey = key + "p";

    // Manual Pacific definition takes precedence - don't generate.
    if(pacificKey in definitions) {

      continue;
    }

    generated[pacificKey] = {

      name: def.name + " (Pacific)",
      services: {},
      stationId: def.pacificStationId,
      ...(def.tags ? { tags: def.tags } : {})
    };
  }

  // Merge base and generated for Pacific lookup in Step 2.
  const allDefinitions: Record<string, ChannelDefinition> = { ...definitions, ...generated };

  // Step 2: Merge East services into Pacific definitions (both manual and generated). For manually-defined Pacific entries, we create a copy with a fresh
  // services map to avoid mutating the input definitions.
  for(const [ pacKey, originalPacDef ] of Object.entries(allDefinitions)) {

    // Only process Pacific keys (ending in "p" with a corresponding East key).
    if(!pacKey.endsWith("p")) {

      continue;
    }

    const eastKey = pacKey.slice(0, -1);
    const eastDef = definitions[eastKey];

    if(!eastDef) {

      continue;
    }

    // Create a copy with a fresh services map so we never mutate the input definitions (which are the module-level BASE_CHANNEL_DEFINITIONS).
    const pacDef: ChannelDefinition = { ...originalPacDef, services: { ...originalPacDef.services } };

    // Merge each East service into the Pacific definition, skipping existing and East/West-specific selectors.
    for(const [ slug, variant ] of Object.entries(eastDef.services)) {

      // Don't overwrite existing Pacific services (manual overrides take precedence).
      if(slug in pacDef.services) {

        continue;
      }

      // Skip services whose selector names a timezone feed - these need manual Pacific entries carrying the West selector.
      if(variant.channelSelector && isTimezoneSpecificSelector(variant.channelSelector)) {

        continue;
      }

      // Copy the service variant. We spread to create a new object so the East and Pacific definitions don't share references.
      pacDef.services[slug] = { ...variant };
    }

    generated[pacKey] = pacDef;
  }

  return generated;
}

// Channel definition flattener.

/* The flattener compiles nested ChannelDefinition entries into the flat ChannelMap consumed by the rest of the codebase. For each definition, it produces a
 * canonical flat entry (keyed by the definition key) and variant flat entries (keyed as "{definitionKey}-{serviceSlug}").
 *
 * Canonical resolution:
 * 1. If "site" exists in services, the site service populates the canonical entry. No "{key}-site" variant is emitted.
 * 2. Otherwise, services are sorted alphabetically by key. The first service populates the canonical entry. No variant key is emitted for it.
 * 3. All remaining services produce variant entries keyed as "{key}-{slug}".
 *
 * Canonical entries carry the full identity (name, stationId, pacificStationId, channelNumber, tags, tvgShift) from the ChannelDefinition plus the canonical service's
 * URL and service-specific binding fields. Variant entries carry only service-specific binding fields (url, channelSelector, profile, etc.) plus canonicalKey pointing
 * at the canonical - identity inherits at resolution time from the (possibly user-overridden) canonical.
 *
 * Variants are pure tuning data: how to reach the channel via this service. Identity (channelNumber, hdhrEnabled, tags, etc.) is a user preference for the
 * channel as a whole and is not parameterized per service. ServiceVariant carries only binding fields; identity-shaped fields on variant-shaped JSON can only
 * arise from untyped, pre-validation storage (raw parsed channels.json, hand-edited files) before normalization, not from any TypeScript type that admits
 * them, and the resolver silently drops such fields rather than the type system tolerating them.
 *
 * This shape makes variants first-class deltas against their canonical - the same treatment user-defined variants get in storage - so canonical overrides
 * propagate automatically to every variant without a separate runtime inheritance pass.
 */
function flattenChannelDefinitions(definitions: Record<string, ChannelDefinition>): ChannelMap {

  const channels: ChannelMap = {};

  for(const [ key, def ] of Object.entries(definitions)) {

    const slugs = Object.keys(def.services).sort();
    // Determine the canonical service: "site" wins, otherwise first alphabetically. The undefined branch also serves as the empty-services guard - a
    // ChannelDefinition with no services is skipped entirely.
    const firstSlug = slugs[0];

    if(firstSlug === undefined) {

      continue;
    }

    const canonicalSlug = slugs.includes(SITE_KEY) ? SITE_KEY : firstSlug;
    const canonicalVariant = def.services[canonicalSlug];

    if(canonicalVariant === undefined) {

      continue;
    }

    // Build the canonical entry: identity from the definition plus the canonical service's binding (URL, channelSelector, profile, etc.). pacificStationId is
    // set only on the canonical - it drives Pacific auto-generation and is meaningless on variants.
    channels[key] = buildCanonicalEntry(def, canonicalVariant);

    // Build variant entries for all non-canonical services. Each variant gets canonicalKey set to the definition key so that buildServiceGroups can group
    // channels by a single mechanism (scanning canonicalKey) regardless of whether the channel is predefined or user-defined. Identity inheritance happens at
    // resolution time from the canonical - variants only carry binding (tuning) data here.
    for(const slug of slugs) {

      if(slug === canonicalSlug) {

        continue;
      }

      const variantKey = key + "-" + slug;
      const variant = def.services[slug];

      if(variant === undefined) {

        continue;
      }

      channels[variantKey] = buildVariantEntry(variant, key);
    }
  }

  return channels;
}

/**
 * Builds the canonical entry for a channel definition: identity fields (from the definition) plus the canonical service's binding (URL, channelSelector,
 * profile, etc.). The canonical is the entry where identity lives; variants inherit from it at resolution time.
 * @param def - The parent ChannelDefinition with identity fields.
 * @param variant - The canonical ServiceVariant with service-binding fields and URL.
 * @returns The canonical flat entry.
 */
function buildCanonicalEntry(def: ChannelDefinition, variant: ServiceVariant): CanonicalChannel {

  const entry: CanonicalChannel = {

    name: def.name,
    url: variant.url
  };

  if(def.stationId) {

    entry.stationId = def.stationId;
  }

  if(def.pacificStationId) {

    entry.pacificStationId = def.pacificStationId;
  }

  // channelNumber comes from the ChannelDefinition (the canonical's user preference for lineup position). It is not per-service - ServiceVariant carries no
  // channelNumber field because the channel's lineup position is the channel's, not the service's.
  if(def.channelNumber !== undefined) {

    entry.channelNumber = def.channelNumber;
  }

  if(def.tags) {

    entry.tags = def.tags.slice();
  }

  if(def.tvgShift !== undefined) {

    entry.tvgShift = def.tvgShift;
  }

  applyServiceBinding(entry, variant);

  return entry;
}

/**
 * Builds a variant entry: service-binding fields only, plus a canonicalKey reference to the parent canonical. Identity fields (name, stationId, channelNumber,
 * hdhrEnabled, tags, tvgShift, etc.) are intentionally absent and inherit from the canonical at resolution time. Variants are pure tuning data; identity is a
 * user preference for the channel as a whole and lives only on the canonical entry.
 * @param variant - The ServiceVariant with service-binding fields.
 * @param canonicalKey - The parent definition key.
 * @returns A variant entry typed as VariantChannel.
 */
function buildVariantEntry(variant: ServiceVariant, canonicalKey: string): VariantChannel {

  const entry: VariantChannel = { canonicalKey, url: variant.url };

  applyServiceBinding(entry, variant);

  return entry;
}

/**
 * Copies service-binding fields from a ServiceVariant onto a CanonicalChannel or VariantChannel entry. The set of fields is CHANNEL_BINDING_KEYS minus "url"
 * (which is handled directly by callers because it is required and treated specially). Both entry shapes extend ChannelServiceBinding so each binding key is
 * a valid optional property on the entry.
 * @param entry - The target entry (canonical or variant).
 * @param variant - The ServiceVariant source.
 */
function applyServiceBinding(entry: CanonicalChannel | VariantChannel, variant: ServiceVariant): void {

  for(const field of CHANNEL_BINDING_KEYS) {

    // url is handled directly by the caller (required field, set during entry construction).
    if(field === "url") {

      continue;
    }

    const value = variant[field];

    if(value === undefined) {

      continue;
    }

    (entry as unknown as Record<string, unknown>)[field] = value;
  }
}

// Compile the nested definitions into flat output.
// Pacific-generated entries take precedence over base entries because Step 2 of Pacific generation produces enhanced copies of manual Pacific definitions
// (e.g., cartoonp with merged East services). Base entries for non-Pacific keys are unaffected since they don't appear in the generated map.
const allDefinitions = { ...BASE_CHANNEL_DEFINITIONS, ...generatePacificDefinitions(BASE_CHANNEL_DEFINITIONS) };
const CHANNELS = flattenChannelDefinitions(allDefinitions);

export { CHANNELS, CHANNELS as PREDEFINED_CHANNELS };

// Each canonical's catalog variants, the keys of the catalog entries naming it as their canonicalKey, built once with the catalog.
const CATALOG_VARIANT_KEYS = new Map<string, string[]>();

for(const [ key, channel ] of Object.entries(CHANNELS)) {

  if(channel.canonicalKey === undefined) {

    continue;
  }

  const keys = CATALOG_VARIANT_KEYS.get(channel.canonicalKey);

  if(keys) {

    keys.push(key);
  } else {

    CATALOG_VARIANT_KEYS.set(channel.canonicalKey, [key]);
  }
}

/**
 * Gets the catalog's variants of a channel, the one statement of which catalog entries are a canonical's variants. A stored entry can redirect a catalog variant to
 * another channel, so a reader of a channel's variants in a stored map reads each key's stored canonicalKey beside this.
 * @param canonicalKey - The canonical channel key.
 * @returns The keys of the catalog entries naming the channel as their canonicalKey, in catalog order, or none for a key the catalog holds no variant of.
 */
export function getCatalogVariantKeys(canonicalKey: string): readonly string[] {

  return CATALOG_VARIANT_KEYS.get(canonicalKey) ?? [];
}

// The channels whose catalog definition has a site entry, which the flattener makes their canonical.
const SITE_CANONICAL_KEYS: ReadonlySet<string> = new Set(Object.entries(allDefinitions)
  .filter(([ , definition ]) => Object.hasOwn(definition.services, SITE_KEY)).map(([key]) => key));

/**
 * Reports whether a channel's catalog definition has a site entry, the channel's own website.
 * @param canonicalKey - The canonical channel key.
 * @returns True when the catalog's canonical entry for this key is the channel's own site.
 */
export function hasSiteEntry(canonicalKey: string): boolean {

  return SITE_CANONICAL_KEYS.has(canonicalKey);
}
