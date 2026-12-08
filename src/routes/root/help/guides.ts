/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * guides.ts: Help's Guides section: how to do each thing, in its groups of channels, services and logins, sites PrismCast does not know, and quality and upkeep.
 */

import { escapeHtml, html } from "../../../utils/index.ts";
import { steps, table } from "./piece.ts";
import type { HelpPiece } from "./piece.ts";
import type { HelpPiecesOf } from "./outline.shared.ts";
import { PREDEFINED_SCOPES } from "../../config/channels/menus.shared.ts";
import { SOURCES_OFF_SENTENCE } from "../../config/channels/editor.shared.ts";
import { composeTagFilter } from "../../endpoints/playlist.shared.ts";

/* A source row's pencil button is titled Settings, as the Settings tab is named, so a piece names it as the pencil (Settings) button wherever it names it, and a
 * reader never looks for it on the tab.
 */

/**
 * Writes the Guides section's pieces.
 * @returns Each piece, by its id.
 */
export function guidePieces(): Readonly<Record<HelpPiecesOf<"guides">, HelpPiece>> {

  return {

    "add-your-own-channel": {

      body: html("<p>PrismCast can play almost any web page that plays live video in Chrome. Add the page as a channel of your own.</p>",
        steps(
          html("On the <strong>Channels</strong> tab, open <strong>Manage Channels</strong> and click <strong>Add Channel</strong>. The <strong>Add New ",
            "Channel</strong> form opens."),
          html("Type a <strong>Channel Key</strong> - lowercase letters, numbers and hyphens, and it becomes part of the channel's address - and a ",
            "<strong>Display Name</strong>, the name your player shows."),
          html("Paste the address of the page that plays the channel into <strong>Stream URL</strong>. If PrismCast already has that site as a predefined ",
            "channel, the form says so right below, with a link to browse it."),
          html("Leave <strong>Profile</strong> on <strong>Autodetect (Recommended)</strong>. If the channel won't play, or its video doesn't fill the picture, ",
            "try another profile...<strong>View profile reference</strong>, under <strong>Profile</strong>, says what each one is for."),
          html("One page with many channels on it? Click <strong>Show Advanced Options</strong> and fill in <strong>Channel Selector</strong>...Find a channel ",
            "selector shows what goes there."),
          html("Click <strong>Add Channel</strong>. The channel joins the table, and PrismCast reminds you to reload the playlist in Channels DVR.")),
        "<p>If the page is on a service you left off your list, the channel stays out of the table and your playlist until you add that service...PrismCast ",
        "says so, and offers a button that adds it.</p>"),
      note: html("Give the channel a key no other channel has. A predefined channel's key changes that channel instead...Replace a predefined channel does that ",
        "the simple way."),
      related: [ "find-a-channel-selector", "profile-list", "build-a-profile", "number-channels" ],
      title: "Add a channel of your own"
    },

    "back-up-or-move": {

      body: html("<p>Everything PrismCast keeps - settings, channels, custom profiles and your logins - lives in one folder, its data folder, unless you moved ",
        "Chrome's profile out of it. A copy of that folder is the whole backup.</p>",
        steps(
          html("Stop PrismCast: type <code>prismcast service stop</code>, or press Ctrl-C in the terminal it runs in."),
          html("Copy the data folder somewhere safe. It's <code>.prismcast</code> in your home folder, unless you chose another place. With Docker, back up the ",
            "volume the compose file calls <code>prismcast-data</code> instead...Docker may put your folder's name in front of it."),
          html("Start PrismCast again: <code>prismcast service start</code>, or <code>prismcast</code> in a terminal."),
          html("Moving to a new machine? Install PrismCast there, and put your copy in your home folder before PrismCast starts there. Already started it? Stop ",
            "it and replace its folder with your copy."),
          html("Start PrismCast on the new machine, and look at the <strong>Overview</strong> for any service that needs you to log in.")),
        "<p>Rather move with downloads? On <strong>Settings &rarr; Backup</strong>, click <strong>Download Settings</strong> and <strong>Download ",
        "Channels</strong>. Neither carries your custom profiles...use <strong>Export</strong> on <strong>Channels &rarr; Custom Profiles</strong> for those. On ",
        "the new machine, use <strong>Import Settings</strong>, <strong>Import Channels</strong> and <strong>Import</strong> on <strong>Custom ",
        "Profiles</strong>, then log in to each service again. What a backup holds says what each one carries.</p>"),
      note: html("Stopping PrismCast ends every stream that's playing - recordings included. Pick a time when nothing is about to record."),
      related: [ "backup-contents", "share-service-packs", "run-as-service", "update-prismcast" ],
      title: "Back up or move PrismCast"
    },

    "build-a-profile": {

      body: html("<p>A profile tells PrismCast how a site's player works. When none of the builtin profiles plays a site well, build your own on top of the ",
        "closest one and map it to the site's domain.</p>",
        steps(
          html("Open <strong>Channels &rarr; Custom Profiles</strong> and click <strong>New Profile</strong>. <strong>New Service Profile</strong> opens on ",
            "its first step, <strong>Base</strong>."),
          html("Give it a <strong>Profile Name</strong> (letters, numbers and hyphens, starting with a letter) and pick the <strong>Base Profile</strong> ",
            "closest to the site's player. Click <strong>Next</strong>."),
          html("Under <strong>Channel Selection Strategy</strong>, keep <strong>None (single-channel site)</strong> for a site with one channel. For a page of ",
            "channel tiles or thumbnails, pick <strong>Tile Click</strong> or <strong>Thumbnail Row</strong> and fill in <strong>Match Selector ",
            "(CSS)</strong>, with <code>{channel}</code> where the channel's selector goes. Click <strong>Next</strong>."),
          html("Under <strong>Profile Flags</strong>, check only what differs from the base...each flag says what it does. <strong>Hide Selector ",
            "(CSS)</strong> and <strong>Dismiss Selector (CSS)</strong> are optional. Click <strong>Next</strong>."),
          html("Under <strong>Domain Mapping</strong>, enter the site's <strong>Domain</strong> and a <strong>Service Name</strong>...<strong>Service ",
            "Tag</strong> fills itself in from the name. Click <strong>Next</strong>."),
          html("Look over the review and click <strong>Save &amp; Test</strong>. PrismCast saves the profile and opens the site's front page in its Chrome ",
            "window, on the machine PrismCast runs on, with <strong>Profile Test</strong> on this page. Go to the page that plays, click <strong>Check ",
            "Selectors</strong> to count what your selectors match - it shows when the profile has selectors - then click <strong>Done</strong>.")),
        "<p><strong>Profile Test</strong> shows you the site...it doesn't tune a channel with your profile. While it's open, PrismCast starts no new streams - ",
        "recordings included - so click <strong>Done</strong> when you're finished.</p>",
        "<p>A channel on that domain with <strong>Profile</strong> on <strong>Autodetect (Recommended)</strong> uses your profile from now on...Add a channel ",
        "of your own adds one. Your profile is also listed under <strong>Custom</strong> in every <strong>Profile</strong> list. <strong>Edit</strong> on its ",
        "row in <strong>Custom Profiles</strong> opens it again, all but its name.</p>"),
      note: html("The <strong>Service Name</strong> becomes a service of its own. If you've saved a list of services, that service has to be on it, or the ",
        "site's channels stay out of your playlist...PrismCast offers to add it when you add a channel there."),
      related: [ "find-a-channel-selector", "profile-list", "share-service-packs", "add-your-own-channel" ],
      title: "Build a profile for a site"
    },

    "choose-a-quality-preset": {

      body: html("<p>Your <strong>Quality Preset</strong> is the most a capture can be - 480p up to 4K. The default, <strong>720p High</strong>, handles ",
        "sports and fast motion at 720p...change it only when you want more, or need less.</p>",
        steps(
          html("Open <strong>Settings &rarr; General</strong> and find <strong>Video quality</strong>."),
          html("Choose a <strong>Quality Preset</strong>. <strong>Video Bitrate</strong> and <strong>Frame Rate</strong> change to that preset's values."),
          html("Want a different bitrate? Change <strong>Video Bitrate</strong> (in Mbps, millions of bits a second). As a guide, 8 suits 720p and 15 to 20 ",
            "suits 1080p. <strong>Frame Rate</strong> works the same way...60 for sports, and 30 is fine for most TV."),
          html("Click <strong>Save Settings</strong>.")),
        "<p>In the default <strong>Video Bitrate Mode</strong>, the bitrate is a ceiling rather than a rate the stream always runs at...Known limitations says ",
        "more.</p>"),
      note: html("These settings are marked <strong>Next stream</strong>: they apply to streams that start after you save. A channel that's already playing, a ",
        "recording included, keeps its old settings until it starts again."),
      related: [ "capture-limits", "known-limitations", "what-you-need" ],
      title: "Choose a quality preset and bitrate"
    },

    "find-a-channel-selector": {

      body: html("<p>A <strong>Channel Selector</strong> tells PrismCast which channel to tune on a page that carries many...a live TV service's guide, or a ",
        "page of channel tiles. Predefined channels have theirs already.</p>",
        "<p>For a new channel, it's under <strong>Show Advanced Options</strong> in <strong>Add Channel</strong>. For a channel you have, predefined ones ",
        "included, click <strong>Edit</strong>, open the <strong>Sources</strong> tab and click the pencil (<strong>Settings</strong>) button on the source. ",
        "On a predefined channel your value is saved over the builtin one, and <strong>Reset to predefined default</strong> beside the field puts it back. With ",
        "the <strong>Stream URL</strong> of a service PrismCast knows, the field suggests the values it knows...pick yours from the list.</p>",
        table([ "The site", "The selector" ], [
          [ html("YouTube TV"), html("The name under the channel's logo in the guide, CNN for one.") ],
          [ html("Hulu or Sling TV"), html("In the guide, inspect the channel's entry (right-click it and choose Inspect) and take its <code>data-testid</code> ",
            "attribute after the prefix...<code>live-guide-channel-kyber-</code> on Hulu, <code>channel-</code> on Sling TV. The name may differ from the ",
            "logo.") ],
          [ html("Fox One"), html("Inspect a channel logo in the guide and take the <code>title</code> of the <code>&lt;button&gt;</code> inside ",
            "<code>GuideChannelLogo</code>, a short station code.") ],
          [ html("HBO Max"), html("Inspect a channel tile in the HBO rail and take the text of its <code>&lt;p aria-hidden=\"true\"&gt;</code>...HBO Comedy, ",
            "for one.") ],
          [ html("Discovery Networks"), html("Inspect a channel's tile in the schedule and take the text of its <code>&lt;p aria-hidden=\"true\"&gt;</code>...",
            "HGTV, for one.") ],
          [ html("Cox Contour TV, DirecTV Stream, Fios TV, Spectrum TV or Xfinity Stream"), html("The channel's name or station code as the guide shows it.") ],
          [ html("Disney+, or a page of tiles or thumbnails (a Multi-Channel profile, or your own with <strong>Tile Click</strong> or <strong>Thumbnail ",
            "Row</strong>)"), html("Inspect the channel's image and copy a part of its <code>src</code> address that only that channel has. The profile's ",
            "match selector puts it where <code>{channel}</code> stands. With a profile of your own, copy whatever its <strong>Match Selector (CSS)</strong> ",
            "matches on.") ]
        ]),
        "<p>For a local ABC, CBS, FOX or NBC station on YouTube TV, Hulu or Sling TV, use the network's name...PrismCast finds your local station on its ",
        "own.</p>"),
      note: html("Your value on a predefined channel stays until you reset it, so a fix PrismCast later ships for that channel's selector doesn't reach it."),
      related: [ "channel-not-found", "add-your-own-channel", "build-a-profile", "profile-list" ],
      title: "Find a channel selector"
    },

    "give-a-channel-sources": {

      body: html("<p>Many channels play from more than one service...CNN, for one. Every channel follows your service order until you give it an order of its ",
        "own.</p>",
        steps(
          html("On the <strong>Channels</strong> tab, click the channel's <strong>Sources</strong> cell. Its <strong>Edit</strong> window opens on the ",
            "<strong>Sources</strong> tab, with a row for each source on a service on your list, in the channel's order."),
          html("Drag a source up or down by the handle at its left."),
          html("Uncheck a source's box to switch it off. PrismCast doesn't use it for this channel."),
          html("Check <strong>Next Tune Tries</strong>, under the list...it shows the order the next tune takes."),
          html("Click <strong>Save Changes</strong>. The line at the top of the tab now says the channel has its own order.")),
        "<p><strong>Reset to Service Order</strong> puts the channel back on your service order. A source on a service you left off your list doesn't show ",
        "here...the line at the foot of the tab names it. With <strong>Automatic Ranking</strong> on, PrismCast can try a source that keeps failing after the ",
        "others - Let PrismCast rank sources covers that, and how to hold a source in its place.</p>"),
      note: html("Switch every source off and the channel has nothing left to play from, so it leaves your playlist. <strong>Next Tune Tries</strong> says so ",
        "before you save: \"", escapeHtml(SOURCES_OFF_SENTENCE), "\""),
      related: [ "rank-services", "rank-sources", "replace-a-predefined-channel", "home-network-only" ],
      title: "Give a channel its own sources"
    },

    "log-in-to-a-service": {

      body: html("<p>You log in to a service in PrismCast's own Chrome window, not in the browser you're reading this in.</p>",
        steps(
          html("Open <strong>Channels &rarr; Services</strong> and click the login icon on the service's row. It's green once PrismCast has confirmed your ",
            "login, and red when the service needs you to log in. You can also click <strong>Log in</strong> on the service's login alert."),
          html("PrismCast opens the service in its Chrome window, on the machine PrismCast runs on, and the <strong>Service Login</strong> box opens on ",
            "PrismCast's page."),
          html("Log in in that Chrome window. If Chrome offers to save the password, save it...automatic login uses it. Not at that machine? Displays, headless ",
            "servers and remote access shows how to reach its screen."),
          html("Back on PrismCast's page, click <strong>Done</strong>. PrismCast checks the login and pops up the result...\"You're logged in to\" the service ",
            "when it took.")),
        "<p>A channel website, CNN.com for one, has no login icon on the <strong>Services</strong> tab. Click the login icon on the channel's row in the channel ",
        "table instead, then <strong>Log in</strong> beside the site. That panel lists the services a tune of the channel may use, too, and reads <strong>Log ",
        "in again</strong> beside one PrismCast has confirmed. A service with no login of its own has no login icon on the <strong>Services</strong> tab ",
        "either.</p>"),
      note: html("While the <strong>Service Login</strong> box is open, PrismCast starts no new streams - recordings included - until you click ",
        "<strong>Done</strong>. A login left open closes on its own after 15 minutes."),
      related: [ "turn-on-automatic-login", "no-login-window", "keeps-asking-to-log-in", "displays-and-remote-access" ],
      title: "Log in to a service"
    },

    "number-channels": {

      body: html("<p>A <strong>Channel Number</strong> gives a channel its place in your player's guide, and a <strong>Station ID</strong> (the Gracenote code ",
        "Channels DVR matches guide data on) brings in its listings. Predefined channels come with no number, and most come with their <strong>Station ",
        "ID</strong>.</p>",
        steps(
          html("On the <strong>Channels</strong> tab, click <strong>Edit</strong> on the channel. Its <strong>Edit</strong> window opens on the ",
            "<strong>Details</strong> tab."),
          html("Type a <strong>Channel Number</strong> - a whole number from 1 to 99999 that no other channel uses."),
          html("If the channel has no <strong>Station ID</strong> yet, type it in."),
          html("Click <strong>Save Changes</strong>, then reload the playlist in Channels DVR."),
          html("To number many at once, open <strong>Table options</strong> and check <strong>Number</strong>. Sort the table the way you want the numbers to ",
            "run, then open <strong>Quick Actions</strong>, type the first number into <strong>Auto-number from:</strong> and click <strong>Apply</strong>.")),
        "<p>With the <strong>Number</strong> or <strong>Station ID</strong> column showing, you can click a cell and type right in the table. Channels DVR ",
        "reads both from the playlist. Plex reads the number alone...Add PrismCast to Plex says what Plex does with a channel that has none.</p>",
        "<p>Using Plex? Number your channels once and they keep their place...a number you set never moves. PrismCast numbers the rest from 1000 up, so use ",
        "numbers below 1000, or from 5000 up, to stay clear of them. That also makes a channel you haven't numbered yet easy to spot - a new channel from a ",
        "PrismCast update, for example.</p>"),
      note: html("<strong>Apply</strong> numbers every channel that's on and on a service on your list, in the table's order - rows a tag filter hides ",
        "included - and overwrites numbers they already have. Empty the box and <strong>Apply</strong> clears those channels' numbers instead."),
      related: [ "add-to-channels-dvr", "add-to-plex", "tag-playlists" ],
      title: "Number channels and match guide data"
    },

    "rank-services": {

      body: html("<p>PrismCast tunes each channel from the first service on your list that carries it, and moves down the list when one fails. You set that ",
        "order on the <strong>Services</strong> tab.</p>",
        steps(
          html("Open <strong>Channels &rarr; Services</strong>. <strong>Your Services</strong> lists your services in the order PrismCast tries them."),
          html("Drag a service by its grip (the handle at the start of its row) to move it...or move to the grip with Tab and press Up or Down."),
          html("To add a service, check it under <strong>Other Services</strong>. It joins the bottom of your list. Uncheck a service to take it off."),
          html("Never saved an order? Click <strong>Save My Order</strong>. After that, each change saves on its own.")),
        "<p><strong>Channel Website</strong> (each channel's own website, CNN.com for one) is always on your list, and it can sit anywhere in it. Put it where ",
        "you want channel websites tried. <strong>What This Order Does</strong>, beside the list, shows three of your channels and the order a tune of each one ",
        "walks.</p>",
        "<p>Until you save an order, each channel tunes from its usual source and doesn't fall back. And whatever the order, a source that just failed, a ",
        "service already at its stream limit and a service that needs you to log in are tried after the rest.</p>"),
      note: html("A channel with an order of its own doesn't follow this list. The tab says how many there are...\"3 channels have their own order and do not ",
        "follow this list.\" <strong>Reset to This Order</strong> puts them all back on your list, and the message it shows offers <strong>Undo</strong>."),
      related: [ "choose-services", "rank-sources", "give-a-channel-sources", "add-to-channels-dvr" ],
      title: "Rank your services"
    },

    "rank-sources": {

      body: html("<p>A source is one place a channel can play from...a service, or the channel's own website. Turn on automatic ranking and PrismCast puts each ",
        "channel's sources in order by how they've been playing, using your list where they tie. It's off until you turn it on.</p>",
        steps(
          html("Save your order first...Rank your services shows how. Until you do, the card reads \"Save your order to use automatic ranking.\""),
          html("Open <strong>Channels &rarr; Services</strong>, and under <strong>Automatic Ranking</strong> turn on <strong>Rank each channel's sources ",
            "automatically</strong>."),
          html("Want a service kept where your list puts it? Click the anchor on its row. Automatic ranking leaves an anchored service where your list puts it, ",
            "unless a channel sets an anchor of its own. An anchored service that just failed, is at its stream limit or needs you to log in is still tried after ",
            "the rest."),
          html("To set one channel apart, open its <strong>Sources</strong> and choose under <strong>Automatic Ranking</strong>...<strong>On for this ",
            "channel</strong> or <strong>Off for this channel</strong>.")),
        "<p>How it ranks: a source that failed lately drops down until it plays again or two hours pass, and one that failed in the last 15 minutes is tried ",
        "after all the others. Then a service that plays one stream at a time goes below one that doesn't. Then the site's own stream goes ahead of a capture, ",
        "then the sharper picture, the higher frame rate and the higher bitrate, and a channel website ahead of a service. Your list settles anything left. A ",
        "channel's <strong>Sources</strong> says why each source sits where it does.</p>"),
      note: html("Among sources that are otherwise even, one PrismCast hasn't played yet goes first, so it gets tried and PrismCast learns what it delivers. ",
        "Right after you turn this on, expect some tunes from a service lower on your list."),
      related: [ "rank-services", "give-a-channel-sources", "choose-services" ],
      title: "Let PrismCast rank sources"
    },

    "read-the-logs": {

      body: html("<p>PrismCast writes down what it does as it does it...the <strong>Logs</strong> tab shows that log live, and it's the first place to look ",
        "when something goes wrong.</p>",
        steps(
          html("Open the <strong>Logs</strong> tab. New lines show up as they happen."),
          html("To see one kind of line, set <strong>Level:</strong> to <strong>Errors</strong>, <strong>Warnings</strong> or <strong>Info</strong>...each ",
            "shows that level alone. <strong>All</strong> shows every line."),
          html("Click <strong>Reload History</strong> to load the log again.")),
        "<p>The log is the file <code>prismcast.log</code> in PrismCast's data folder. When it grows past <strong>Max Log Size</strong> - 1 MB unless you ",
        "change it, under <strong>Settings &rarr; Advanced</strong>, in <strong>Logging</strong> - PrismCast trims it to half that, keeping the newest ",
        "lines.</p>"),
      related: [ "chrome-offline", "channel-not-found", "cannot-find-chrome" ],
      title: "Read the logs"
    },

    "replace-a-predefined-channel": {

      body: html("<p>Want a predefined channel to play from a page you choose? Add a source of your own to it. The original stays beside yours, so you can go ",
        "back any time.</p>",
        steps(
          html("On the <strong>Channels</strong> tab, click the channel's <strong>Sources</strong> cell."),
          html("Click <strong>Add Custom Source</strong>. A row named \"Your URL\" lands at the top of the list with its settings open."),
          html("Paste the page's address into <strong>Stream URL</strong>. Leave <strong>Profile</strong> on <strong>Autodetect (Recommended)</strong> unless ",
            "the channel won't play, and fill in <strong>Channel Selector</strong> if that page carries many channels."),
          html("Never want the original? Uncheck its box."),
          html("Click <strong>Save Changes</strong>. Your source now reads \"Custom\", followed by its site.")),
        "<p>Your source goes first in the channel's order. A channel holds one source of your own, and PrismCast won't add a page that's on a service the ",
        "channel already has...change that service's address under its pencil (<strong>Settings</strong>) button instead. Type a new address into the ",
        "original's own <strong>Stream URL</strong> and PrismCast treats it as <strong>Add Custom Source</strong>...the original keeps its box and its place. ",
        "And if you changed the original's own <strong>Profile</strong> or <strong>Channel Selector</strong>, PrismCast won't add yours until you reset that ",
        "change under its pencil (<strong>Settings</strong>) button. To take your source away, click the pencil (<strong>Settings</strong>) button on its row, ",
        "then <strong>Remove Source</strong>, then <strong>Save Changes</strong>...the original takes over again. If you unchecked the original, it comes back ",
        "on by itself when yours was the last source left on - otherwise it stays off until you check its box again.</p>"),
      note: html("<strong>Revert to Defaults</strong>, on the <strong>Details</strong> tab, puts back the channel's predefined name, number and other details. ",
        "It keeps your source."),
      related: [ "give-a-channel-sources", "find-a-channel-selector", "rank-sources", "add-your-own-channel" ],
      title: "Replace a predefined channel"
    },

    "share-service-packs": {

      body: html("<p>A service pack is a recipe for tuning a site: one file holding custom profiles and the domains they're mapped to. A site with one live ",
        "stream needs nothing more...where a site has several channels, the pack can carry them too, the channels set to those profiles. Export one to share, ",
        "and import one someone shared with you.</p>",
        steps(
          html("Open <strong>Channels &rarr; Custom Profiles</strong> and click <strong>Export</strong>. <strong>Export Service Profiles</strong> lists your ",
            "profiles, each checked. Uncheck any to leave out."),
          html("For a site with several channels, check <strong>Include channels</strong> to bundle the channels whose <strong>Profile</strong> is one of ",
            "them...a site with one live stream needs none. Click <strong>Export</strong>. Your browser downloads the pack... <code>&lt;profile ",
            "name&gt;-service-pack.json</code> for one profile, <code>prismcast-service-pack.json</code> for several."),
          html("To bring one in, click <strong>Import</strong> and choose the pack's file. <strong>Import Service Pack</strong> shows its name and how many ",
            "profiles, domains and channels it holds."),
          html("A pack with channels in it has a box that adds them too - \"Include 2 channels\" for a pack of two. Uncheck it to take the profiles and domains ",
            "alone."),
          html("Click <strong>Import</strong>. PrismCast says what it added...\"Imported\", then the profiles, domains and channels it counted.")),
        "<p><strong>Export</strong> shows once you have a custom profile. A pack leaves out each channel's <strong>Force capture</strong> and <strong>Include ",
        "in HDHomeRun/Plex Lineup</strong> choices...those stay with whoever set them.</p>"),
      note: html("An import replaces any profile, domain mapping or channel of yours with the same name. Export yours first if you want to keep them."),
      related: [ "build-a-profile", "back-up-or-move", "backup-contents" ],
      title: "Share profiles as a service pack"
    },

    "tag-playlists": {

      body: html("<p>A tag groups channels...News, Kids, Movies, or a name of your own. A playlist address with tags in it carries only those channels, so ",
        "Channels DVR can have one playlist per group.</p>",
        steps(
          html("On the <strong>Channels</strong> tab, open <strong>Manage Channels</strong> and click <strong>Manage Tags</strong>. The predefined tags are ",
            "already there, and predefined channels come tagged. To make your own, type it into <strong>New tag name</strong> and click <strong>Add</strong>."),
          html("To tag a channel, click <strong>Edit</strong>, check its tags under <strong>Tags</strong> on the <strong>Details</strong> tab, and click ",
            "<strong>Save Changes</strong>."),
          html("Open <strong>Table options</strong> and check <strong>Tags</strong>. Click <strong>Filter by tag</strong> in the Tags heading and leave only the ",
            "tags you want checked."),
          html("Click <strong>Playlist URL for this filter</strong>, beside it. PrismCast shows the address for that playlist and says what it carries. With ",
            "most tags left checked, the address is written as everything except the unchecked ones...and that takes in channels with no tag at all. Click ",
            "<strong>Copy</strong>."),
          html("In Channels DVR, add that address as an <strong>M3U Playlist</strong> source, the same way as your first one.")),
        "<p>You can type the address yourself, too. <code>http://&lt;your-prismcast-host&gt;:5589/playlist?tag=",
        escapeHtml(composeTagFilter({ exclude: false, tags: [ "news", "kids" ] })), "</code> carries the channels with either tag, and a minus in front leaves a ",
        "tag out...<code>?tag=", escapeHtml(composeTagFilter({ exclude: true, tags: ["sports"] })), "</code> carries everything except Sports. One address ",
        "can't mix the two. Tags ",
        "shape the Channels DVR playlist alone...Plex's lineup doesn't use them. The address takes other options too, narrowing by service among them...the ",
        "<strong>API Reference</strong> lists each one.</p>"),
      note: html("Rename or delete a tag and every address that names it stops working - PrismCast answers \"Each tag in the playlist URL must be one the tag ",
        "manager holds.\" Update the address in Channels DVR."),
      related: [ "add-to-channels-dvr", "turn-channels-on-or-off", "number-channels" ],
      title: "Use tags to build filtered playlists"
    },

    "turn-channels-on-or-off": {

      body: html("<p>PrismCast comes with predefined channels for every service it knows. Turn off the ones you don't watch...they leave your playlist and your ",
        "Plex lineup.</p>",
        steps(
          html("Open the <strong>Channels</strong> tab. Each channel is a row in the table, and the table shows the channels on services on your list."),
          html("On a channel you don't want, click <strong>More</strong>, then <strong>Disable</strong>. The row leaves the table - or stays, dimmed, if ",
            "<strong>Show disabled channels</strong> is checked - and PrismCast reminds you to reload the playlist in Channels DVR."),
          html("To turn a whole group off at once, open <strong>Quick Actions</strong>. Uncheck <strong>", PREDEFINED_SCOPES.all, "</strong>, <strong>",
            PREDEFINED_SCOPES.east, "</strong> or <strong>", PREDEFINED_SCOPES.pacific, "</strong> (a channel's Pacific time feed) to turn those channels ",
            "off...check it again to turn them ",
            "back on. Each one counts how many of its channels are on, and the message it shows offers <strong>Undo</strong>."),
          html("To bring one channel back, open <strong>Table options</strong>, in the table's <strong>Actions</strong> heading, and check <strong>Show ",
            "disabled channels</strong>. Turned-off channels show again, dimmed. Click <strong>More</strong>, then <strong>Enable</strong>."),
          html("Reload the playlist in Channels DVR.")),
        "<p>A channel you turn off keeps your changes to it, and they come back with it. To keep a channel in Channels DVR's playlist but out of Plex, leave it ",
        "on and uncheck <strong>Include in HDHomeRun/Plex Lineup</strong> on its <strong>Edit</strong> window instead.</p>"),
      note: html("A channel you turn off can't be tuned at all - not from the playlist, not from its own address. Until you reload the playlist, Channels DVR ",
        "still lists it, and a recording set on it fails."),
      related: [ "rank-services", "number-channels", "tag-playlists", "add-to-plex" ],
      title: "Turn predefined channels on or off"
    },

    "turn-on-automatic-login": {

      body: html("<p>PrismCast can log a service back in on its own when the service logs you out, with the password Chrome saved. It's off for every service ",
        "until you turn it on.</p>",
        steps(
          html("Log in to the service once in PrismCast's Chrome window, and save the password when Chrome offers...Log in to a service shows how."),
          html("Open <strong>Channels &rarr; Services</strong>."),
          html("Turn on the <strong>Automatic login</strong> switch on the service's row. <strong>How it works</strong>, at the end of the short line under the ",
            "switch, says what PrismCast does for that service.")),
        "<p>That's it...the next time the service logs you out, PrismCast tries to log back in, in the background - one try for each logout, though a login ",
        "page too slow to load is tried again later. If the login needs something only a person can do, an emailed code or a human check, it stops and the ",
        "login alert says so...When automatic login stops covers that. It steps in once PrismCast finds the service logged out, so a tune that finds it doesn't ",
        "wait. Turning the switch on doesn't log you in right now, either...if the service already needs you, log in yourself and the switch takes the next ",
        "one.</p>",
        "<p>For Disney+, Hulu, DirecTV Stream and Xfinity Stream, the switch may not take effect until Chrome's next restart...PrismCast restarts Chrome once ",
        "nothing has streamed for five minutes.</p>",
        "<p>The switch shows on a service that's on your list. No <strong>Automatic login</strong> switch on a service's row means PrismCast can't log in to it ",
        "on its own. Channel websites, Fox One and Discovery Networks have a switch of their own...Automatic TV Everywhere login covers it.</p>"),
      note: html("For Disney+, Hulu, DirecTV Stream and Xfinity Stream, this switch lets any page of a site whose login Chrome saved ask Chrome for that login ",
        "without a prompt - third-party scripts included. What automatic login exposes has the whole account. Read it before you turn the switch on."),
      related: [ "automatic-login-exposure", "automatic-login-stops", "tv-everywhere-login", "log-in-to-a-service" ],
      title: "Turn on automatic login"
    },

    "tv-everywhere-login": {

      body: html("<p>A channel website - CNN.com or History.com, say - asks you to log in with your TV provider, and each site keeps its own link to it. ",
        "Automatic TV Everywhere login has PrismCast make that link for you, through a service you're logged in to. It's off until you turn it on.</p>",
        steps(
          html("Log in to a service that can be your TV provider - YouTube TV, Hulu, Sling TV, DirecTV Stream, Spectrum TV, Fios TV, Cox Contour TV or Xfinity ",
            "Stream - and keep it on your list."),
          html("Open <strong>Channels &rarr; Services</strong>."),
          html("Turn on <strong>Automatic TV Everywhere login</strong> on the <strong>Channel Website</strong> row. One switch covers every channel website."),
          html("Watch Fox One or Discovery Networks? Each row has an <strong>Automatic TV Everywhere login</strong> switch of its own.")),
        "<p>From then on, when a site asks, PrismCast links it in the background. It tries the service that linked that site last time first, then the ",
        "services you're logged in to in the order of your list. When a tune is what finds a site asking, that tune doesn't wait for the link...it plays from ",
        "another of the channel's sources, or fails if there's none, and PrismCast tries to link the site for the next tune.</p>",
        "<p>When it can't finish linking a site, it tries again on its own while nothing is playing...an hour later, then six hours later, then once a day, and ",
        "soon after you update PrismCast, once nothing has streamed for five minutes, until the site is linked or you log in to it yourself. Those tries need a ",
        "TV provider you're logged in to, no login open and Chrome running...if a try finds otherwise, they stop until PrismCast finds a TV provider logged in ",
        "again or a tune finds the site asking.</p>"),
      note: html("PrismCast sends no password to the site, but it does act for you there - it agrees to a terms prompt the way you would, and with YouTube TV ",
        "it continues past Google's request to share your account with the site. What automatic login exposes lists everything it does."),
      related: [ "automatic-login-exposure", "automatic-login-stops", "turn-on-automatic-login", "keeps-asking-to-log-in" ],
      title: "Automatic TV Everywhere login"
    },

    "update-prismcast": {

      body: html("<p>Update from PrismCast's own page...your settings, channels and logins stay as they are.</p>",
        steps(
          html("When a new version is out, the <strong>Overview</strong> says so...click <strong>What's new</strong> on that line. (To look for one right now, ",
            "click <strong>Check</strong> beside <strong>Updates</strong>, in the Overview's <strong>System</strong> card.)"),
          html("<strong>What's new</strong> opens with the new version's changes. Click <strong>Upgrade</strong>. If anything is playing, PrismCast asks ",
            "first."),
          html("Running PrismCast as a service on a Mac or Linux? It installs the update and restarts on its own...the page says \"Server restarted.\" when it's ",
            "back, and tells you to check on PrismCast yourself if it isn't back in 30 seconds."),
          html("On Windows, PrismCast closes and the update runs in the background...the page names a log file that follows it. As a service, PrismCast starts ",
            "again when the update is done. Otherwise, start it yourself once the log says \"Helper finished.\""),
          html("Not running it as a service on a Mac or Linux? When the page says \"Upgrade complete.\", stop PrismCast with Ctrl-C and start it again.")),
        "<p>Rather use a terminal? Type <code>prismcast upgrade</code>. It runs the same update. On a Mac or Linux it ends with \"Please restart PrismCast ",
        "manually to use the new version.\" - so restart it: <code>prismcast service restart</code> for the service, or Ctrl-C and start it again. On Windows it ",
        "restarts the service itself.</p>",
        "<p>Using Docker? The container can't update itself, and <strong>Upgrade</strong> says so. In the folder that holds <code>prismcast.yaml</code>, run ",
        "<code>docker compose -f prismcast.yaml pull</code>, then <code>docker compose -f prismcast.yaml up -d</code>. With <code>docker run</code>, run ",
        "<code>docker pull ghcr.io/hjdhjd/prismcast:latest</code> and recreate the container with your <code>docker run</code> command. The volume keeps your ",
        "settings, channels and logins.</p>"),
      note: html("The first time a new version starts, it may update your settings and channels files to its own format. It saves a copy of each first, in a ",
        "<code>snapshots</code> folder inside PrismCast's data folder, and keeps the last five."),
      related: [ "run-as-service", "back-up-or-move", "platform-notes" ],
      title: "Update PrismCast"
    }
  };
}
