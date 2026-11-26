/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channels-table.test.ts: HTML-rendering integration coverage for the channel-table generator. The generator at routes/config/channels/table.ts produces
 * row HTML for each channel based on the resolved listing - identity from canonical, binding from variant - plus row classes that reflect state (predefined
 * vs user vs override, disabled, off the service list). Render bugs in this layer surface to operators as channels rendered in the wrong state class even though
 * the underlying data is correct.
 *
 * The generator is a pure string-producing function. We don't need a DOM here: assert via substring/regex on the generated string. The integration value over
 * unit-tier coverage is exercising the generator against the REAL resolved listing produced by getChannelListing() against a populated channel store -
 * regressions that only manifest when the listing pipeline disagrees with the renderer's expectations show up here.
 *
 * A describe below reads the landing page's other wide tables, the reference tables and the profiles table, each in the shared scroll box the channel table's
 * wrapper is the precedent for.
 */
import type { ChannelSourceChoice, PixelSize } from "../../../src/types/index.ts";
import { HELD_NONE_MS, RECENT_FAILURE_MS, recordSourceFailure, recordStreamLimit, setServiceStreamReader } from "../../../src/config/demotion.ts";
import { bootApp, createIntegrationContext, initializePersistence, pathInDataDir, postJson } from "../../helpers/integration.helpers.ts";
import { buildChannelTablePatch, generateChannelRowHtml, generateChannelsPanel, generateTagFilterContent } from "../../../src/routes/config/channels/table.ts";
import { describe, test } from "node:test";
import { describeSourceLogin, generateLoginPanel, generateServicesLink } from "../../../src/routes/config/channels/servicesPanel.ts";
import { disablePredefinedChannels, enablePredefinedChannels, getChannelListing, getChannelsParseErrorMessage, getDefinedSourceKeys, getUserChannelsFilePath,
  mutateChannels, promoteSource } from "../../../src/config/userChannels.ts";
import { flushHealthStateNow, loadHealthState, markSignInNeedsLogin, markSignInVerified, markSourceFailed, markSourcePlayed, recordDeliveredSize,
  recordSourceDelivery } from "../../../src/config/health.ts";
import { generateApiReferenceContent, generateHelpContent } from "../../../src/routes/root/content.ts";
import { getResolvedChannel, getServiceGroup, getServiceMeta, getServiceTagForChannel, getSourceDomain, getSourceLabel, getTuneWalk, getUnlistedSources,
  resolveSourceIcon, setServiceOrder } from "../../../src/config/services.ts";
import { ACTIONS } from "../../../src/routes/clientActions.shared.ts";
import { CONFIG } from "../../../src/config/index.ts";
import { DOMAIN_CONFIG } from "../../../src/providers/index.ts";
import type { Mock } from "node:test";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { escapeHtml } from "../../../src/utils/index.ts";
import { generateChannelEditor } from "../../../src/routes/config/channels/editor.ts";
import { generateCustomProfilesPanel } from "../../../src/routes/config/services.ts";
import { getProfiles } from "../../../src/config/profiles.ts";
import { mutateProfiles } from "../../../src/config/userProfiles.ts";
import { serviceDisplaySpan } from "../../../src/routes/components.ts";
import { writeFile } from "node:fs/promises";

describe("generateChannelRowHtml - canonical / variant / override visual classes", () => {

  test("a predefined canonical with no user customization renders WITHOUT the override or user-channel classes", async () => {

    /* The "abc" canonical is a real predefined channel. Without any user customization on disk, its row should reflect predefined-only state: no
     * channel-override class (no user delta), no user-channel class (not user-created).
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const displayRow = generateChannelRowHtml("abc");

    assert.ok(displayRow.length > 0, "displayRow should be generated for a real predefined channel");
    assert.doesNotMatch(displayRow, /\bclass="[^"]*\bchannel-override\b/, "no override class without a user override");
    assert.doesNotMatch(displayRow, /\bclass="[^"]*\buser-channel\b/, "no user-channel class for a predefined-only channel");
  });

  test("a predefined canonical with a user channelNumber override renders WITH the channel-override class", async () => {

    /* The override pattern: the user types a channelNumber into the inline-editable cell on a predefined row. Stored as a delta on the canonical entry. The
     * display row should pick up the channel-override class, signaling "modified from defaults" via CSS.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
    });

    const displayRow = generateChannelRowHtml("abc");

    assert.match(displayRow, /\bclass="[^"]*\bchannel-override\b/, "override delta on a predefined channel produces the channel-override class");
    assert.doesNotMatch(displayRow, /\bclass="[^"]*\buser-channel\b/, "an override on a predefined is NOT a user-only channel");
  });

  test("a fully user-defined channel renders WITH the user-channel class and WITHOUT channel-override", async () => {

    /* A standalone user channel (key not present in PREDEFINED_CHANNELS) is purely user-authored. It should carry user-channel and no override class.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["custom-user-channel"] = { name: "Custom", url: "https://example.test/custom" };
    });

    const displayRow = generateChannelRowHtml("custom-user-channel");

    assert.ok(displayRow.length > 0, "displayRow should be generated for a user channel");
    assert.match(displayRow, /\bclass="[^"]*\buser-channel\b/, "a fully-user channel carries the user-channel class");
    assert.doesNotMatch(displayRow, /\bclass="[^"]*\bchannel-override\b/, "a user-only channel is not an override");
  });

  test("the user-set channelNumber surfaces in the display row text content", async () => {

    /* Beyond the class assertions, the resolved channelNumber should appear somewhere in the display row HTML - the cell that holds it would otherwise show
     * the predefined default (or empty), which would be a render-vs-data divergence the user notices first.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
    });

    const displayRow = generateChannelRowHtml("abc");

    /* Look for the channelNumber 7 in the row. The cell wraps it in HTML so the literal "7" appears between tags - we just need the digit somewhere in the
     * output. We avoid asserting the exact cell wrapper because that's a UI detail; what matters is that the data is present.
     */
    assert.match(displayRow, />7</, "channelNumber 7 should appear in the rendered display row");
  });

  test("a non-existent channel key produces empty rows (defensive)", async () => {

    /* Boundary: the generator looks up the listing by key and returns empty rows when not found. The route handler should never call this for an unknown key,
     * but the defensive contract asserts the safe-by-default behavior.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(generateChannelRowHtml("definitely-not-a-channel-x9z2"), "", "displayRow should be empty for a missing key");
    assert.equal(generateChannelEditor("definitely-not-a-channel-x9z2", getProfiles()), "", "the editor should be empty for a missing key");
  });
});

describe("generateChannelEditor - data-default reset-button contract for customized override fields", () => {

  /* The channel edit form emits per-field `data-default` attributes that the client-side resetSetting / resetAllToDefaults handlers read to restore the
   * predefined value when the operator clicks the per-field reset button. The wire format is:
   *
   *   - String fields (channelNumber, guideTitle, logoUrl, stationId, channelSelector): data-default="<predefined-value>" (HTML-escaped).
   *   - Tags array: data-default="News, Sports" (comma-space-joined, matching the form's hidden-input representation).
   *   - hdhrEnabled boolean: data-default="true" or data-default="false" (pre-stringified strings, NOT JS booleans).
   *
   * The DOM-runtime suite covers the CLIENT side of the contract via synthesized fixture inputs. The accessor tier covers `getChannelCustomizations` /
   * `computeResetValue` directly. Neither tier covers the channel-edit-form output END-TO-END: the first test fills that gap by fetching the edit form the
   * route serves for a customized override, the form the channel editor shows when the user opens Edit, and asserting the literal data-default attribute
   * values appear on the right inputs. The rows after it read generateChannelEditor, the builder the route answers through.
   */

  test("emits data-default with the predefined defaults for every customized field on an override channel", async () => {

    // The "abc" canonical has predefined name="ABC", tags=["Local"], no channelNumber, no stationId, no channelSelector at canonical level (selectors live on
    // service variants). We customize channelNumber, guideTitle, logoUrl, tags, and hdhrEnabled, then assert that the edit form emits data-default attributes
    // with the predefined values (including the empty string for fields that have no predefined default but are still customized).
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = {

        channelNumber: 7,
        guideTitle: "Custom ABC",
        hdhrEnabled: false,
        logoUrl: "https://example.test/logo.png",
        tags: [ "News", "Sports" ]
      };
    });

    const app = await bootApp(ctx);
    const response = await fetch(app.urlFor("/config/channels/abc/edit-form"));
    const body = await response.json() as Record<string, unknown>;
    const editor = body["editor"] as string;

    assert.equal(response.status, 200, "the route answers abc's edit form");

    // Tags hidden input carries data-default="Local" because the predefined default ["Local"] is joined by ", ". Verify the comma-join contract.
    assert.match(editor, /name="tags"[^>]*data-default="Local"/,
      "tags field carries data-default with the predefined tags joined by comma-space");

    // hdhrEnabled checkbox: predefined default is implicit true (channels default to enabled in the lineup). After customization to false, data-default emits
    // the pre-stringified literal "true" - NOT the boolean true (which would render as data-default="true" anyway, but the contract is the string).
    assert.match(editor, /id="edit-abc-hdhrEnabled"[^>]*data-default="true"/,
      "hdhrEnabled checkbox carries data-default=\"true\" (string, matching the resetValueOf stringification)");

    // channelNumber field: predefined has no channelNumber, so the data-default is the empty string (resetValueOf maps the undefined predefined value to ""
    // - see editor.ts).
    assert.match(editor, /name="channelNumber"[^>]*data-default=""/,
      "channelNumber field carries data-default=\"\" when the predefined had no value");

    // guideTitle field: similarly defaults to empty string.
    assert.match(editor, /name="guideTitle"[^>]*data-default=""/,
      "guideTitle field carries data-default=\"\" when the predefined had no value");

    // logoUrl field: similarly defaults to empty string.
    assert.match(editor, /name="logoUrl"[^>]*data-default=""/,
      "logoUrl field carries data-default=\"\" when the predefined had no value");
  });

  test("does NOT emit data-default attributes on a non-customized predefined channel (predefined-only path skips defaults)", async () => {

    // Negative test: when the channel has no override (predefined-only), generateChannelEditor passes defaults: undefined to generateChannelFieldGroups, and the
    // helpers skip the data-default attribute entirely (the defaultAttr ternary in generateTextField: `(options.defaultValue !== undefined) ? ... : ""`).
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const editor = generateChannelEditor("abc", getProfiles());

    // The hdhr checkbox row should not carry data-default when the channel is not an override.
    const hdhrLine = editor.split("\n").find((line) => line.includes("id=\"edit-abc-hdhrEnabled\""));

    assert.ok(hdhrLine, "hdhrEnabled row was rendered");
    assert.equal(hdhrLine.includes("data-default"), false, "no data-default attribute on hdhrEnabled when not customized");
  });

  test("HTML-escapes the data-default value to defend against quote injection from logoUrl", async () => {

    // Boundary: a customized logoUrl with embedded quotes or HTML-special characters would, if not escaped, break out of the value attribute on the input. The
    // escapeHtml(value) call in generateTextField is the defense; we exercise it by setting a logoUrl that contains an embedded '&' character which must surface as
    // &amp; in the rendered value attribute (the assertion below matches value="...&amp;...").
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Set a customization so the field renders with the operator's value. We inspect the value attribute carrying the customized URL with its escaped & marker.
    await mutateChannels((data) => {

      data.channels["abc"] = { logoUrl: "https://example.test/logo.png?id=1&type=logo" };
    });

    const editor = generateChannelEditor("abc", getProfiles());

    // The current value (the customization) is in the value attribute, and a literal & must appear as &amp; in the rendered HTML.
    assert.match(editor, /value="https:\/\/example\.test\/logo\.png\?id=1&amp;type=logo"/,
      "ampersand in customized logoUrl is HTML-escaped to &amp; in the value attribute");
  });
});

describe("generateChannelEditor - the modified dot inside each customized row's label", () => {

  test("a customized override's text, profile, tags and checkbox rows each carry the modified dot as their label's first child", async () => {

    /* The dot opens the label in every channel-form row that carries it, as the settings form places it, so a field that shrinks beside the label never squeezes
     * the dot. The "abc" override customizes its display name, its profile, its tags from the predefined vocabulary and each of its checkboxes, so every kind of
     * row that carries a dot renders one, and each assertion reads that row's whole label.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { forceCapture: true, hdhrEnabled: false, name: "Custom ABC", profile: "standard", tags: [ "News", "Sports" ] };
    });

    const editor = generateChannelEditor("abc", getProfiles());
    const dot = "<span class=\"modified-dot\" title=\"Modified from predefined default\"></span>";

    assert.ok(editor.includes("<label for=\"edit-name-abc\">" + dot + "Display Name</label>"), "the text row's label opens with the dot");
    assert.ok(editor.includes("<label for=\"edit-profile-abc\">" + dot + "Profile</label>"), "the profile row's label opens with the dot");
    assert.ok(editor.includes("<label>" + dot + "Tags</label>"), "the tags row's label opens with the dot");
    assert.ok(editor.includes("<label for=\"edit-abc-hdhrEnabled\">" + dot + "Include in HDHomeRun/Plex Lineup</label>"),
      "the HDHomeRun checkbox row's label opens with the dot");
    assert.ok(editor.includes("<label for=\"edit-abc-forceCapture\">" + dot + "Force capture</label>"), "the force-capture checkbox row's label opens with the dot");
    assert.equal(editor.includes(dot + "<label"), false, "no dot sits beside a label as the row's own child");
  });
});

describe("generateChannelRowHtml - each icon's label names its channel", () => {

  test("a screen reader hears which channel each icon acts on, the title staying short for the eye", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["my-channel"] = { name: "A & B", url: "https://example.test/live" };
    });

    const mine = generateChannelRowHtml("my-channel");

    for(const { label, title } of [ { label: "Edit A &amp; B", title: "Edit" }, { label: "Delete A &amp; B", title: "Delete" },
      { label: "Copy the stream URL for A &amp; B", title: "Copy stream URL" } ]) {

      assert.ok(mine.includes("title=\"" + title + "\" aria-label=\"" + label + "\""), "the icon titled " + title + " reads its channel");
    }

    assert.ok(generateChannelRowHtml("abc").includes("title=\"Disable\" aria-label=\"Disable ABC\""));

    await disablePredefinedChannels(["abc"]);

    assert.ok(generateChannelRowHtml("abc").includes("title=\"Enable\" aria-label=\"Enable ABC\""));
    await enablePredefinedChannels(["abc"]);
  });
});

describe("generateChannelRowHtml - the Sources cell's icon run", () => {

  /**
   * Sets a list in memory holding the first count of cnn's services in group order, Channel Website third when the list reaches it, and answers the walk it makes. A
   * list leaving Channel Website out ranks the website first, so such a list's walk holds one more source than the list does.
   * @param count - How many of cnn's services the list holds.
   * @returns The keys cnn's walk holds.
   */
  const listCnn = (count: number): readonly string[] => {

    const tags = (getServiceGroup("cnn")?.variants ?? []).map((source) => source.listTag).filter((tag) => tag !== "direct");

    setServiceOrder([ ...tags.slice(0, 2), "direct", ...tags.slice(2) ].slice(0, count));

    return getTuneWalk("cnn");
  };

  // cnn's Sources cell as its row renders it.
  const cnnCell = (): string => /<button type="button" class="sources-cell"[\s\S]*?<\/button>/.exec(generateChannelRowHtml("cnn"))?.[0] ?? "";

  // A source's icon as the cell draws it: its service's icon alone, read as the first source's is, its own URL's domain and its site row's icon where its service
  // has none.
  const iconOf = (sourceKey: string): string => {

    const { domain, iconUrl } = resolveSourceIcon(sourceKey, getServiceMeta().get(getServiceTagForChannel(sourceKey)));

    return serviceDisplaySpan(getSourceLabel(sourceKey) ?? "", domain, iconUrl, false, true);
  };

  test("the sources after the first follow a joiner as their services' icons in walk order up to the run's length, then a count titled with the rest", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    try {

      const walk = listCnn(Number.POSITIVE_INFINITY);

      await mutateChannels((data) => {

        promoteSource(data, "cnn", walk[0] ?? "");
      });

      const html = cnnCell();
      const labels = walk.map((sourceKey) => getSourceLabel(sourceKey) ?? "");

      assert.deepEqual(getTuneWalk("cnn"), walk, "precondition: naming the head first moved no source");
      assert.ok(walk.length >= 6, "precondition: the walk runs past the icon run's length");
      assert.equal(walk[2], "cnn", "precondition: the channel's website stands where the list puts it, behind other sources");
      assert.ok(html.includes("<span class=\"sources-cell-more\" aria-hidden=\"true\">&rsaquo;</span><span class=\"sources-cell-icons\">" +
        walk.slice(1, 5).map(iconOf).join("") + "<span class=\"sources-cell-more\" title=\"" + escapeHtml(labels.slice(5).join(", ")) + "\">+" +
        String(walk.length - 5) + "</span></span><span class=\"badge badge-next-stream\">Own order</span></button>"),
      "the joiner, a full run of icons in walk order, the count titled with the rest, and the badge after the run");
      assert.ok(html.includes("aria-label=\"Sources for CNN: " + labels.map((label) => escapeHtml(label)).join(", ") + "\""), "the label names every source");
      assert.equal(getServiceMeta().get(getServiceTagForChannel("cnn"))?.domain, undefined, "precondition: Channel Website has no domain of its own");

      const websiteIcon = escapeHtml(DOMAIN_CONFIG[getSourceDomain("cnn")]?.iconUrl ?? "");

      assert.ok(websiteIcon, "precondition: the website's site row declares an icon");
      assert.ok(html.includes(" data-domain=\"" + getSourceDomain("cnn") + "\" data-icon-url=\"" + websiteIcon + "\" data-logo-only>" +
        escapeHtml(labels[2] ?? "") + "</span>"), "so the website's icon draws its own URL's domain and the icon its site row declares");
    } finally {

      setServiceOrder([]);
    }
  });

  test("a run holds each source that follows up to its length with no count, and a walk of one source shows neither joiner nor run", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    try {

      const five = listCnn(5);

      assert.equal(five.length, 5, "precondition: the walk fills the run exactly");
      assert.ok(cnnCell().includes("<span class=\"sources-cell-icons\">" + five.slice(1).map(iconOf).join("") + "</span>"), "a full run of icons and no count");

      const two = listCnn(1);

      assert.equal(two.length, 2, "precondition: the website leads a list leaving it out");
      assert.ok(cnnCell().includes("<span class=\"sources-cell-icons\">" + iconOf(two[1] ?? "") + "</span>"), "one icon follows the head");

      assert.equal(listCnn(0).length, 1, "precondition: no list walks the head alone");
      assert.ok(cnnCell().includes("class=\"provider-display\""), "the head is named");
      assert.doesNotMatch(cnnCell(), /sources-cell-more|sources-cell-icons/, "and nothing follows it");
    } finally {

      setServiceOrder([]);
    }
  });

  test("with a list saved a source that probably cannot play moves to the end of the run, the cell naming first the source a tune tries first", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    try {

      const ranked = listCnn(5);

      assert.equal(ranked[0], "cnn-cox", "precondition: the rank's head is the Cox source");
      markSignInNeedsLogin({ id: "cox", kind: "signIn" });

      const walk = getTuneWalk("cnn");
      const labels = walk.map((sourceKey) => escapeHtml(getSourceLabel(sourceKey) ?? ""));

      assert.deepEqual(walk, [ ...ranked.slice(1), ranked[0] ], "precondition: the head of the rank needs a login and moves to the end of the walk");
      assert.ok(cnnCell().includes("<span class=\"sources-cell-icons\">" + walk.slice(1).map(iconOf).join("") + "</span>"), "the run follows the walk, the head last");
      assert.ok(cnnCell().includes("aria-label=\"Sources for CNN: " + labels.join(", ") + "\""), "and the label names the walk in its order");
    } finally {

      setServiceOrder([]);
    }
  });

  test("with automatic ranking on, a walk of several sources closes the cell with Ranked automatically after Own order, and a walk of one carries none", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const ranking = CONFIG.channels.automaticRanking;

    try {

      const walk = listCnn(3);

      await mutateChannels((data) => {

        promoteSource(data, "cnn", walk[0] ?? "");
      });
      CONFIG.channels.automaticRanking = true;

      assert.ok(cnnCell().endsWith("<span class=\"badge badge-next-stream\">Own order</span><span class=\"badge badge-tag\">Ranked automatically</span></button>"),
        "the badge follows Own order at the cell's end");

      listCnn(0);

      assert.equal(cnnCell().includes("Ranked automatically"), false, "a walk of one source has nothing to order");
    } finally {

      CONFIG.channels.automaticRanking = ranking;
      setServiceOrder([]);
    }
  });
});

describe("generateChannelRowHtml - the number, station ID and tags cells", () => {

  test("each cell keeps its attributes and holds a button a screen reader reads by its field, its channel and its value, with the action on the cell for a " +
    "number or a station ID and on the button for tags", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["filled-channel"] = { channelNumber: 5, name: "A & B", stationId: "12345", tags: [ "Documentary", "Local" ], url: "https://example.test/filled" };
      data.channels["empty-channel"] = { name: "Plain", url: "https://example.test/empty" };
    });

    const cell = (row: string, cssClass: string): string => new RegExp("<td class=\"" + cssClass + " [^\"]*\"[^>]*>(?:(?!</td>).)*</td>", "u").exec(row)?.[0] ?? "";
    const filled = generateChannelRowHtml("filled-channel");
    const empty = generateChannelRowHtml("empty-channel");
    const tagsAction = " data-click-action=\"" + ACTIONS.toggleInlineTagDropdown + "\"";

    // A number or station ID cell carries its action and its button none, while the tags cell's button carries the action, since that button is the invoker of
    // the tag menu every row shares and the cell carries none of its own.
    for(const [ row, cssClass, opening, label, buttonAction, content ] of [
      [ filled, "col-chnum", "data-value=\"5\" data-click-action=\"" + ACTIONS.startInlineEdit + "\"", "Channel number for A &amp; B: 5", "", "5" ],
      [ filled, "col-stationid", "data-value=\"12345\" data-click-action=\"" + ACTIONS.startInlineEdit + "\"", "Station ID for A &amp; B: 12345", "", "12345" ],
      [ filled, "col-tags", "data-tags=\"Documentary,Local\"", "Tags for A &amp; B: Documentary, Local", tagsAction, null ],
      [ empty, "col-chnum", "data-value=\"\" data-click-action=\"" + ACTIONS.startInlineEdit + "\"", "Channel number for Plain: none", "", null ],
      [ empty, "col-stationid", "data-value=\"\" data-click-action=\"" + ACTIONS.startInlineEdit + "\"", "Station ID for Plain: none", "", null ],
      [ empty, "col-tags", "data-tags=\"\"", "Tags for Plain: none", tagsAction, null ]
    ] as const) {

      const html = cell(row, cssClass);
      const button = /<button [^>]*>/u.exec(html)?.[0] ?? "";

      assert.ok(html.includes(opening + "><button "), "the " + cssClass + " cell keeps the attributes the row names for it, its button opening its content");
      assert.equal(/^<td [^>]*data-click-action=/u.test(html), buttonAction === "", "the " + cssClass + " cell carries an action only where its button carries none");
      assert.equal(button, "<button type=\"button\" class=\"editable-cell-button\" aria-label=\"" + label + "\"" + buttonAction + ">", "the " + cssClass +
        " button reads " + label + " and carries the action the row names for it");
      assert.ok(html.endsWith("</button></td>"), "the button holds the whole of the cell's content");

      if(content) {

        assert.ok(html.includes(button + content + "</button>"), "and shows the cell's value");
      }
    }

    assert.ok(cell(empty, "col-chnum").includes("<span class=\"text-muted\">&ndash;</span></button>"), "an empty cell shows its muted dash inside the button");
  });
});

describe("generateChannelRowHtml - Profile column explicit vs auto-resolved branch", () => {

  test("an explicit channel.profile renders the Profile cell as the profile name verbatim, without the (auto) marker or muted styling", async () => {

    /* The Profile column has two rendering branches (table.ts). When channel.profile is set, the explicit branch emits a bare <td> whose content is the profile
     * name run through escapeHtml - no wrapping span, no "(auto)" suffix, no text-muted class. The auto-resolved branch (no explicit profile) instead wraps the
     * derived service label in <span class="text-muted">Label (auto)</span>. This test asserts the explicit branch so a regression that accidentally routed an
     * explicit assignment through the muted/auto styling - visually implying "we guessed this" when the operator set it deliberately - is caught.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed a user channel that names a REAL builtin profile explicitly. "standard" is an existing SITE_PROFILES entry, so this resolves to a real profile
    // and exercises the explicit branch (channel.profile truthy) rather than the auto-resolved fallback.
    await mutateChannels((data) => {

      data.channels["explicit-profile-channel"] = { name: "Explicit", profile: "standard", url: "https://example.test/explicit" };
    });

    const displayRow = generateChannelRowHtml("explicit-profile-channel");

    // Isolate the Profile column cell (col-profile). The explicit branch emits a single-line <td> with the escaped profile name and no child <span>.
    const profileCell = displayRow.split("\n").find((line) => line.includes("class=\"col-profile\""));

    assert.ok(profileCell, "the Profile column cell must be present in the display row");

    // The cell content is the profile name verbatim, closing directly with </td> - the explicit branch does not wrap it in a span.
    assert.match(profileCell, />standard<\/td>/, "the explicit profile name renders verbatim as the Profile cell content");

    // Distinct from the auto-resolved branch: neither the "(auto)" suffix nor the muted styling appears on an explicit assignment.
    assert.equal(profileCell.includes("(auto)"), false, "an explicit profile must not carry the (auto) marker the auto-resolved branch appends");
    assert.equal(profileCell.includes("text-muted"), false, "an explicit profile must not carry the text-muted styling the auto-resolved branch applies");
  });
});

describe("generateChannelRowHtml - the login and health icons open the panels", () => {

  // Reads one of a row's panel icons, its opening tag.
  const icon = (row: string, name: "health" | "login"): RegExpExecArray => {

    const match = new RegExp("<button ([^>]*btn-icon-" + name + "[^>]*)>").exec(row);

    assert.ok(match, "the row holds the " + name + " icon");

    return match;
  };

  test("each icon is a button with a static aria-haspopup, its channel's name in its label, its action, and its channel's key", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const row = generateChannelRowHtml("abc");
    const login = icon(row, "login")[1] ?? "";
    const health = icon(row, "health")[1] ?? "";

    assert.match(login, /aria-haspopup="dialog"/);
    assert.match(login, /aria-label="Login status for ABC"/);
    assert.match(login, new RegExp("data-click-action=\"" + ACTIONS.toggleChannelLoginPanel + "\" data-channel-key=\"abc\""));
    assert.match(health, /aria-haspopup="dialog"/);
    assert.match(health, /aria-label="Health for ABC"/);
    assert.match(health, new RegExp("data-click-action=\"" + ACTIONS.toggleChannelHealthPanel + "\" data-channel-key=\"abc\""));
    assert.match(health, /title="Not yet tuned\."/, "the health title keeps today's sentence for a channel with a source");
    assert.doesNotMatch(row, /aria-expanded/, "a client-set state on a row's control would not survive a rebuild, so the row carries none");
  });

  test("a disabled channel keeps a placeholder in each icon's place, so the columns stay aligned", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const disabled = CONFIG.channels.disabledPredefined;

    CONFIG.channels.disabledPredefined = ["abc"];

    try {

      const row = generateChannelRowHtml("abc");

      assert.equal(row.match(/<span class="btn-icon-placeholder"><\/span>/g)?.length, 2, "each place holds a placeholder");
      assert.doesNotMatch(row, /btn-icon-(login|health)/, "and neither icon renders");
    } finally {

      CONFIG.channels.disabledPredefined = disabled;
    }
  });

  test("a channel with every listed source off says so, and one on no listed service says that", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["sling-only"] = { name: "Sling Only", url: "https://watch.sling.com/watch/one" };
      data.channelSources["cnn"] = { off: [ "cnn", "cnn-hulu" ] };
    });

    setServiceOrder([ "direct", "hulu" ]);

    try {

      assert.match(icon(generateChannelRowHtml("cnn"), "health")[1] ?? "", /title="Every source is off, so this channel has no available sources\."/);
      assert.match(icon(generateChannelRowHtml("sling-only"), "health")[1] ?? "",
        /title="None of this channel&#39;s services is on your list, so it has no available sources\."/);
    } finally {

      setServiceOrder([]);
    }
  });

  test("the health title names the source a success played on, a failure names none, and the login title names the source the record names", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const first = getTuneWalk("abc")[0] ?? "abc";
    const label = getSourceLabel(first) ?? "";
    const channel = getResolvedChannel(first);

    assert.ok(channel, "precondition: the first source resolves");
    markSourcePlayed("abc", { channel, domain: getSourceDomain(first), source: first }, null);

    const success = generateChannelRowHtml("abc");

    assert.match(icon(success, "health")[1] ?? "", new RegExp("title=\"Last tune succeeded via " + escapeHtml(label) + " "), "a success names where it played");
    assert.match(icon(success, "login")[1] ?? "", new RegExp("title=\"Click to log in to this channel&#39;s sources\\. " + escapeHtml(label) + " "),
      "the login title names the source the record names");

    markSourceFailed("abc", { channel, domain: getSourceDomain(first), source: first }, "failed");

    assert.match(icon(generateChannelRowHtml("abc"), "health")[1] ?? "", /title="Last tune failed just now\."/, "a failure names no source");
  });
});

describe("generateServicesLink", () => {

  // Reads what the link's icon strip holds.
  const iconStrip = (html: string): string => /<span class="services-link-icons">(.*?)<\/span><\/a>/.exec(html)?.[1] ?? "";

  test("with no list saved the link reads Services alone, and the note hides at zero", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const html = generateServicesLink();

    assert.match(html, /<a class="btn btn-secondary btn-sm toolbar-icon-btn" href="#channels\/services" title="Rank your streaming services"><span>Services<\/span>/);
    assert.equal(iconStrip(html), "", "a list not chosen lists nothing");
    assert.match(html, /<span class="services-link-note" id="own-order-note" hidden>/);
  });

  test("the link draws the first six listed services' icons alone, Channel Website as the globe, a tag no store names as its text", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    setServiceOrder([ "hulu", "direct", "gone-service", "sling", "yttv", "cox", "fios", "xfinity" ]);

    try {

      const strip = iconStrip(generateServicesLink());
      const spans = Array.from(strip.matchAll(/<span class="provider-display"([^>]*)>([^<]*)<\/span>/g),
        ([ , attrs, name ]) => ({ attrs: attrs ?? "", name: name ?? "" }));

      assert.deepEqual(spans.map(({ name }) => name), [ "Hulu", "gone-service", "Sling TV", "YouTube TV", "Cox Contour TV" ], "the first six, less the globe's place");
      assert.ok(spans.every(({ attrs }) => attrs.includes("data-logo-only")), "each span asks the icon pass for its icon alone");
      assert.equal((strip.match(/class="provider-generic-icon"/g) ?? []).length, 1, "Channel Website takes the globe");
      assert.ok(strip.indexOf("Hulu") < strip.indexOf("provider-generic-icon"), "in its place on the list");
    } finally {

      setServiceOrder([]);
    }
  });

  test("the note counts the channels holding an order of their own", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { off: ["abc"] };
    });

    assert.match(generateServicesLink(), /<span class="services-link-note" id="own-order-note">1 channel has its own order<\/span>/);

    await mutateChannels((data) => {

      data.channelSources["cnn"] = { first: ["cnn-hulu"] };
    });

    assert.match(generateServicesLink(), /<span class="services-link-note" id="own-order-note">2 channels have their own order<\/span>/);
  });

  test("a list answer, a reset and a restore each carry the link", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { off: ["abc"] };
    });

    const saved = await postJson(app, "/config/service-order", { services: [ "direct", "hulu" ] });

    try {

      assert.match(String(saved.body["linkHtml"]), /data-logo-only>Hulu<\/span>/, "the list's answer draws the list it wrote");

      const reset = await postJson(app, "/config/channels/reset-sources", {});

      assert.match(String(reset.body["linkHtml"]), /own-order-note" hidden/, "the reset's answer holds the note it hid");

      const restored = await postJson(app, "/config/channels/restore-sources", { channelSources: reset.body["previous"] });

      assert.match(String(restored.body["linkHtml"]), /1 channel has its own order/, "the restore's answer holds the note it brought back");
    } finally {

      await postJson(app, "/config/service-order", { services: [] });
    }
  });
});

describe("the login panel a row opens", () => {

  // Reads a panel's rows, each as its opening button attributes, the state words and the button's text.
  const panelRows = (html: string): { attrs: string; label: string; state: string }[] => Array.from(
    html.matchAll(/<span class="login-alert-words[^"]*">([^<]*)<\/span><span class="login-alert-actions"><button ([^>]*)>([^<]*)<\/button>/g),
    ([ , state, attrs, label ]) => ({ attrs: attrs ?? "", label: label ?? "", state: state ?? "" }));

  // Saves as the service list the services the rows read a source of, so each such source is one a tune can use and the panel lists it, for the row's length.
  const listServices = (t: { readonly after: (fn: () => void) => void }, tags: readonly string[] = [ "direct", "cox", "disneyplus", "hulu", "sling" ]): void => {

    setServiceOrder(tags);
    t.after(() => { setServiceOrder([]); });
  };

  // Reads the service a row's button logs in to, by the label its aria-label names.
  const loginLabel = ({ attrs }: { attrs: string }): string => /aria-label="Log in to ([^"]*)"/.exec(attrs)?.[1] ?? "";

  test("lists only the sources a tune of the channel can use", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    listServices(t, [ "direct", "hulu" ]);

    const labels = panelRows(generateLoginPanel("cnn")).map(loginLabel);

    assert.deepEqual(labels, [ "CNN.com", "Hulu" ], "the website and Hulu, the services the list holds, and no source on a service it leaves out");
  });

  test("lists the channel's website first, then every other source alphabetically by its label, whatever order the services are ranked in", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The channel's own key sits on Sling TV, its sources sort Sling TV, Hulu, then the website by key, and the website's label sorts after both services, so
    // neither the list's rank, the keys nor the labels alone give the order.
    await mutateChannels((data) => {

      data.channels["panel-order"] = { name: "Panel Order", url: "https://watch.sling.com/1/channel/panel-order/watch" };
      data.channels["panel-order-b"] = { canonicalKey: "panel-order", name: "Panel Order", url: "https://www.hulu.com/watch/panel-order" };
      data.channels["panel-order-c"] = { canonicalKey: "panel-order", name: "Panel Order", url: "https://www.zebra.test/panel-order" };
    });

    listServices(t, [ "sling", "hulu", "direct" ]);

    assert.deepEqual(panelRows(generateLoginPanel("panel-order")).map(loginLabel), [ "zebra.test", "Hulu", "Sling TV" ],
      "the website leads though the list ranks it last and its label sorts last, then Hulu and Sling TV by their labels");
  });

  test("leaves out a source the channel switched off, and lists the first source alone while no service list is saved", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    listServices(t, [ "direct", "hulu", "sling" ]);

    await mutateChannels((data) => {

      data.channelSources["cnn"] = { off: ["cnn-sling"] };
    });

    assert.deepEqual(panelRows(generateLoginPanel("cnn")).map(loginLabel), [ "CNN.com", "Hulu" ], "the switched-off Sling TV source is left out");

    setServiceOrder([]);

    assert.equal(panelRows(generateLoginPanel("cnn")).length, 1, "with no list saved a tune uses its first source alone, and so does the panel");
  });

  test("the row's login icon reads the first usable source when its record names one the panel leaves out, and a row with no usable source holds a blank",
    async (t) => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);
      listServices(t, [ "direct", "hulu", "sling" ]);

      const channel = getResolvedChannel("cnn-sling");

      assert.ok(channel, "precondition: the Sling TV source resolves");
      markSourcePlayed("cnn", { channel, domain: getSourceDomain("cnn-sling"), source: "cnn-sling" }, null);
      listServices(t, [ "direct", "hulu" ]);

      assert.match(generateChannelRowHtml("cnn"), /class="btn-icon btn-icon-login[^"]*" title="Click to log in to this channel&#39;s sources\. CNN\.com /,
        "the icon names the head of the rank once Sling TV leaves the list, as the panel lists it");

      await mutateChannels((data) => {

        data.channelSources["cnn"] = { off: [ "cnn", "cnn-hulu" ] };
      });

      assert.doesNotMatch(generateChannelRowHtml("cnn"), /btn-icon-login/, "a row with no usable source holds no login icon");
    });

  test("the route answers a heading and a row per usable source, unstored, and refuses a channel the list does not hold", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    listServices(t);

    const app = await bootApp(ctx);
    const answer = await fetch(app.urlFor("/config/channels/abc/login-panel"));
    const body = await answer.json() as { panelHtml: string; success: boolean };

    assert.equal(answer.status, 200);
    assert.equal(answer.headers.get("cache-control"), "no-store", "the answer is each source's login as it stands, so no cache holds it");
    assert.match(body.panelHtml, /Login for ABC's Sources/);
    assert.equal(panelRows(body.panelHtml).length, (body.panelHtml.match(/login-alert-row/g) ?? []).length, "each row carries its state and its button");
    assert.ok(panelRows(body.panelHtml).length > 1, "the catalog channel has several sources");

    const refused = await fetch(app.urlFor("/config/channels/no-such-channel/login-panel"));

    assert.equal(refused.status, 404);
    assert.equal((await refused.json() as { error: string }).error, "Only a channel in the channel list has a login panel.");
  });

  test("each state reads in its row, with Log in again when verified", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    listServices(t);

    markSignInVerified({ id: "hulu", kind: "signIn" });
    markSignInNeedsLogin({ id: "sling", kind: "signIn" });

    const html = generateLoginPanel("cnn");
    const rowOf = (service: string): { attrs: string; label: string; state: string } | undefined => panelRows(html).find(({ attrs }) => attrs.includes("data-service=\"" +
      service + "\""));

    assert.equal(rowOf("hulu")?.state, "Verified");
    assert.equal(rowOf("hulu")?.label, "Log in again");
    assert.equal(rowOf("sling")?.state, "Needs login");
    assert.equal(rowOf("sling")?.label, "Log in");
    assert.equal(rowOf("cox")?.state, "Not yet verified");
    assert.equal(rowOf("cox")?.label, "Log in");
  });

  test("a provider's button names its service and any other names the source's URL, each closing the panel, never naming the channel for a login", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    listServices(t);

    const rows = panelRows(generateLoginPanel("cnn"));
    const website = rows.find(({ attrs }) => attrs.includes(ACTIONS.startSourceLogin));
    const provider = rows.find(({ attrs }) => attrs.includes("data-service=\"hulu\""));

    assert.match(website?.attrs ?? "", /data-url="https:\/\/www\.cnn\.com\/videos\/cnn"/, "a channel website logs in at its own URL");
    assert.match(website?.attrs ?? "", /aria-label="Log in to CNN\.com"/);
    assert.match(provider?.attrs ?? "", new RegExp("data-click-action=\"" + ACTIONS.startServiceLogin + "\""), "a provider logs in through its service");
    assert.match(provider?.attrs ?? "", /aria-label="Log in to Hulu"/);

    for(const { attrs } of rows) {

      assert.match(attrs, / popovertarget="channel-source-panel" popovertargetaction="hide"$/, "each button closes the panel, so the login box is not left beneath it");
    }
  });

  test("a row of the sign-in rows table logs in through its service, as a provider does", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    listServices(t);

    // Disney+ is a sign-in row with no tuning module, so its source's button names the service, whose start page the server chooses, and no URL.
    const disneyPlus = panelRows(generateLoginPanel("espn")).find(({ attrs }) => attrs.includes("data-service=\"disneyplus\""));

    assert.ok(disneyPlus, "the ESPN panel holds its Disney+ source's row");
    assert.match(disneyPlus.attrs, new RegExp("data-click-action=\"" + ACTIONS.startServiceLogin + "\""), "the row logs in through its service");
    assert.doesNotMatch(disneyPlus.attrs, /data-url=/, "and names no URL of its own");
    assert.match(disneyPlus.attrs, /aria-label="Log in to Disney\+"/);
  });

  test("a URL with no service behind it reads as tracked by nothing, and the original it sits beside reads its own state", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
    });

    markSignInVerified({ domain: "cnn.com", kind: "site" });
    markSignInVerified({ domain: "example.test", kind: "site" });
    markSignInVerified({ id: "hulu", kind: "signIn" });

    assert.equal(describeSourceLogin("cnn").status, "untracked", "a custom source is tracked by nothing, whatever its site holds");
    assert.equal(describeSourceLogin("cnn:predefined").status, "verified", "the original keeps its site's state");
    assert.equal(describeSourceLogin("cnn-hulu").status, "verified");

    const rows = panelRows(generateLoginPanel("cnn"));

    assert.deepEqual(rows.filter(({ state }) => state === "No login tracked").map(({ label }) => label), ["Log in"],
      "the custom source alone says so, and offers a login");
    assert.match(generateLoginPanel("cnn"), /data-url="https:\/\/example\.test\/my-cnn"/, "its button names the URL the user entered");
  });

  test("a channel the user added reads as tracked by nothing on no service, and as its service's state on a service", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["my-channel"] = { name: "My Channel", url: "https://example.test/mine" };
      data.channels["my-hulu"] = { name: "My Hulu", url: "https://www.hulu.com/mine" };
    });

    markSignInVerified({ domain: "example.test", kind: "site" });
    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    assert.equal(describeSourceLogin("my-channel").status, "untracked", "its URL has no service behind it, whatever its site holds");
    assert.equal(describeSourceLogin("my-hulu").status, "needsLogin", "a service stands behind this one");
    assert.deepEqual(panelRows(generateLoginPanel("my-channel")).map(({ state }) => state), ["No login tracked"]);
    assert.deepEqual(panelRows(generateLoginPanel("my-hulu")).map(({ state }) => state), ["Needs login"]);
  });

  test("a source added through Browse reads its service's state, verified and needing login, as the row's icon does when it leads", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["ahc"] = { first: ["ahc-hulu"] };
      data.channels["ahc-hulu"] = { canonicalKey: "ahc", name: "AHC", url: "https://www.hulu.com/watch/ahc" };
    });

    const stateOfHulu = (): string | undefined => panelRows(generateLoginPanel("ahc")).find(({ attrs }) => attrs.includes("data-service=\"hulu\""))?.state;

    assert.equal(describeSourceLogin("ahc-hulu").status, "notVerified", "no login is recorded yet");
    assert.equal(stateOfHulu(), "Not yet verified");

    markSignInVerified({ id: "hulu", kind: "signIn" });

    assert.equal(describeSourceLogin("ahc-hulu").status, "verified");
    assert.equal(stateOfHulu(), "Verified");
    assert.match(generateChannelRowHtml("ahc"), /class="btn-icon btn-icon-login health-success"/, "the row's icon agrees");

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    assert.equal(describeSourceLogin("ahc-hulu").status, "needsLogin");
    assert.equal(stateOfHulu(), "Needs login");
    assert.match(generateChannelRowHtml("ahc"), /class="btn-icon btn-icon-login health-failed"/, "the row's icon agrees");
  });

  /**
   * Reads a row's login icon: its class and its title.
   * @param key - The channel key.
   * @returns What the icon shows.
   */
  function loginIcon(key: string): { className: string; title: string } {

    const icon = /<button type="button" class="(btn-icon btn-icon-login[^"]*)" title="([^"]*)"/.exec(generateChannelRowHtml(key));

    assert.ok(icon, "the row renders a login icon for " + key);

    return { className: icon[1] ?? "", title: icon[2] ?? "" };
  }

  // A title's first sentence, and all of one for a source no login is tracked for.
  const LOGIN_ACTION = "Click to log in to this channel&#39;s sources.";

  test("a channel the user added on a service reads its service's state on the row's login icon, in color and in title, as the panel does", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["my-hulu"] = { name: "My Hulu", url: "https://www.hulu.com/mine" };
    });

    assert.equal(describeSourceLogin("my-hulu").status, "notVerified");
    assert.deepEqual(loginIcon("my-hulu"), { className: "btn-icon btn-icon-login", title: LOGIN_ACTION + " Hulu not yet verified." });

    markSignInVerified({ id: "hulu", kind: "signIn" });

    assert.equal(describeSourceLogin("my-hulu").status, "verified");
    assert.equal(loginIcon("my-hulu").className, "btn-icon btn-icon-login health-success");
    assert.ok(loginIcon("my-hulu").title.startsWith(LOGIN_ACTION + " Hulu verified "));

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    assert.equal(describeSourceLogin("my-hulu").status, "needsLogin");
    assert.equal(loginIcon("my-hulu").className, "btn-icon btn-icon-login health-failed");
    assert.ok(loginIcon("my-hulu").title.startsWith(LOGIN_ACTION + " Hulu needs login (detected "));
  });

  test("a source no login is tracked for leaves the row's login icon with no color and a title ending after its first sentence, whatever its site holds", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
      data.channels["my-channel"] = { name: "My Channel", url: "https://example.test/mine" };
    });

    markSignInVerified({ domain: "cnn.com", kind: "site" });
    markSignInVerified({ domain: "example.test", kind: "site" });

    const untracked = { className: "btn-icon btn-icon-login", title: LOGIN_ACTION };

    assert.equal(describeSourceLogin("cnn").status, "untracked");
    assert.deepEqual(loginIcon("cnn"), untracked, "a custom source leading the channel");
    assert.equal(describeSourceLogin("my-channel").status, "untracked");
    assert.deepEqual(loginIcon("my-channel"), untracked, "a channel the user added on no service");

    markSignInNeedsLogin({ domain: "example.test", kind: "site" });

    assert.deepEqual(loginIcon("cnn"), untracked, "a flagged site colors no icon a source it tracks nothing for leads");
  });

  test("the row's login icon reads the source the next tune tries first, so a source named ahead of a custom one speaks for the row", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
      data.channelSources["cnn"] = { first: ["cnn:predefined"] };
    });

    markSignInNeedsLogin({ domain: "cnn.com", kind: "site" });

    assert.equal(describeSourceLogin("cnn:predefined").status, "needsLogin");
    assert.equal(loginIcon("cnn").className, "btn-icon btn-icon-login health-failed");
  });
});

describe("the service map a table render reads", () => {

  // Every service map walks the domain table once, so the walks of it are what a render's maps cost.
  const countWalks = (entries: Mock<typeof Object.entries>): number => entries.mock.calls.filter((call) => call.arguments[0] === DOMAIN_CONFIG).length;

  test("a patch builds one map however many rows it renders, and a page's rows share one", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const keys = getChannelListing().map(({ key }) => key);

    assert.ok(keys.length > 10, "precondition: the catalog gives each surface many rows");

    const entries = t.mock.method(Object, "entries");

    buildChannelTablePatch(keys);

    assert.equal(countWalks(entries), 1, "the patch builds one map");

    entries.mock.resetCalls();
    generateChannelsPanel();

    assert.ok(countWalks(entries) < keys.length, "the rows of a page share one map, whatever the page's other surfaces each read");
  });
});

describe("generateChannelEditor - the tabs and the source rows", () => {

  // Reads the source keys of a form's rows, in their order. The template holds a row the form does not until a press places it.
  const rowKeysOf = (editor: string): string[] => Array.from(editor.replace(/<template[\s\S]*<\/template>/, "")
    .matchAll(/<li class="source-row[^"]*" data-source-key="([^"]*)"/g), ([ , key ]) => key ?? "");

  // Reads one row's markup out of a form.
  const rowOf = (editor: string, key: string): string => {

    const start = editor.indexOf("data-source-key=\"" + key + "\"");

    assert.ok(start >= 0, "the form holds a row for " + key);

    return editor.slice(start, editor.indexOf("</li>", start));
  };
  const DOT = "<span class=\"modified-dot\"";

  test("the head names the channel, its key and its health, Details lays identity flat, and Sources holds a row per source, every panel in the document", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    setServiceOrder([ "direct", "hulu", "cox" ]);

    try {

      const editor = generateChannelEditor("abc", getProfiles());

      assert.match(editor, /data-editor-title="Edit ABC"/);
      assert.ok(editor.includes("Key: abc"));
      assert.ok(editor.includes("Not yet tuned."), "the head carries the row's health sentence");
      assert.ok(editor.includes(">Details</button>"));
      assert.ok(editor.includes(">Sources (3)</button>"));
      assert.match(editor, /id="edit-panel-details"/);
      assert.match(editor, /id="edit-panel-sources"/);
      assert.equal(editor.includes("advanced-toggle"), false, "the editor shows its fields flat");

      const details = editor.slice(editor.indexOf("id=\"edit-panel-details\""), editor.indexOf("id=\"edit-panel-sources\""));

      for(const label of [ "Display Name", "Channel Number", "Station ID", "Guide Title", "Logo URL", "Include in HDHomeRun/Plex Lineup", "Force capture" ]) {

        assert.ok(details.includes(label), label + " stands on Details");
      }

      assert.equal(details.includes("Stream URL"), false, "a binding field stands in its source's row");
      assert.ok(details.indexOf("sources-summary") < details.indexOf("Display Name"), "Details opens with the summary");
      assert.ok(details.includes("ABC.com, then Hulu, then Cox Contour TV"));
      assert.ok(details.includes("Manage Sources"));
      assert.deepEqual(rowKeysOf(editor), [ "abc", "abc-hulu", "abc-cox" ]);

      const hulu = rowOf(editor, "abc-hulu");

      assert.ok(hulu.includes("data-default-rank=\"1\""));
      assert.ok(hulu.includes("data-label=\"Hulu\""));
      assert.ok(hulu.includes("<input type=\"hidden\" name=\"order\" value=\"abc-hulu\">"));
      assert.match(hulu, /name="on" value="abc-hulu" aria-label="Use Hulu for ABC" checked/);
      assert.ok(hulu.includes("name=\"url:abc-hulu\""));
      assert.ok(hulu.includes("name=\"profile:abc-hulu\""));
      assert.ok(hulu.includes("name=\"channelSelector:abc-hulu\""));
      assert.ok(hulu.includes("list=\"edit-abc-hulu-selectorList\""));
      assert.ok(editor.includes("Next Tune Tries"));
      assert.ok(editor.includes("ABC.com \u2192 Hulu \u2192 Cox Contour TV"));
      assert.match(editor, /<form[^>]* novalidate/);
    } finally {

      setServiceOrder([]);
    }
  });

  test("with no list saved Next Tune Tries and the summary name the head alone, and a list with every source off says nothing is left", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const noList = generateChannelEditor("abc", getProfiles());

    assert.match(noList, /data-has-list="false"/);
    assert.match(noList, /source-next-tune-walk">ABC\.com</, "no list means no fallback, so the head alone is named");
    assert.match(noList, /sources-summary-walk">ABC\.com</);

    setServiceOrder([ "direct", "hulu" ]);

    try {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { off: [ "abc", "abc-hulu" ] };
      });

      const allOff = generateChannelEditor("abc", getProfiles());

      assert.ok(allOff.includes("Nothing. Every source is off, so this channel has no available sources and leaves your playlist."));
      assert.ok(allOff.includes("No available sources"));
      assert.ok(allOff.includes("Every source is off, so this channel has no available sources."), "the head says why");
    } finally {

      setServiceOrder([]);
    }
  });

  test("a channel on no listed service has no rows, says so, and names the service to check", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["solo-sling"] = { name: "Solo", url: "https://watch.sling.com/solo" };
    });

    setServiceOrder([ "direct", "hulu" ]);

    try {

      const editor = generateChannelEditor("solo-sling", getProfiles());

      assert.deepEqual(rowKeysOf(editor), []);
      assert.ok(editor.includes(">Sources (0)</button>"));
      assert.ok(editor.includes("None of this channel&#39;s services is on your list, so it has no available sources."));
    } finally {

      setServiceOrder([]);
    }
  });

  test("each row's chip and detail read its source's login, a custom source reads Your URL, and the original beside it is read-only", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
    });

    markSignInVerified({ id: "hulu", kind: "signIn" });
    markSignInNeedsLogin({ id: "sling", kind: "signIn" });

    const editor = generateChannelEditor("cnn", getProfiles());
    const hulu = rowOf(editor, "cnn-hulu");
    const sling = rowOf(editor, "cnn-sling");
    const cox = rowOf(editor, "cnn-cox");
    const custom = rowOf(editor, "cnn");
    const original = rowOf(editor, "cnn:predefined");

    assert.match(hulu, />Verified<\/span>/);
    assert.match(hulu, /Verified [^<]*\.</);
    assert.match(sling, />Needs login<\/span>/);
    assert.ok(sling.includes("Log in from this channel&#39;s login icon."));
    assert.match(cox, />Not yet verified<\/span>/);
    assert.ok(cox.includes("PrismCast cannot tell whether this website needs a login until a tune succeeds."));
    assert.match(custom, />Your URL<\/span>/);
    assert.ok(custom.includes("A URL you entered. It goes first by default and moves like any source."));
    assert.ok(original.includes("This is the channel&#39;s predefined source, so its values cannot change here."));
    assert.match(original, /name="url:cnn:predefined"[^>]* disabled/);
    assert.match(original, /name="profile:cnn:predefined" disabled/);
    assert.match(original, /name="channelSelector:cnn:predefined"[^>]* disabled/);
    assert.equal(original.includes("View profile reference"), false, "a field that takes nothing needs no guide to filling it");
  });

  test("with a list saved each row a tune tries last says why and carries data-demoted, and Next Tune Tries names those rows after the rest", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const website = getResolvedChannel("abc");

    assert.ok(website, "precondition: the catalog holds abc");
    recordSourceFailure({ channel: website, phrase: "did not find the channel", sourceKey: "abc" });
    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    const noList = generateChannelEditor("abc", getProfiles());

    assert.doesNotMatch(noList, /data-demoted|Failed recently|Tried last/, "with no list saved a tune tries its head alone, so no row is tried last");

    setServiceOrder([ "direct", "hulu", "yttv" ]);

    try {

      const editor = generateChannelEditor("abc", getProfiles());
      const failed = rowOf(editor, "abc");
      const login = rowOf(editor, "abc-hulu");
      const plays = rowOf(editor, "abc-yttv");

      assert.match(failed, /data-demoted/);
      assert.match(failed, />Failed recently<\/span>/, "a recent failure has a chip of its own");
      assert.ok(failed.includes("Tried last for " + String(RECENT_FAILURE_MS / 60000) + " minutes because its last try failed: it did not find the channel."),
        "and a detail naming the window and the failure's phrase");
      assert.match(login, /data-demoted/);
      assert.match(login, />Needs login<\/span>/, "a login the source needs reads the login chip");
      assert.ok(login.includes("Tried last until you log in from this channel&#39;s login icon."), "with the detail saying it is tried last until then");
      assert.doesNotMatch(plays, /data-demoted|Tried last/, "a source nothing holds back says nothing of it");
      assert.ok(editor.includes("source-next-tune-walk\">YouTube TV → ABC.com → Hulu<"), "Next Tune Tries names the held-back rows last, in their order");
      assert.ok(editor.includes("sources-summary-walk\">YouTube TV, then ABC.com, then Hulu<"), "as the summary does");
    } finally {

      setServiceOrder([]);
    }
  });

  test("a row on a service at its stream limit reads At stream limit, its detail naming a held-none mark's window or the streams PrismCast holds there", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The reader stands in for the stream registry, holding one stream on every service a limit is known for, which the learned limit below reaches.
    setServiceStreamReader({ declaredLimit: (): undefined => undefined, heldCount: (): number => 1 });
    recordStreamLimit({ domain: getSourceDomain("abc-hulu"), held: 0 });
    recordStreamLimit({ domain: getSourceDomain("abc-yttv"), held: 1 });
    setServiceOrder([ "direct", "hulu", "yttv" ]);

    try {

      const editor = generateChannelEditor("abc", getProfiles());
      const marked = rowOf(editor, "abc-hulu");
      const full = rowOf(editor, "abc-yttv");

      assert.match(marked, /data-demoted/);
      assert.match(marked, />At stream limit<\/span>/, "a service at its limit has a chip of its own");
      assert.ok(marked.includes("Tried last for " + String(HELD_NONE_MS / 60000) + " minutes after it showed its stream limit while PrismCast held no stream on it."),
        "and a held-none mark's detail names its window");
      assert.match(full, />At stream limit<\/span>/);
      assert.ok(full.includes("Tried last while PrismCast holds as many streams on it as it allows at once."), "and a learned limit's detail names the streams held");
      assert.ok(editor.includes("source-next-tune-walk\">ABC.com → Hulu → YouTube TV<"), "Next Tune Tries names the services at their limit last, in their order");
    } finally {

      setServiceOrder([]);
    }
  });

  test("a row marks only what its own entry holds: a variant shows nothing for the canonical's change, and a custom or user-keyed row nothing at all", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { channelSelector: "OWN-SELECTOR" };
      data.channels["abc-hulu"] = { canonicalKey: "abc", channelSelector: "HULU-SELECTOR" };
      data.channels["ahc-hulu"] = { canonicalKey: "ahc", channelSelector: "Mine", url: "https://www.hulu.com/watch/ahc" };
      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
    });

    const editor = generateChannelEditor("abc", getProfiles());
    const own = rowOf(editor, "abc");
    const hulu = rowOf(editor, "abc-hulu");
    const cox = rowOf(editor, "abc-cox");

    assert.ok(own.includes(DOT), "the canonical's change marks its own row");
    assert.ok(hulu.includes(DOT), "the variant's change marks its own row");
    assert.match(hulu, /name="channelSelector:abc-hulu"[^>]*data-default="ABC"/, "and its reset goes to its own catalog value");
    assert.equal(cox.includes(DOT), false, "a row holding nothing marks nothing, whatever its siblings hold");
    assert.equal(cox.includes("btn-reset"), false);

    const customized = generateChannelEditor("cnn", getProfiles());

    assert.equal(rowOf(customized, "cnn").includes(DOT), false, "a custom source has no catalog value to go back to");
    assert.equal(rowOf(customized, "cnn").includes("btn-reset"), false, "its reset would turn it back into the original");

    const browsed = rowOf(generateChannelEditor("ahc", getProfiles()), "ahc-hulu");

    assert.equal(browsed.includes(DOT), false, "a source the user added holds no change of a catalog value");
    assert.equal(browsed.includes("btn-reset"), false);
  });

  test("Revert shows for a change anywhere on the channel the catalog can undo, a variant's alone counting and a custom binding alone not", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(generateChannelEditor("abc", getProfiles()).includes("Revert to Defaults"), false);

    await mutateChannels((data) => {

      data.channels["abc-hulu"] = { canonicalKey: "abc", channelSelector: "HULU-SELECTOR" };
      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
    });

    assert.equal(generateChannelEditor("abc", getProfiles()).includes("Revert to Defaults"), true, "a variant's change alone shows it");
    assert.equal(generateChannelEditor("cnn", getProfiles()).includes("Revert to Defaults"), false, "the route refuses a custom binding alone");
  });

  test("the foot of Sources names what the rows cannot show: a channel the user added, a source the list leaves out, and the only service a channel is on", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["my-channel"] = { name: "My Channel", url: "https://example.test/mine" };
      data.channels["solo-sling"] = { name: "Solo", url: "https://watch.sling.com/solo" };
    });

    assert.ok(generateChannelEditor("my-channel", getProfiles()).includes("A channel you added. It has one source, its custom URL."));

    setServiceOrder([ "direct", "hulu" ]);

    try {

      const unlisted = getUnlistedSources("abc").map((source) => source.label);

      assert.ok(unlisted.length > 2, "precondition: the list leaves out at least three of abc's sources");
      assert.ok(generateChannelEditor("abc", getProfiles()).includes("ABC is also on " + unlisted.slice(0, -1).join(", ") + " and " + String(unlisted.at(-1)) +
        ". Check a service on the Services tab to use it here."), "the names read A, B and C, with no comma before the last");
      assert.ok(generateChannelEditor("solo-sling", getProfiles()).includes("Solo is only on Sling TV. Check Sling TV on the Services tab to use it."));
    } finally {

      setServiceOrder([]);
    }
  });

  test("Add Custom Source shows on a catalog channel with no custom source, its row a template, and a source the user added offers Remove Source", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const plain = generateChannelEditor("abc", getProfiles());

    assert.ok(plain.includes("Add Custom Source"));
    assert.equal(rowKeysOf(plain).includes("+custom"), false, "the template's row is no row of the form until a press places it");
    assert.match(plain, /<template class="source-custom-template">\n<li class="source-row" data-source-key="\+custom" data-default-rank="-1"/);
    assert.ok(rowOf(plain, "+custom").includes("Remove Source"));
    assert.equal(rowOf(plain, "+custom").includes("name=\"remove\""), false, "a row not yet saved has no removal to post");
    assert.equal(rowOf(plain, "+custom").includes("badge"), false, "its name reads the chip's words, so no chip repeats them");
    assert.ok(rowOf(plain, "+custom").includes("A URL you entered. It goes first by default and moves like any source."));
    assert.equal(rowOf(plain, "abc-hulu").includes("Remove Source"), false, "a catalog source cannot be removed");
    assert.equal(rowOf(plain, "abc").includes("Remove Source"), false);

    await mutateChannels((data) => {

      data.channels["abc-mine"] = { canonicalKey: "abc", url: "https://other.test/abc" };
      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
      data.channels["my-channel"] = { name: "My Channel", url: "https://example.test/mine" };
    });

    assert.ok(rowOf(generateChannelEditor("abc", getProfiles()), "abc-mine").includes("Remove Source"), "a source the user added can go");

    const customized = generateChannelEditor("cnn", getProfiles());

    assert.equal(customized.includes("Add Custom Source"), false, "a channel holds one custom source");
    assert.ok(rowOf(customized, "cnn").includes("Remove Source"));
    assert.ok(rowOf(customized, "cnn").includes(">Your URL<"), "a saved custom source is named by its domain, so its chip shows");
    assert.equal(rowOf(customized, "cnn:predefined").includes("Remove Source"), false, "the original cannot be removed");

    const added = generateChannelEditor("my-channel", getProfiles());

    assert.equal(added.includes("Add Custom Source"), false, "a channel the user added has no original for one to sit beside");
    assert.equal(rowOf(added, "my-channel").includes("Remove Source"), false, "its one source cannot be removed");
  });

  test("a custom source on a service the list leaves out holds the add's place, and the foot line names it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["ahc"] = { url: "https://watch.sling.com/mine" };
    });

    setServiceOrder([ "direct", "cox" ]);

    try {

      const editor = generateChannelEditor("ahc", getProfiles());

      assert.equal(rowKeysOf(editor).includes("ahc"), false, "precondition: its row is off the list");
      assert.equal(editor.includes("Add Custom Source"), false);
      assert.match(editor, /American Heroes is also on Custom \(sling\.com\)/);
    } finally {

      setServiceOrder([]);
    }
  });

  test("a source's label and the channel's name enter the row escaped", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "A <b> & \"C\"" };
    });

    const editor = generateChannelEditor("abc", getProfiles());

    assert.ok(editor.includes("data-editor-title=\"Edit A &lt;b&gt; &amp; &quot;C&quot;\""));
    assert.equal(editor.includes("A <b>"), false);
  });
});

describe("generateChannelEditor - automatic ranking in the Sources tab", () => {

  /* abc under a list of its website, Hulu and YouTube TV, the health store on a clock of its own and the stream reader the row's stub, so a band, a delivery and a
   * declared limit are whatever the row sets.
   */
  const LIST = [ "direct", "hulu", "yttv" ];
  const SIZE_1080 = { height: 1080, width: 1920 };
  const SIZE_720 = { height: 720, width: 1280 };

  // The domains the row's stub reader declares to hold one stream at a time.
  const oneStream = new Set<string>();

  // Reads the source keys of a form's rows with the tier each carries, the template's row aside.
  const tiersOf = (editor: string): [string, string][] => Array.from(editor.replace(/<template[\s\S]*<\/template>/, "")
    .matchAll(/<li class="source-row[^"]*" data-source-key="([^"]*)"([^>]*)>/g), ([ , key, attributes ]) => [ key ?? "",
    /data-ranked-tier="(\d+)"/.exec(attributes ?? "")?.[1] ?? "" ]);

  // Reads one row's markup out of a form.
  const rowOf = (editor: string, key: string): string => {

    const start = editor.indexOf("data-source-key=\"" + key + "\"");

    assert.ok(start >= 0, "the form holds a row for " + key);

    return editor.slice(start, editor.indexOf("</li>", start));
  };

  // The read a source's facts are written under: its channel and its domain as a tune of it resolves them.
  const readOf = (sourceKey: string): { channel: NonNullable<ReturnType<typeof getResolvedChannel>>; domain: string } => {

    const channel = getResolvedChannel(sourceKey);

    assert.ok(channel, "precondition: " + sourceKey + " resolves");

    return { channel, domain: getSourceDomain(sourceKey) };
  };

  // Records an outcome of a source under the binding and domain a tune of it reads.
  const record = (sourceKey: string, outcome: "failed" | "played"): void => {

    if(outcome === "played") {

      markSourcePlayed("abc", { ...readOf(sourceKey), source: sourceKey }, null);

      return;
    }

    markSourceFailed("abc", { ...readOf(sourceKey), source: sourceKey }, outcome);
  };

  // Records a source's establishment as a relay declaring the given facts, the helper's 1080p picture and bandwidth with no frame rate unless the row says otherwise.
  const relay = (sourceKey: string, facts: { readonly bandwidth?: number; readonly frameRate?: number; readonly size?: PixelSize | null } = {}): void => {

    recordSourceDelivery(sourceKey, readOf(sourceKey), { bandwidth: facts.bandwidth ?? 6000000, frameRate: facts.frameRate ?? null, mode: "native",
      size: (facts.size === undefined) ? SIZE_1080 : facts.size });
  };

  // Records a source's establishment as a capture whose first minute learned the given size.
  const capture = (sourceKey: string, size: PixelSize): void => {

    recordSourceDelivery(sourceKey, readOf(sourceKey), { mode: "capture" });
    recordDeliveredSize(sourceKey, readOf(sourceKey).domain, size);
  };

  /**
   * Runs a row over abc under the list with the row's choice stored, the health store on a test clock and the stub reader registered, and at its end clears the
   * list and the declared limits and lands the store's pending write.
   * @param choice - abc's stored choice.
   * @param body - The row, given the store's clock.
   */
  const withRanking = async (choice: ChannelSourceChoice, body: (clock: TestClock) => void): Promise<void> => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const clock = new TestClock(1700000000000);

    await loadHealthState(getDefinedSourceKeys(), clock);
    setServiceStreamReader({ declaredLimit: (domain): number | undefined => (oneStream.has(domain) ? 1 : undefined), heldCount: (): number => 0 });
    setServiceOrder(LIST);

    try {

      await mutateChannels((data) => {

        data.channelSources["abc"] = choice;
      });

      body(clock);
    } finally {

      oneStream.clear();
      setServiceOrder([]);

      // A row's advances fire the store's debounced write on the row's clock, a write nothing awaits, so the helper lands it before the context's directory goes.
      await flushHealthStateNow();
    }
  };

  test("with a list saved the select follows the Services tab or holds the channel's own choice, and every listed row carries its tier", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const noList = generateChannelEditor("abc", getProfiles());

    assert.equal(noList.includes("name=\"automaticRanking\""), false, "with no list saved no source is ranked, so the select is not drawn");
    assert.equal(noList.includes("data-ranked-tier"), false, "and no row carries a tier");
    assert.equal(noList.includes("Anchored sources keep their place."), false, "and no ranking hint is drawn");

    const switched = CONFIG.channels.automaticRanking;

    setServiceOrder(LIST);

    try {

      const following = generateChannelEditor("abc", getProfiles());

      assert.ok(following.includes("<label for=\"edit-ranking-abc\">Automatic Ranking</label>"), "the select is labelled");
      assert.match(following, /<option value="" selected>Follow the Services tab \(off\)<\/option>/, "following names the switch as it reads");
      assert.match(following, /<option value="true">On for this channel<\/option>/);
      assert.match(following, /<option value="false">Off for this channel<\/option>/);
      assert.match(following, /data-global-ranking="false"/, "the form carries the switch");
      assert.ok(following.indexOf("class=\"source-mode\"") < following.indexOf("name=\"automaticRanking\""), "the select sits under the mode line");
      assert.ok(following.indexOf("name=\"automaticRanking\"") < following.indexOf("class=\"source-rows\""), "and above the rows");

      const rankingEnd = following.indexOf("</select>", following.indexOf("id=\"edit-ranking-abc\""));

      assert.ok(following.startsWith("</select>\n<div class=\"hint\">Anchored sources keep their place.</div>\n</div>", rankingEnd),
        "the hint stands right after the select inside its row");
      assert.deepEqual(tiersOf(following), [ [ "abc", "0" ], [ "abc-hulu", "1" ], [ "abc-yttv", "1" ] ],
        "the website ranks above the services, which tie on every other key and share a tier");
      assert.match(following.slice(following.indexOf("<template")), /data-ranked-tier="0"/,
        "the row Add Custom Source places carries the tier of a source that has never established, which ties with the website's");
      assert.ok(following.includes("This channel follows your service order."), "ranking off reads the mode line as it was");

      CONFIG.channels.automaticRanking = true;

      const switchedOn = generateChannelEditor("abc", getProfiles());

      assert.match(switchedOn, /<option value="" selected>Follow the Services tab \(on\)<\/option>/);
      assert.match(switchedOn, /data-global-ranking="true"/);
      assert.ok(switchedOn.includes("PrismCast ranks this channel&#39;s sources automatically and uses your service order where they tie."));

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true, first: ["abc-yttv"], off: ["abc"] };
      });

      const own = generateChannelEditor("abc", getProfiles());

      assert.match(own, /<option value="true" selected>On for this channel<\/option>/);
      assert.ok(own.includes("PrismCast ranks this channel&#39;s sources automatically and uses this channel&#39;s own order where they tie."));
      assert.deepEqual(tiersOf(own), [ [ "abc-yttv", "1" ], [ "abc", "0" ], [ "abc-hulu", "1" ] ], "a switched-off row carries its tier too");

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: false };
      });

      const off = generateChannelEditor("abc", getProfiles());

      assert.match(off, /<option value="false" selected>Off for this channel<\/option>/);
      assert.ok(off.includes("This channel follows your service order."), "a lone choice is no order of the channel's own");
    } finally {

      CONFIG.channels.automaticRanking = switched;
      setServiceOrder([]);
    }
  });

  /* Each row turns the website off, puts Hulu ahead of YouTube TV in the user's order and gives YouTube TV the edge at one key, every earlier key tied, so
   * YouTube TV's row names the key that moved it above Hulu. The website row turns YouTube TV off and puts Hulu ahead of the website instead.
   */
  const MOVE_ROWS: readonly { readonly line: string; readonly name: string; readonly setup: () => void }[] = [

    { line: "Ranked above Hulu, which has failed some of its recent tries.", name: "the shaky band", setup: (): void => record("abc-hulu", "failed") },
    { line: "Ranked above Hulu, which failed its last tries.", name: "the failing band",
      setup: (): void => { record("abc-hulu", "failed"); record("abc-hulu", "failed"); } },
    { line: "Ranked above Hulu, which plays one stream at a time.", name: "one stream", setup: (): void => { oneStream.add(readOf("abc-hulu").domain); } },
    { line: "Ranked above Hulu: its picture has not been measured yet and it gets one try.", name: "a source that has not played", setup: (): void => relay("abc-hulu") },
    { line: "Ranked above Hulu: it streams as native HLS, and Hulu is captured.", name: "relay",
      setup: (): void => { capture("abc-hulu", SIZE_1080); relay("abc-yttv", { size: SIZE_720 }); } },
    { line: "Ranked above Hulu: it delivers 1080p, and Hulu delivers 720p.", name: "resolution",
      setup: (): void => { relay("abc-hulu", { size: SIZE_720 }); relay("abc-yttv"); } },
    { line: "Ranked above Hulu: it delivers 720p, and Hulu's picture size has not been measured yet.", name: "an unknown resolution",
      setup: (): void => { relay("abc-hulu", { size: null }); relay("abc-yttv", { size: SIZE_720 }); } },
    { line: "Ranked above Hulu: it delivers 60 frames a second, and Hulu delivers 30.", name: "frame rate",
      setup: (): void => { relay("abc-hulu", { frameRate: 30 }); relay("abc-yttv", { frameRate: 60 }); } },
    { line: "Ranked above Hulu: it delivers 30 frames a second, and Hulu's frame rate has not been measured yet.", name: "an unknown frame rate",
      setup: (): void => { relay("abc-hulu"); relay("abc-yttv", { frameRate: 30 }); } },
    { line: "Ranked above Hulu: it streams at 6 Mbps, and Hulu streams at 3 Mbps.", name: "bitrate",
      setup: (): void => { relay("abc-hulu", { bandwidth: 3000000 }); relay("abc-yttv"); } },
    { line: "Ranked above Hulu: it streams at 6 Mbps, and Hulu does not report its bitrate.", name: "an unknown bitrate",
      setup: (): void => { relay("abc-hulu", { bandwidth: 0 }); relay("abc-yttv"); } },
    { line: "Ranked above Hulu: it is the channel's own website, which has no stream limit.", name: "a channel website", setup: (): void => undefined }
  ];

  for(const row of MOVE_ROWS) {

    test("a source the ranking moved names " + row.name + " as the key that moved it, and the source it moved above names nothing", async () => {

      const website = row.name === "a channel website";

      await withRanking(website ? { automaticRanking: true, first: ["abc-hulu"], off: ["abc-yttv"] } : { automaticRanking: true, off: ["abc"] }, () => {

        row.setup();

        const editor = generateChannelEditor("abc", getProfiles());

        assert.ok(rowOf(editor, website ? "abc" : "abc-yttv").includes(escapeHtml(row.line)), row.line);
        assert.equal(rowOf(editor, "abc-hulu").includes("Ranked above"), false, "the source moved above names no move of its own");
        assert.ok(editor.includes("source-next-tune-walk\">" + (website ? "ABC.com" : "YouTube TV") + " → Hulu<"), "Next Tune Tries walks the ranked order");
      });
    });
  }

  test("a source the ranking moved above more than one source the user put above it names the nearest of them, and each move names its own", async () => {

    await withRanking({ automaticRanking: true }, () => {

      record("abc", "failed");
      record("abc", "failed");
      record("abc-hulu", "failed");

      const editor = generateChannelEditor("abc", getProfiles());

      assert.ok(editor.includes("source-next-tune-walk\">YouTube TV → Hulu → ABC.com<"), "precondition: the ranking walks the user's order backward");
      assert.ok(rowOf(editor, "abc-yttv").includes("Ranked above Hulu, which has failed some of its recent tries."),
        "YouTube TV names Hulu, the nearest source it moved above");
      assert.doesNotMatch(rowOf(editor, "abc-yttv"), /Ranked above ABC\.com/, "and not the website farther below");
      assert.ok(rowOf(editor, "abc-hulu").includes("Ranked above ABC.com, which failed its last tries."), "Hulu names the website, which it moved above");
      assert.equal(rowOf(editor, "abc").includes("Ranked above"), false, "and the website, moved above no source, names no move");
    });
  });

  test("where the ranking keeps the user's order no row names a move, though the website key decided the head", async () => {

    await withRanking({ automaticRanking: true }, () => {

      const editor = generateChannelEditor("abc", getProfiles());

      assert.ok(editor.includes("source-next-tune-walk\">ABC.com → Hulu → YouTube TV<"), "precondition: the ranking walks the user's order");
      assert.deepEqual(tiersOf(editor), [ [ "abc", "0" ], [ "abc-hulu", "1" ], [ "abc-yttv", "1" ] ], "precondition: the website key sets the website apart");
      assert.doesNotMatch(editor, /Ranked above/, "a source the user already put above every source below it names no move");
    });
  });

  test("a source below healthy carries its band's chip and a note counting the failures that set it, and a failing one its window's whole hours", async () => {

    await withRanking({ automaticRanking: true }, (clock) => {

      const hulu = (): string => rowOf(generateChannelEditor("abc", getProfiles()), "abc-hulu");

      assert.doesNotMatch(hulu(), /Shaky|Failing|Failed /, "a source with no failure carries no band");

      record("abc-hulu", "failed");

      assert.match(hulu(), /<span class="badge badge-restart">Shaky<\/span>/, "one failure reads Shaky");
      assert.ok(hulu().includes("Failed its last try."), "and its note states the one failure");

      clock.advance(3 * 60 * 60 * 1000);
      record("abc-hulu", "failed");

      assert.ok(hulu().includes("Failed its last try."), "a failure that left the window counts in neither the band nor its note");
      assert.doesNotMatch(hulu(), /Failed its last [0-9]+ tries/, "so a Shaky note never counts more than its one failure");

      record("abc-hulu", "played");
      record("abc-hulu", "failed");

      assert.ok(hulu().includes("Failed its last try."), "a play clears the failures before it from the note as from the band");

      clock.advance(90 * 60 * 1000);
      record("abc-hulu", "failed");

      assert.match(hulu(), /<span class="badge badge-restart">Failing<\/span>/, "another failure since the play reads Failing");
      assert.ok(hulu().includes("Failed its last 2 tries. Automatic ranking tries it after the others for up to 2 more hours."),
        "the note counts the band's failures, and the hours run from the newest of them");

      record("abc-hulu", "failed");
      clock.advance(61 * 60 * 1000);

      assert.ok(hulu().includes("Failed its last 2 tries. Automatic ranking tries it after the others for up to 1 more hour."),
        "the failure that left the window leaves the note's count, and one hour left reads alone");
    });
  });

  test("with ranking off a row carries its tier and no band, detail or move of the ranking's", async () => {

    await withRanking({ automaticRanking: false, off: ["abc"] }, () => {

      record("abc-hulu", "failed");
      record("abc-hulu", "failed");

      const editor = generateChannelEditor("abc", getProfiles());

      assert.doesNotMatch(editor, /Shaky|Failing|Failed its|Ranked above/, "the ranking says nothing of a channel it does not order");
      assert.deepEqual(tiersOf(editor), [ [ "abc", "0" ], [ "abc-hulu", "2" ], [ "abc-yttv", "1" ] ], "while each row carries its tier for the select");
      assert.ok(editor.includes("source-next-tune-walk\">Hulu → YouTube TV<"), "Next Tune Tries walks the user's order");
    });
  });

  test("with ranking on a channel with one source to try reads unranked, as its walk does, its row carrying no band, note or move of the ranking's", async () => {

    await withRanking({ automaticRanking: true, off: [ "abc", "abc-yttv" ] }, () => {

      record("abc-hulu", "failed");
      record("abc-hulu", "failed");

      const editor = generateChannelEditor("abc", getProfiles());

      assert.ok(editor.includes("<p class=\"source-mode\">This channel has its own order.</p>"), "a walk of one source is not ranked, so the mode line reads unranked");
      assert.doesNotMatch(rowOf(editor, "abc-hulu"), /Shaky|Failing|Failed its last/, "and Hulu's row carries no band chip or note");
      assert.doesNotMatch(editor, /Ranked above/, "and no row a move line");
    });
  });
});

describe("generateChannelsPanel - validation errors block", () => {

  test("a non-empty formErrors map renders a Validation Errors block with one HTML-escaped <li> per field", async () => {

    /* formErrors is the map generateChannelsPanel renders as its Validation Errors block. When it is non-empty the panel emits the block with a <ul> carrying
     * one <li> per entry, each rendering the field name in a <strong> and the message after it - both through escapeHtml. This asserts the count-per-field rule
     * and the escaping of BOTH positions, so a regression that dropped escaping on either the field name or the message (an XSS vector, since messages can echo
     * user input) surfaces.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Put HTML markup in BOTH the field name and the message so a regression dropping escaping on either position is caught. A second plain entry asserts the
    // one-<li>-per-field count.
    const formErrors = new Map<string, string>();

    formErrors.set("na<me>&", "Value has <script> & \"quotes\"");
    formErrors.set("url", "Must be a valid URL");

    const panel = generateChannelsPanel(undefined, undefined, undefined, formErrors);

    assert.match(panel, /<div class="error-title">Validation Errors<\/div>/, "the Validation Errors block header must be present");

    // Isolate the <ul> list so the <li> count reflects only the validation errors and not any incidental list elsewhere in the panel.
    const ulStart = panel.indexOf("Please correct the following errors:");
    const ulEnd = panel.indexOf("</ul>", ulStart);

    assert.ok((ulStart >= 0) && (ulEnd > ulStart), "the validation error list must be delimited by the intro text and its closing </ul>");

    const listBlock = panel.slice(ulStart, ulEnd);
    const itemCount = (listBlock.match(/<li>/g) ?? []).length;

    assert.equal(itemCount, formErrors.size, "exactly one <li> is rendered per formErrors entry");

    // Both the field name and the message render with entity-encoded special characters, and the raw markup must not appear anywhere in the list block.
    assert.match(listBlock, /<strong>na&lt;me&gt;&amp;<\/strong>: Value has &lt;script&gt; &amp; &quot;quotes&quot;/,
      "both the field name and the message render with entity-encoded special characters");
    assert.equal(listBlock.includes("na<me>&"), false, "the raw unescaped field name must not appear in the list block");
    assert.equal(listBlock.includes("<script>"), false, "the raw unescaped message markup must not appear in the list block");
  });
});

describe("generateChannelsPanel - channels file parse error block", () => {

  test("a malformed channels.json surfaces a Channels File Error block with the escaped path and escaped parse-error message", async () => {

    /* When the channels loader records a parse error (hasChannelsParseError() true), generateChannelsPanel renders a "Channels File Error" block that reports
     * the user-channels file path inside a <code> element and, when present, the JSON.parse error message inside a second <code> element - both through
     * escapeHtml. We write malformed JSON to channels.json BEFORE initializePersistence so the loader records the error, and we embed <, >, and & in the content
     * so the JSON.parse message (which quotes the offending input) genuinely carries markup the escape must neutralize.
     */
    await using ctx = await createIntegrationContext();

    // Write malformed content directly (bypassing the JSON-only writePersistedJson helper) so the loader hits a genuine parse failure. The embedded markup forces
    // the parse-error message to contain <, >, and & - see the escaping assertions below.
    await writeFile(pathInDataDir(ctx, "channels.json"), "{ \"channels\": <>& }", "utf8");

    await initializePersistence(ctx);

    const panel = generateChannelsPanel();

    assert.match(panel, /<div class="error-title">Channels File Error<\/div>/, "the Channels File Error block header must be present");

    // The user-channels file path renders inside a <code> element, HTML-escaped. escapeHtml is identity for a plain temp path, but comparing against it asserts the
    // escaping as the contract - a path containing markup would still be neutralized.
    const expectedPath = "<code>" + escapeHtml(getUserChannelsFilePath()) + "</code>";

    assert.ok(panel.includes(expectedPath), "the escaped channels file path must render inside a <code> element");

    // The parse-error message renders inside a <code> element, HTML-escaped. Our crafted malformed input forces the JSON.parse message to contain <, >, and &,
    // so the escape is genuinely exercised: the entity-encoded form appears and the raw (markup-bearing) message does not.
    const parseMessage = getChannelsParseErrorMessage();

    assert.ok(parseMessage, "the parse-error message must be recorded for a malformed channels file");
    assert.ok((parseMessage.includes("<") || parseMessage.includes("&")),
      "the crafted malformed input must yield a parse message containing markup so escaping is actually exercised");
    assert.ok(panel.includes("<code>" + escapeHtml(parseMessage) + "</code>"), "the escaped parse-error message must render inside a <code> element");
    assert.equal(panel.includes("<code>" + parseMessage + "</code>"), false, "the raw unescaped parse-error message must not render");
  });
});

describe("generateChannelsPanel - custom (user-defined) profile groups", () => {

  test("seeded custom profiles surface a Custom optgroup and a Custom Profiles reference category, with the no-description fallback", async () => {

    /* generateProfileDropdown and generateProfileReference are internal to table.ts (not exported), so we exercise their custom-group behavior through the
     * exported generateChannelsPanel, which composes both. getProfiles() tags a user profile that declares no category as "custom", and categorizeProfiles routes
     * it into the custom group that the dropdown renders as an <optgroup label="Custom"> and the reference renders as a "Custom Profiles" category. One seeded
     * profile carries a description; the other omits it so the "No description provided." fallback in the reference listing is exercised.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["myDescribedProfile"] = { description: "Handles a bespoke embedded player." };
      data.profiles["myBareProfile"] = {};
    });

    const panel = generateChannelsPanel();

    // The dropdown emits a Custom optgroup listing both user profiles as options.
    assert.match(panel, /<optgroup label="Custom">/, "a Custom optgroup must appear in the profile dropdown when user profiles exist");
    assert.match(panel, /<option value="myDescribedProfile"/, "the described custom profile must appear as a dropdown option");
    assert.match(panel, /<option value="myBareProfile"/, "the bare custom profile must appear as a dropdown option");

    // The profile reference emits a Custom Profiles category with a <dt>/<dd> per profile, on adjacent joined lines.
    assert.match(panel, /<h4>Custom Profiles<\/h4>/, "a Custom Profiles category must appear in the profile reference");
    assert.match(panel, /<dt>myDescribedProfile<\/dt>\n<dd>Handles a bespoke embedded player\.<\/dd>/,
      "the described custom profile lists its description in the reference");
    assert.match(panel, /<dt>myBareProfile<\/dt>\n<dd>No description provided\.<\/dd>/,
      "the bare custom profile lists the No description provided. fallback in the reference");
  });
});

describe("generateChannelsPanel - prose elements render as single lines", () => {

  test("no paragraph or definition in the panel carries a newline inside its own text", async () => {

    /* The panel is assembled as an array of lines joined with "\n", so a sentence pushed as two array elements renders with a newline through its middle. A
     * browser collapses that to a space when it lays the paragraph out, but the text a copy, a search, or a screen reader reads is broken across it, and the
     * same string placed in a title or aria-label attribute would show the break directly. Every prose element is therefore pushed as one element, however
     * many source lines its string is concatenated across.
     *
     * The check runs over the whole panel rather than the profile reference alone, so a paragraph split anywhere in the generator is caught, and it reads the
     * rendered output rather than the source, which is the only place the join actually happens.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const panel = generateChannelsPanel();
    const elements = Array.from(panel.matchAll(/<(p|dd)\b[^>]*>[\s\S]*?<\/\1>/g), (match) => match[0]);

    // Sanity: a pattern that matched nothing would make the filter below vacuously empty.
    assert.ok(elements.length > 10, "the panel should render many paragraphs and definitions (sanity check); got " + String(elements.length));

    const broken = elements.filter((element) => element.includes("\n")).map((element) => element.slice(0, 80));

    assert.deepEqual(broken, [], "no <p> or <dd> may carry a newline inside its text; offenders: " + JSON.stringify(broken));
  });
});

describe("generateChannelsPanel - the table's wrapper and the channel editor's shell", () => {

  test("the table opens directly inside its scrolling wrapper, and one empty editor shell sits outside it, with an X and no footer", async () => {

    /* The dialog holds no row and no column count, so the table carries nothing for an editor, and the shell stays empty until a channel's form lands. The form carries
     * its own footer, so the shell's content closes directly into the dialog, which is the box. The panel joins its lines with "\n", so each of these tags sits on a
     * line of its own.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const panel = generateChannelsPanel();
    const wrapperOpen = panel.indexOf("<div class=\"channel-table-wrapper\">");
    const shellOpen = panel.indexOf("<dialog id=\"channel-editor\" class=\"wizard-modal\"");
    const shell = panel.slice(shellOpen, panel.indexOf("id=\"channel-editor-content\""));

    assert.ok(panel.startsWith("<div class=\"channel-table-wrapper\">\n<table ", wrapperOpen), "the table should open directly inside the wrapper");
    assert.ok(panel.startsWith("</table>\n</div>", panel.indexOf("</table>", wrapperOpen)), "the wrapper should close right behind the table");
    assert.equal(panel.includes("colspan"), false, "no cell should span the table");
    assert.ok(shellOpen > panel.indexOf("</table>", wrapperOpen), "the shell should sit outside the table");
    assert.match(shell, /closedby="none" aria-labelledby="channel-editor-title"/, "the shell should be a dialog named by its title");
    assert.ok(shell.includes("data-click-action=\"" + ACTIONS.closeChannelEditor + "\""), "the X should run the editor's close, which asks about a changed form");
    assert.ok(panel.includes("id=\"channel-editor-content\"></div>\n</dialog>\n"), "the shell's content should be empty until a form lands, with no footer");
    assert.equal(panel.split("id=\"channel-editor\"").length, 2, "the panel should carry one shell");

    const discardOpen = panel.indexOf("<dialog id=\"channel-discard\"");
    const discard = panel.slice(discardOpen, panel.indexOf("</dialog>", discardOpen));

    assert.ok(discardOpen > shellOpen, "the discard question should sit beside the shell, after it, so it stacks over it");
    assert.match(discard, /closedby="none" aria-labelledby="channel-discard-title"/, "the question should be a dialog named by its title");
    assert.match(discard, /class="wizard-close" data-click-action="keep-editing-channel"/, "its X should keep editing");
    assert.match(discard, /data-click-action="keep-editing-channel" id="channel-discard-keep"[^>]*>Keep Editing</, "it should offer Keep Editing");
    assert.match(discard, /data-click-action="discard-channel-edits"[^>]*>Discard</, "it should offer Discard");
  });
});

describe("generateChannelsPanel - the add form's Show Advanced Options control", () => {

  test("the control is the summary of a closed details element, drawn as link text and holding a label for each state", async () => {

    // A summary is what the keyboard reaches, and the browser opens its section and states whether it is open, so the control carries no action or state of its own.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const panel = generateChannelsPanel();
    const control = /<\w+ [^>]*class="[^"]*\badvanced-toggle\b[^"]*"[^>]*>/.exec(panel)?.[0] ?? "";

    assert.equal(control, "<summary class=\"btn-link advanced-toggle\">", "the control should be a summary drawn as link text beside its own class");
    assert.ok(panel.includes("<details id=\"add-advanced\" class=\"advanced-fields\">\n" + control + "<span class=\"advanced-label-closed\">Show Advanced Options" +
      "</span><span class=\"advanced-label-open\">Hide Advanced Options</span></summary>"), "first in its closed section, under the id the add form holds it by");
  });
});

describe("generateChannelsPanel - the profile reference and the link that shows it", () => {

  test("the profile dropdown's link renders collapsed and naming the panel, and the panel renders with no display of its own", async () => {

    // The editor's source rows render their links through the same profile dropdown as the add form.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const panel = generateChannelsPanel();
    const link = "<a href=\"#\" data-click-action=\"" + ACTIONS.toggleProfileReference + "\" data-click-prevent-default aria-expanded=\"false\" " +
      "aria-controls=\"profile-reference\">View profile reference</a>";

    assert.deepEqual(panel.match(/<a [^>]*>View profile reference<\/a>/g), [link], "the add form's one link");
    assert.ok(panel.includes("<div id=\"profile-reference\" class=\"profile-reference\">"), "and the panel, which the stylesheet hides until it opens");
  });
});

describe("generateChannelsPanel - every menu item is a button", () => {

  test("each item of the toolbar's menus, the tag filter's menu and the copy menu every row shares opens a button of type button, and a row's copy toggle names " +
    "its own action and its channel", async () => {

    // A button is what the keyboard reaches in a menu, and its type keeps a press from submitting a form around it.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const items = (html: string): string[] => Array.from(html.matchAll(/<\w+ [^>]*class="dropdown-item\b[^"]*"[^>]*>[^<]*(?:<svg.*?<\/svg>)?[^<]*/g), ([item]) => item);
    const panelItems = items(generateChannelsPanel());
    const filterItems = items(generateTagFilterContent());
    const rowItems = items(generateChannelRowHtml("abc"));

    for(const label of [ "Add Channel", "Browse Service Channels", "Manage Tags", "Service Setup", "Import Channels (JSON)", "Import M3U Playlist",
      "Export Channels (JSON)" ]) {

      assert.ok(panelItems.some((item) => item.endsWith(" " + label)), "the toolbar offers " + label);
    }

    const copyItems = panelItems.filter((item) => item.includes(ACTIONS.copyStreamUrl));

    assert.deepEqual(filterItems.map((item) => item.replace(/^.*>/, "")), ["Show None"], "the tag filter offers Show None over a vocabulary");
    assert.deepEqual(copyItems.map((item) => item.replace(/^.*>/, "")), [ "Copy HLS URL", "Copy MPEG-TS URL" ], "the copy menu every row shares offers its copy pair");
    assert.equal(copyItems.some((item) => item.includes("data-channel-key")), false, "its items name no channel, reading the one it is open for");
    assert.deepEqual(rowItems, [], "a row holds no menu item of its own");

    for(const item of [ ...panelItems, ...filterItems ]) {

      assert.ok(item.startsWith("<button type=\"button\" class=\"dropdown-item"), "a menu item is a button of type button: " + item.slice(0, 120));
    }

    assert.match(generateChannelRowHtml("abc"), /<button type="button" class="btn-icon btn-icon-copy"[^>]* data-click-action="toggle-copy-menu" data-channel-key="abc">/,
      "the copy toggle names its own action and its channel");
  });
});

describe("generateChannelsPanel - the toolbar's chevrons", () => {

  test("each toolbar menu's chevron sits in a span hidden from a screen reader, which reads the toggle by its label, and none stands outside one", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const panel = generateChannelsPanel();
    const hidden = "<span aria-hidden=\"true\">&#9662;</span>";

    for(const label of [ "Manage Channels", "Import / Export", "Quick Actions" ]) {

      assert.ok(panel.includes(" " + label + hidden + "</button>"), label + "'s chevron is hidden");
    }

    assert.equal(panel.split(hidden).join("").includes("&#9662;"), false, "no chevron is read aloud");
  });
});

describe("the landing page's other wide tables - each in the shared scroll box", () => {

  test("every API Reference table, the Help table and the Custom Profiles table open directly inside the shared scroll box and close right before it", async () => {

    /* The box scrolls its table sideways at phone width, as the channel table's wrapper scrolls the channel table, so no wide table widens the page. Each
     * generator joins its lines with "\n", so each box's tags sit on lines of their own around its table. The profiles table renders once a user profile exists,
     * so the row seeds one.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mutateProfiles((data) => {

      data.profiles["boxedProfile"] = { description: "A profile the scroll box row reads." };
    });

    const surfaces = [ [ "the API Reference", generateApiReferenceContent() ], [ "the Help tab", generateHelpContent() ],
      [ "the Custom Profiles panel", generateCustomProfilesPanel() ] ] as const;

    for(const [ surface, html ] of surfaces) {

      const tables = Array.from(html.matchAll(/<table\b/g), (match) => match.index);

      assert.ok(tables.length > 0, "precondition: " + surface + " renders a table");

      for(const at of tables) {

        assert.ok(html.slice(0, at).endsWith("<div class=\"table-scroll\">\n"), surface + "'s table opens directly inside the scroll box");
        assert.ok(html.startsWith("</table>\n</div>", html.indexOf("</table>", at)), surface + "'s table closes right before its scroll box closes");
      }
    }
  });
});
