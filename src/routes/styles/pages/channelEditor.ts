/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelEditor.ts: The rules of the pages layer for Edit Channel: its head's line and its tabs' panels, the Details tab's summary of the sources, the Sources
 * tab's mode band, its source rows with their chips and the line for each reason with the mark of its meaning, what the next tune tries, and the editor's foot.
 */

import { DIALOG_CONTENT_END, DIALOG_GUTTER, NARROW_DIALOG_WIDTH } from "../components/dialogs.ts";
import { EDITOR_TABS, SOURCES_VIEW_MARKS, SOURCE_LINE_MARK_ATTRIBUTE } from "../../config/channels/editor.shared.ts";
import { LIST_SLIDING_CLASS, ROW_LIFTED_CLASS, ROW_LIFT_SHADOW, ROW_SLIDE_EASING, ROW_SLIDE_MS } from "../components/rankedRows.shared.ts";
import { CHEVRON } from "../components/marks.ts";
import { DIALOG_CONTENT_CLASS } from "../../kit/components.shared.ts";
import { FOOT_HEIGHT_PROPERTY } from "../../config/vocabulary.shared.ts";
import { HOVER_WASH } from "../base.ts";
import { ICON_ANCHOR } from "../../kit/icons.ts";
import type { SourceLineMark } from "../../config/channels/editor.shared.ts";

/* Each mark is a glyph the sheet draws from the line's mark attribute, so a line's markup holds its sentence alone and the page draws a mark by naming it. A glyph
 * is an icon's shapes laid over the line's start as a mask, so it takes the color its mark's meaning reads in: up an arrow pointing up in the accent's text
 * color, down an arrow pointing down in the needs-attention icon color, and held the anchor toggle's own icon in the quiet tertiary text. An arrow is drawn on
 * the icons' grid at their stroke.
 */

// The arrows' shapes on the icons' grid.
const ARROW_DOWN = "<svg viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.75\" stroke-linecap=\"round\" stroke-linejoin=\"round\">" +
  "<path d=\"M8 3.5v9M4.75 9.25L8 12.5l3.25-3.25\"/></svg>";
const ARROW_UP = "<svg viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.75\" stroke-linecap=\"round\" stroke-linejoin=\"round\">" +
  "<path d=\"M8 12.5v-9M4.75 6.75L8 3.5l3.25 3.25\"/></svg>";

// Each mark's glyph and the color it is drawn in.
const MARKS: Readonly<Record<SourceLineMark, { readonly color: string; readonly glyph: string }>> = {

  down: { color: "var(--icon-attention)", glyph: ARROW_DOWN },
  held: { color: "var(--text-tertiary)", glyph: ICON_ANCHOR },
  up: { color: "var(--text-accent)", glyph: ARROW_UP }
};

/* The room the dialog's content keeps clear at its foot while it holds the editor is the foot's height, measured as it stands however many lines it takes, plus
 * the ring's room, the foot standing at the edge of the content's scroll. The figures the rule keeps are the height before the foot is first measured and the
 * ring's room. That height is the one-line foot's: its 1-pixel hairline, 12 pixels of its padding above and beneath, and a button's 7 pixels of padding above
 * and beneath around its line, the body's 1.45 line height over the control step's 13 pixels at the default text size, which makes 57.85 pixels, held as 58.
 * The ring's room is 6 pixels, which with that height keeps a focused control 64 pixels above the content's edge over a one-line foot.
 */
const EDITOR_FOOT_ONE_LINE = "58px";

export const EDITOR_FOOT_RING_ROOM = "6px";

/**
 * Reads an icon's markup as an image the sheet can lay as a mask, an SVG document of its own with its namespace, carried in the address itself.
 * @param svg - The icon's markup.
 * @returns The image's address, as a CSS url().
 */
function maskImage(svg: string): string {

  return "url(\"data:image/svg+xml," + encodeURIComponent(svg.replace("<svg ", "<svg xmlns=\"http://www.w3.org/2000/svg\" ")) + "\")";
}

/**
 * Generates Edit Channel's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateChannelEditorStyles(): string {

  // The form while it shows a tab, which the form's one attribute names.
  const onTab = (tab: string): string => ".channel-editor-form[" + EDITOR_TABS.attribute + "=\"" + tab + "\"]";

  return [

    // The head's line beneath the title: the channel's key, then a dot that sets the health sentence apart from it, which a screen reader passes over.
    ".channel-editor-status { margin: 0 0 14px; color: var(--text-secondary); font-size: var(--type-control); }",
    ".channel-editor-key + span:not(:empty)::before { content: \"\\B7\" / \"\"; margin-right: 0.4em; }",

    // The form's one attribute names the tab showing, which decides the panel and the foot's buttons that go with it, and every panel stays in the document so
    // typing survives a switch.
    "." + EDITOR_TABS.panelClass + " { display: none; }",
    onTab("details") + " .channel-editor-panel-details, " + onTab("sources") + " .channel-editor-panel-sources { display: block; }",
    onTab("details") + " .channel-editor-sources-only, " + onTab("sources") + " .channel-editor-details-only { display: none; }",

    // The Details tab's summary of the Sources tab, one button on the sunken surface naming what a tune walks under its small title, its act at its end before a
    // chevron, and washed under the pointer.
    ".sources-summary { display: flex; align-items: center; gap: 12px; box-sizing: border-box; width: 100%; padding: 11px 14px; border: none; " +
      "border-radius: var(--radius-xl); background: var(--surface-sunken); color: var(--text-primary); font: inherit; font-size: var(--type-row); text-align: left; " +
      "cursor: pointer; }",
    ".sources-summary:hover { " + HOVER_WASH + " }",
    ".sources-summary::after { content: \"\"; flex: none; margin: 0 4px 0 -4px; color: var(--text-tertiary); " + CHEVRON + " }",
    ".sources-summary-text { display: flex; flex: 1; flex-direction: column; gap: 1px; min-width: 0; }",
    ".sources-summary-title { color: var(--text-secondary); font-size: var(--type-mark); font-weight: 600; }",
    ".sources-summary-action { flex: none; color: var(--text-accent); font-size: var(--type-control); font-weight: 600; }",

    /* The Sources tab opens with its mode line in a band of the accent's tint, then the Automatic Ranking select at a field's measure, and then its rows as one
     * group ringed by the hairline, each row parted from the next by it.
     */
    ".source-mode { margin: 0; padding: 10px 14px; border-radius: var(--radius-xl); background: var(--surface-accent); color: var(--text-primary); " +
      "font-size: var(--type-row); }",
    ".channel-editor-panel-sources > .form-row { max-width: 320px; }",
    ".source-rows { margin: 16px 0 0; padding: 0; list-style: none; border-radius: var(--radius-xl); box-shadow: 0 0 0 1px var(--border-hairline); }",
    ".source-row + .source-row { border-top: 1px solid var(--border-hairline); }",
    ".source-row-removed { display: none; }",

    /* A source row is a grid: its grip, its rank, its box, then its text, the source's name with its chips over its lines, then its acts, the anchor toggle and
     * Settings, each centered against the text. The row's main line lends its controls to the grid, so the Settings it opens stand beneath the text and the acts,
     * at the text's start. A switched-off row's text dims.
     */
    ".source-row { position: relative; display: grid; grid-template-columns: auto auto auto minmax(0, 1fr) auto auto; align-items: center; gap: 2px 10px; " +
      "padding: 10px 12px; }",
    ".source-row-main { display: contents; }",
    "." + SOURCES_VIEW_MARKS.rowOff + " .source-row-text { opacity: 0.55; }",
    ".source-row-name { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 8px; color: var(--text-heading); font-size: var(--type-row); font-weight: 600; }",

    /* A row's lines beneath its name: a fact of the source in the secondary text, and a reason for its place in the primary text after the mark of its meaning,
     * the mark standing on the line's first baseline so a reason that wraps hangs from it.
     */
    ".source-line { margin-top: 3px; color: var(--text-secondary); font-size: var(--type-control); }",
    ".source-line[" + SOURCE_LINE_MARK_ATTRIBUTE + "] { display: flex; align-items: baseline; gap: 7px; color: var(--text-primary); }",
    ".source-line[" + SOURCE_LINE_MARK_ATTRIBUTE + "]::before { content: \"\"; flex: none; width: 13px; height: 13px; translate: 0 2px; }",
    ...Object.entries(MARKS).map(([ mark, { color, glyph } ]) => ".source-line[" + SOURCE_LINE_MARK_ATTRIBUTE + "=\"" + mark + "\"]::before { background: " + color +
      "; mask: " + maskImage(glyph) + " center / contain no-repeat; }"),

    // A row's acts: Settings drawn on the accent's tint while they are open, as the anchor toggle beside it is while it holds the source. While automatic ranking
    // is off for the channel its anchors move nothing, so the toggles dim and stay in reach for when it is on.
    ".source-settings-toggle[aria-expanded=\"true\"] { background: var(--surface-accent); color: var(--text-accent); }",
    ".source-rows[" + SOURCES_VIEW_MARKS.rankingOff + "] .anchor-toggle { opacity: 0.45; }",

    // A row's Settings, its fields in the channel forms' grid and a custom source's Remove in the danger's text color, set back so its words line up with the fields.
    ".source-settings { display: none; grid-column: 4 / -1; padding-bottom: 4px; }",
    ".source-row-expanded .source-settings { display: block; }",
    ".source-settings .form-field:has(> .profile-reference-expanded) { grid-column: 1 / -1; }",
    ".source-remove { margin: 10px 0 0 -8px; color: var(--text-danger); }",

    /* A held row lifts above the rows it passes, opaque because they slide beneath it, at a z-index that ties the editor's sticky foot and loses to it by document
     * order. The rows beside it slide aside while it is held, a slide the state layer's guard takes away under a reduced-motion preference, the rows still taking
     * their places.
     */
    ".source-row." + ROW_LIFTED_CLASS + " { background: var(--surface-elevated); box-shadow: " + ROW_LIFT_SHADOW + "; z-index: 1; }",
    ".source-rows." + LIST_SLIDING_CLASS + " > :not(." + ROW_LIFTED_CLASS + ") { transition: transform " + String(ROW_SLIDE_MS) + "ms " + ROW_SLIDE_EASING + "; }",

    /* In a narrow dialog a row's first line holds its grip, its rank, its box, the source's name and its acts, and its chips and lines run beneath the name to
     * the row's end, as its Settings do from the row's start.
     */
    "@container (max-width: " + NARROW_DIALOG_WIDTH + ") { .source-row { column-gap: 8px; padding-inline: 10px; } .source-row-text { display: contents; } " +
      ".source-row-name { grid-area: 1 / 4; } .source-row-detail { grid-area: 2 / 4 / auto / -1; } .source-row .anchor-toggle { grid-area: 1 / 5; } " +
      ".source-settings-toggle { grid-area: 1 / 6; } .source-settings { grid-column: 1 / -1; } }",

    // Add Custom Source, then what the next tune tries in a band on the sunken surface under its small title, and the tab's foot line.
    ".source-add-custom { display: block; margin: 12px 0 0; }",
    ".source-next-tune { display: flex; flex-direction: column; gap: 1px; margin: 12px 0 0; padding: 11px 14px; border-radius: var(--radius-xl); " +
      "background: var(--surface-sunken); color: var(--text-primary); font-size: var(--type-row); }",
    ".source-next-tune-title { color: var(--text-secondary); font-size: var(--type-mark); font-weight: 600; }",
    ".source-foot-line { margin: 12px 0 0; color: var(--text-secondary); font-size: var(--type-hint); }",

    /* The foot stays in reach while a long tab scrolls, drawn as the dialog's own foot: across the dialog's width under the hairline, at the content's end. Its
     * tab's leading act stands first and the closing pair at its end, which takes a line of its own beneath the leading act in a narrow dialog. While the
     * dialog's content holds the form, it keeps the foot's height and room for the ring clear at its foot, so a control the keys reach is scrolled to stand
     * above the foot, where the browser would leave it beneath the foot at the content's edge. The room stands on the content, the box that scrolls the form,
     * because a browser's focus scroll honors the scroller's own scroll padding where it can pass over a control's scroll margin.
     */
    ".channel-editor-form .form-buttons { position: sticky; bottom: -" + String(DIALOG_CONTENT_END) + "px; z-index: 1; margin: 20px -" + String(DIALOG_GUTTER) +
      "px -" + String(DIALOG_CONTENT_END) + "px; padding: 12px 16px; border-top: 1px solid var(--border-hairline); background: var(--surface-overlay); }",
    "." + DIALOG_CONTENT_CLASS + ":has(.channel-editor-form) { scroll-padding-bottom: calc(var(" + FOOT_HEIGHT_PROPERTY + ", " + EDITOR_FOOT_ONE_LINE + ") + " +
      EDITOR_FOOT_RING_ROOM + "); }",
    ".form-buttons-end { display: flex; flex-wrap: wrap; gap: 8px; margin-left: auto; }"
  ].join("\n");
}
