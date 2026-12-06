/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tags.ts: Channel tags: the Tag Manager's create, delete, restore and rename, the one place a tag change's answer lands, the Undo and the landing every undoable
 * channel change shares, the tag column filter's toggle and the playlist address a filter names.
 */

import { ACTIONS, ACTION_ATTRIBUTES, actionAttribute } from "../../routes/kit/clientActions.shared.ts";
import { CHANNEL_MENU_IDS, TAG_MANAGER_IDS } from "../../routes/config/channels/menus.shared.ts";
import type { SuccessEnvelope, UndoableAnswer } from "../../routes/config/http/envelope.shared.ts";
import { TAG_NAME_MAX_LENGTH, TAG_NAME_PATTERN } from "../../config/channels/userChannels.shared.ts";
import type { TagBody, TagRenameBody } from "../../routes/config/channels/endpoints/tags.shared.ts";
import { UNDO_FAILURE, offerRecordUndo, postRestore, pressedAction, undoMayFocus } from "../kit/undo.ts";
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/rules/markup.shared.ts";
import { extractErrorMessage, landedMessage, postJson, requestAnswer, sendBodiless, showPersistenceWarning } from "../kit/answers.ts";
import type { ChannelTablePatch } from "../../routes/config/channels/table.shared.ts";
import type { ChannelsRestored } from "../../routes/config/channels/endpoints/restore.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import { PLAYLIST_HINT } from "../../routes/config/channels/http/playlistHint.shared.ts";
import type { RecordUndoOffer } from "../kit/undo.ts";
import { channelTable } from "../kit/channelTable/channelTable.ts";
import { composeTagFilter } from "../../routes/endpoints/playlist.shared.ts";
import { copyToClipboard } from "../kit/clipboard.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { findCounterpart } from "../kit/focus.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { showErrorSentence } from "../kit/dialogs/wizard.ts";
import { showToast } from "../kit/toast.ts";
import { startEditInPlace } from "./editInPlace.ts";

/**
 * What a tag answer's toast adds, and the rename it lands.
 */
export interface TagResponseOptions {

  // Whether the toast adds the Tags filter's sentence for the channels the answer changed that the filter hides, as a Quick Action's toast does.
  readonly filterNote?: boolean;

  // A rename's names as its request posted them, for a rename's answer, which the answer's filter and the Tag Manager's focus follow.
  readonly rename?: TagRenameBody;

  // The Undo the toast offers while the answer carries a record: whether it takes the focus, and the words a restore that put something back shows. None when
  // absent.
  readonly undo?: Pick<ChannelsUndo, "focus" | "words">;
}

/**
 * The Undo of a channel change: a write of the channels file, or of the disabled predefined list. Its focus, its kind and its record are the Undo's own, and the
 * restore is the post of its record.
 */
export interface ChannelsUndo extends Omit<RecordUndoOffer, "restore"> {

  // The restore route the record goes back to, the channel restore route when absent.
  readonly route?: string;

  // The words a restore that put something back shows.
  readonly words: string;
}

/**
 * Reads the sentence a Quick Action's toast adds when the Tags filter hides a channel the act changed, counted from the answer's patch rows whose row the filter
 * hides once the patch is applied, and nothing when it hides none. The act still reaches every channel of the server's set, so the sentence says why a change is
 * not in sight.
 * @param patch - The answer's patch, applied.
 * @returns The sentence, with the space that sets it after the message, or nothing.
 */
export function tagFilterNote(patch: ChannelTablePatch | undefined): string {

  const hidden = (patch?.rows ?? []).filter((row) => (row.action === "update") && (channelTable.displayRow(row.key)?.classList
    .contains("tag-filtered") ?? false)).length;

  return (hidden === 0) ? "" : " The Tags filter hides " + String(hidden) + " of the channels this changed.";
}

/**
 * Offers Undo for a channel change on the toast that says it ran, with the act's own words and kind, or shows that toast alone for an answer that wrote nothing.
 * The Undo posts the record back to the change's restore route, and an answer that put something back lands where every tag answer lands, so the table and the
 * tag surfaces follow what came back, with the page's own restored words, then the playlist hint where the answer carries it, in place of the answer's message,
 * and the warning of a restore the file did not take.
 * @param message - The act's own words.
 * @param undo - The record, its restore route, the focus, the kind and the restored words.
 */
export function offerChannelsUndo(message: string, { focus, previous, route = "/config/channels/restore", type, words }: ChannelsUndo): void {

  offerRecordUndo(message, { focus, previous, restore: (record): void => {

    void postRestore<ChannelsRestored>(route, record, { count: (answer) => answer.restored, failure: UNDO_FAILURE, land: (answer) => {

      applyTagResponse({ ...answer, message: words + (answer.playlistHint ? PLAYLIST_HINT : "") }, "");
      showPersistenceWarning(answer);
    } });
  }, type });
}

/**
 * The words a restore of a channel's own Undo shows once it put the channel back, which a delete's Undo and a revert's Undo each offer.
 * @param key - The channel's key.
 * @returns The words.
 */
export function channelRestoredWords(key: string): string {

  return "Channel '" + key + "' restored.";
}

/**
 * How a channel change's answer lands: the test of the control the person pressed, the place of the answer, the message read once the answer is placed, and the
 * Undo's route, kind and words.
 */
export interface ChannelsLanding extends Pick<ChannelsUndo, "route" | "type" | "words"> {

  // Reads the toast's message, after the place, since a message can count what the placed rows show.
  readonly message: () => string;

  // Places the answer on the page, the answer's patch applied to the channel table when absent.
  readonly place?: () => void;

  // Whether an element is the control the person pressed, which undoMayFocus reads the focus with.
  readonly pressed: (element: Element) => boolean;
}

/**
 * Lands a channel change's answer, the one landing every undoable channel act shares: it reads whether the Undo may take the focus before anything moves, then
 * places the answer, then reads the message, then offers the Undo of the answer's record, or shows the message alone for an answer that wrote nothing.
 * @param answer - The act's answer.
 * @param landing - How the answer lands.
 */
export function landChannelsUndo(answer: SuccessEnvelope & UndoableAnswer, { message, place = (): void => {

  channelTable.applyPatch(answer.patch);
}, pressed, route, type, words }: ChannelsLanding): void {

  const focus = undoMayFocus(pressed);

  place();
  offerChannelsUndo(message(), { focus, previous: answer.previous, route, type, words });
}

/**
 * Rewrites a tag menu's boxes with the content a tag answer carries, each box taking the state its tag's box held in the content it replaces, a renamed tag's
 * under its new name, so the user's choice stands and a menu open as the answer lands keeps its ticks. A tag with no box before keeps the state the server rendered,
 * and a deleted tag drops out with its box. The menu stays open or closed as it stood.
 * @param menu - The menu.
 * @param content - The menu's new boxes, as the answer carries them.
 * @param rename - A rename's names, for a rename's answer.
 */
function rewriteTagBoxes(menu: HTMLElement, content: Markup, rename: TagRenameBody | undefined): void {

  const held = new Map(Array.from(menu.querySelectorAll<HTMLInputElement>("input[data-tag]"), (box) => [ attributeOf(box, "data-tag"), box.checked ]));
  const renamed = rename && held.get(rename.oldTag);

  if(rename && (renamed !== undefined)) {

    held.set(rename.newTag, renamed);
  }

  placeMarkup(menu, content);

  for(const box of menu.querySelectorAll<HTMLInputElement>("input[data-tag]")) {

    box.checked = held.get(attributeOf(box, "data-tag")) ?? box.checked;
  }
}

/**
 * Applies a tag change's answer, the one place every tag change lands, the Quick Actions tag toggle's among them: the Tag Manager's body, the tag filter's menu,
 * the inline tag menu's boxes, the channel table's patch, and a toast, the server's message winning over the caller's, so an answer can carry the playlist's
 * reload hint.
 *
 * Each tag menu takes its new boxes through rewriteTagBoxes, which keeps each box's state, so the filter keeps the user's choice and then applies to it, a new
 * tag starting checked as the server renders it in the filter, and the inline tag menu keeps the ticks of a row it is open for.
 *
 * Writing the Tag Manager's body again takes away the control that held the focus, so a focus inside it is read first and given back once the new body stands: to
 * its counterpart by the kit's rule, the control of the same action and tag or of the same id, to the pill of a rename's new name for the rename's input, else to
 * that action's control at the same place or the last, so a deleted tag's Delete hands the focus to the next tag's, and with none of these the modal places it on
 * the body's first control. A tag's name is compared through its attribute and never built into a selector, because a name can hold a quote. A focus outside the
 * body stays where it is.
 *
 * The toast offers Undo where the caller asks for one and the answer carries a record, as a tag's delete and a Quick Actions tag box do.
 * @param answer - The change's answer.
 * @param toastMessage - The toast shown when the answer carries no message, none when it is empty.
 * @param options - What the toast adds, and a rename's names, for a rename's answer.
 */
export function applyTagResponse(answer: SuccessEnvelope & UndoableAnswer, toastMessage: string, { filterNote, rename, undo }: TagResponseOptions = {}): void {

  const content = pageElement("#" + TAG_MANAGER_IDS.content, HTMLElement);
  const active = document.activeElement;
  const held = (answer.modalBody && (active instanceof HTMLElement) && content.contains(active)) ? active : null;
  const renamed = Boolean(held && rename && held.classList.contains("tag-rename-input"));
  const action = renamed ? ACTIONS.startTagRename : held?.getAttribute(ACTION_ATTRIBUTES.click);
  const controlsOfAction = (): HTMLElement[] => Array.from(content.querySelectorAll<HTMLElement>("[" + ACTION_ATTRIBUTES.click + "]"))
    .filter((control) => control.getAttribute(ACTION_ATTRIBUTES.click) === action);

  // The held control's place is the count of its action's controls before it, which for a rename's input is the place its pill held.
  const place = held ? controlsOfAction().filter((control) => (control.compareDocumentPosition(held) & Node.DOCUMENT_POSITION_FOLLOWING) !== 0).length : -1;

  if(answer.modalBody) {

    placeMarkup(content, answer.modalBody);
  }

  if(held) {

    // The counterpart is the kit's rule. The rename's input has none, since its pill is gone, and lands on the pill of its new name, the rename's own landing; a
    // control with no counterpart takes its action's control at its place, counted before the rewrite, else the last, which are the Tag Manager's own fallbacks.
    const controls = controlsOfAction();
    const control = findCounterpart(held, { within: [content] }) ??
      ((rename && renamed) ? controls.find((each) => each.getAttribute("data-tag-name") === rename.newTag) : undefined) ?? controls[place] ?? controls.at(-1);

    if(control) {

      control.focus({ preventScroll: true });
    } else {

      modalDialog.focusContent(pageElement("#" + TAG_MANAGER_IDS.modal, HTMLElement));
    }
  }

  if(answer.filterContent !== undefined) {

    rewriteTagBoxes(pageElement("#" + CHANNEL_MENU_IDS.tagFilter, HTMLElement), answer.filterContent, rename);
    channelTable.applyTagColumnFilter();
  }

  if(answer.rowMenuContent !== undefined) {

    rewriteTagBoxes(pageElement("#" + CHANNEL_MENU_IDS.rowTags, HTMLElement), answer.rowMenuContent, rename);
  }

  if(answer.patch) {

    channelTable.applyPatch(answer.patch);
  }

  const toast = landedMessage(answer, toastMessage);

  if(!toast) {

    return;
  }

  const message = toast + (filterNote ? tagFilterNote(answer.patch) : "");

  if(undo) {

    offerChannelsUndo(message, { focus: undo.focus, previous: answer.previous, type: "info", words: undo.words });

    return;
  }

  showToast(message);
}

/**
 * Opens the Tag Manager, its error line cleared first, so a refusal its last visit left does not show again.
 * @param opener - The control its close gives the focus back to.
 */
export function openTagManager(opener?: HTMLElement): void {

  showErrorSentence(pageElement("#" + TAG_MANAGER_IDS.error, HTMLElement), "");
  modalDialog.open(pageElement("#" + TAG_MANAGER_IDS.modal, HTMLDialogElement), { opener });
}

/**
 * Closes the Tag Manager.
 */
export function closeTagManager(): void {

  modalDialog.close(pageElement("#" + TAG_MANAGER_IDS.modal, HTMLDialogElement));
}

/**
 * Creates the tag the Tag Manager's input names, its refusal shown and spoken beside the input and a failed request in a toast. A create that lands says nothing
 * more, since the new tag stands in the Tag Manager's list.
 */
export async function createTag(): Promise<void> {

  const tag = pageElement("#" + TAG_MANAGER_IDS.input, HTMLInputElement).value.trim();
  const error = pageElement("#" + TAG_MANAGER_IDS.error, HTMLElement);

  if(!tag) {

    return;
  }

  showErrorSentence(error, "");

  const answer = await requestAnswer(async () => postJson("/config/tags", { tag } satisfies TagBody), { failure: "Failed to create tag", refuse: (refusal) => {

    showErrorSentence(error, extractErrorMessage(refusal, "Failed to create tag."));
  } });

  if(answer) {

    applyTagResponse(answer, "");
  }
}

/**
 * Deletes a tag at once, asking nothing, its toast offering Undo, which puts the tag back in the vocabulary and on every channel that carried it.
 * @param tag - The tag.
 */
export async function deleteTag(tag: string): Promise<void> {

  const answer = await requestAnswer<UndoableAnswer>(async () => sendBodiless("DELETE", "/config/tags/" + encodeURIComponent(tag)), { failure: "Failed to delete tag" });

  if(!answer) {

    return;
  }

  const focus = undoMayFocus(pressedAction(ACTIONS.deleteTag, { "data-tag-name": tag }));

  applyTagResponse(answer, "Tag deleted: " + tag, { undo: { focus, words: "Tag '" + tag + "' restored." } });
}

/**
 * Restores a deleted predefined tag.
 * @param tag - The tag.
 */
export async function restoreTag(tag: string): Promise<void> {

  const answer = await requestAnswer(async () => postJson("/config/tags/restore", { tag } satisfies TagBody), { failure: "Failed to restore tag" });

  if(answer) {

    applyTagResponse(answer, "Tag restored: " + tag);
  }
}

/**
 * Turns every box of the tag filter off when all are on, and on otherwise, then applies the filter, as Browse's Select All does.
 */
export function toggleTagColumnFilter(): void {

  const { boxes, unchecked } = channelTable.tagFilterState();
  const allChecked = unchecked.length === 0;

  for(const box of boxes) {

    box.checked = !allChecked;
  }

  channelTable.applyTagColumnFilter();
}

/**
 * Draws the playlist address the tag filter names into its menu as the menu shows. The address takes whichever form is shorter, the tags shown or the tags hidden,
 * composed in the syntax the playlist route parses, and the menu names the tags so the user sees what the address holds.
 * @param menu - The playlist address's menu.
 */
function drawPlaylistHint(menu: HTMLElement): void {

  const { checked, unchecked } = channelTable.tagFilterState();
  const useExclude = unchecked.length < checked.length;
  const url = location.origin + "/playlist?tag=" + composeTagFilter({ exclude: useExclude, tags: useExclude ? unchecked : checked });
  const label = useExclude ? html("all channels except those tagged <strong>", joinMarkup(unchecked.map((tag) => escapeHtml(tag)), ", "), "</strong>") :
    html("channels tagged <strong>", joinMarkup(checked.map((tag) => escapeHtml(tag)), ", "), "</strong>");

  placeMarkup(menu, html("<div class=\"playlist-hint-content\"><p>Playlist URL for Channels DVR: ", label, ".</p><div class=\"playlist-hint-url\"><code>",
    escapeHtml(url), "</code><button type=\"button\" class=\"btn btn-tinted btn-sm\" ", actionAttribute("click", ACTIONS.copyPlaylistHintUrl), ">Copy</button>",
    "</div></div>"));
}

/**
 * Copies the playlist address the menu shows.
 */
export function copyPlaylistHintUrl(): void {

  const code = document.querySelector(".playlist-hint-content code");

  if(code) {

    void copyToClipboard(code.textContent, "Playlist URL copied to clipboard.");
  }
}

/**
 * Renames a tag in place through the edit-in-place controller: the tag's pill gives way to an input, and the same pill comes back on a cancel, an unchanged or
 * empty name, which sends nothing, or a failed rename. Enter or the input losing the focus sends the rename once. The pill takes the focus back only when the
 * input held it as it left, so Escape and a refused Enter land on the pill and a blur leaves the focus where it went. Escape's default is prevented, so the Tag
 * Manager's dialog, which answers an Escape no control prevented, stays open. A rename that lands closes nothing itself, because the answer writes the Tag
 * Manager's body again, which takes the input with it. The input takes the tag-name rule's length and pattern, as the Tag Manager's input does, so it marks a
 * name the server would refuse.
 * @param pill - The tag's pill.
 * @param oldTag - The tag's name.
 */
export function startTagRename(pill: HTMLElement, oldTag: string): void {

  const input = document.createElement("input");

  input.type = "text";
  input.className = "form-input tag-rename-input";
  input.maxLength = TAG_NAME_MAX_LENGTH;
  input.pattern = TAG_NAME_PATTERN;

  startEditInPlace(input, {

    // A rewrite of the Tag Manager's body can take the input away first, and the pill then has no place to come back to.
    close: (focused) => {

      if(!input.parentNode) {

        return;
      }

      input.replaceWith(pill);

      if(focused) {

        pill.focus({ preventScroll: true });
      }
    },
    open: (opened) => {

      pill.replaceWith(opened);
    },
    preventEscape: true,
    send: async (newTag, close) => {

      if(!newTag) {

        close();

        return;
      }

      const rename: TagRenameBody = { newTag, oldTag };
      const answer = await requestAnswer(async () => postJson("/config/tags/rename", rename), { failure: "Failed to rename tag" });

      if(!answer) {

        close();

        return;
      }

      applyTagResponse(answer, "Tag renamed: " + oldTag + " → " + newTag, { rename });
    },
    value: oldTag
  });
}

/**
 * Starts the tags: the drawing of the playlist address's menu as it shows, and the actions of the Tag Manager, the tag filter's toggle, the playlist address's
 * Copy and a pill's rename.
 */
export function startTags(): void {

  dropdowns.register(CHANNEL_MENU_IDS.playlistHint, { beforeShow: drawPlaylistHint });

  registerAction(ACTIONS.closeTagManager, () => {

    closeTagManager();
  });

  registerAction(ACTIONS.copyPlaylistHintUrl, () => {

    copyPlaylistHintUrl();
  });

  registerAction(ACTIONS.createTag, () => {

    void createTag();
  });

  // Enter alone creates the tag, so its default is prevented here rather than by the trigger's attribute, which would cancel every key typed into the field.
  registerAction(ACTIONS.createTagOnEnter, (_target, event) => {

    if((event instanceof KeyboardEvent) && (event.key === "Enter")) {

      event.preventDefault();
      void createTag();
    }
  });

  registerAction(ACTIONS.deleteTag, (target) => {

    void deleteTag(attributeOf(target, "data-tag-name"));
  });

  registerAction(ACTIONS.openTagManager, (target) => {

    openTagManager(target);
  });

  registerAction(ACTIONS.restoreTag, (target) => {

    void restoreTag(attributeOf(target, "data-tag-name"));
  });

  registerAction(ACTIONS.startTagRename, (target) => {

    startTagRename(target, attributeOf(target, "data-tag-name"));
  });

  registerAction(ACTIONS.toggleTagColumnFilter, () => {

    toggleTagColumnFilter();
  });
}
