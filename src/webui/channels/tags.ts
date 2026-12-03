/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tags.ts: Channel tags: the Tag Manager's create, delete, restore and rename, the one place a tag change's answer lands, the tag column filter's toggle and the
 * playlist address a filter names.
 */
import type { SuccessEnvelope, UndoableAnswer } from "../../routes/config/http/envelope.shared.ts";
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/markup.shared.ts";
import { extractErrorMessage, postJson, readAnswer } from "../kit/answers.ts";
import { offerUndo, postRestore, undoMayFocus } from "../kit/undo.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CHANNEL_MENU_IDS } from "../../routes/config/channels/menus.shared.ts";
import type { ChannelTablePatch } from "../../routes/config/channels/table.shared.ts";
import type { ChannelsRestored } from "../../routes/config/channels/endpoints/restore.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import { PLAYLIST_HINT } from "../../routes/config/channels/http/playlistHint.shared.ts";
import type { ToastType } from "../kit/toast.ts";
import { channelTable } from "../kit/channelTable.ts";
import { copyToClipboard } from "../kit/clipboard.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { modalDialog } from "../kit/modal.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/**
 * A rename's names, which the answer's filter and the Tag Manager's focus follow.
 */
export interface TagRename {

  readonly newTag: string;
  readonly oldTag: string;
}

/**
 * What a tag answer's toast adds, and the rename it lands.
 */
export interface TagResponseOptions {

  // Whether the toast adds the Tags filter's sentence for the channels the answer changed that the filter hides, as a Quick Action's toast does.
  readonly filterNote?: boolean;

  // A rename's names, for a rename's answer.
  readonly rename?: TagRename;

  // The Undo the toast offers while the answer carries a record: whether it takes the focus, and the words a restore that put something back shows. None when
  // absent.
  readonly undo?: { readonly focus: boolean; readonly words: string };
}

/**
 * The Undo of a write of the channels file.
 */
export interface ChannelsUndo {

  // Whether the Undo takes the focus, as undoMayFocus read it when the act's answer landed.
  readonly focus: boolean;

  // The signed record the act's answer carried, absent from an answer that wrote nothing.
  readonly previous: string | undefined;

  // The act's toast kind.
  readonly type: ToastType;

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

  const hidden = (patch?.rows ?? []).filter((row) => (row.action === "update") && (document.getElementById("display-row-" + row.key)?.classList
    .contains("tag-filtered") ?? false)).length;

  return (hidden === 0) ? "" : " The Tags filter hides " + String(hidden) + " of the channels this changed.";
}

/**
 * Offers Undo for a write of the channels file on the toast that says it ran, with the act's own words and kind, or shows that toast alone for an answer that wrote
 * nothing. The Undo posts the record back to the channel restore route, and an answer that put something back lands where every tag answer lands, so the table and
 * the tag surfaces follow what came back, with the page's own restored words, then the playlist hint where the answer carries it, in place of the answer's message.
 * @param message - The act's own words.
 * @param undo - The record, the focus, the kind and the restored words.
 */
export function offerChannelsUndo(message: string, { focus, previous, type, words }: ChannelsUndo): void {

  if(previous === undefined) {

    showToast(message, { type });

    return;
  }

  offerUndo(message, { focus, restore: (): void => {

    void postRestore<ChannelsRestored>("/config/channels/restore", previous, { count: (answer) => answer.restored, failure: "Failed to undo the change",
      land: (answer) => {

        applyTagResponse({ ...answer, message: words + (answer.playlistHint ? PLAYLIST_HINT : "") }, "");
      } });
  }, type });
}

/**
 * Rewrites a tag menu's boxes with the content a tag answer carries, each box taking the state its tag's box held in the content it replaces, a renamed tag's
 * under its new name, so the user's choice stands and a menu open as the answer lands keeps its ticks. A tag with no box before keeps the state the server rendered,
 * and a deleted tag drops out with its box. The menu stays open or closed as it stood.
 * @param menu - The menu.
 * @param content - The menu's new boxes, as the answer carries them.
 * @param rename - A rename's names, for a rename's answer.
 */
function rewriteTagBoxes(menu: HTMLElement, content: Markup, rename: TagRename | undefined): void {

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
 * the pill of a rename's new name for the rename's input, to the control of the same id, or of the same action and tag, else to that action's control at the same
 * place or the last, so a deleted tag's Delete hands the focus to the next tag's, and with none of these the modal places it on the body's first control. A tag's
 * name is compared through its attribute and never built into a selector, because a name can hold a quote. A focus outside the body stays where it is.
 *
 * The toast offers Undo where the caller asks for one and the answer carries a record, as a tag's delete and a Quick Actions tag box do.
 * @param answer - The change's answer.
 * @param toastMessage - The toast shown when the answer carries no message.
 * @param options - What the toast adds, and a rename's names, for a rename's answer.
 */
export function applyTagResponse(answer: SuccessEnvelope & UndoableAnswer, toastMessage: string, { filterNote, rename, undo }: TagResponseOptions = {}): void {

  const content = pageElement("#tag-manager-modal-content", HTMLElement);
  const active = document.activeElement;
  const held = (answer.modalBody && (active instanceof HTMLElement) && content.contains(active)) ? active : null;
  const renamed = Boolean(held && rename && held.classList.contains("tag-rename-input"));
  const action = renamed ? ACTIONS.startTagRename : held?.getAttribute("data-click-action");
  const controlsOfAction = (): HTMLElement[] => Array.from(content.querySelectorAll<HTMLElement>("[data-click-action]"))
    .filter((control) => control.getAttribute("data-click-action") === action);

  // The held control's place is the count of its action's controls before it, which for a rename's input is the place its pill held.
  const place = held ? controlsOfAction().filter((control) => (control.compareDocumentPosition(held) & Node.DOCUMENT_POSITION_FOLLOWING) !== 0).length : -1;
  const tagName = (renamed && rename) ? rename.newTag : held?.getAttribute("data-tag-name");

  if(answer.modalBody) {

    placeMarkup(content, answer.modalBody);
  }

  if(held) {

    const controls = controlsOfAction();
    const control = (held.id ? document.getElementById(held.id) : null) ?? controls.find((each) => each.getAttribute("data-tag-name") === tagName) ??
      controls[place] ?? controls.at(-1);

    if(control) {

      control.focus({ preventScroll: true });
    } else {

      modalDialog.focusContent(pageElement("#tag-manager-modal", HTMLElement));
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

  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message says nothing, so the caller's toast stands in as it does for none.
  const toast = answer.message || toastMessage;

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
 * Opens the Tag Manager.
 * @param opener - The control its close gives the focus back to.
 */
export function openTagManager(opener?: HTMLElement): void {

  modalDialog.open(pageElement("#tag-manager-modal", HTMLDialogElement), { opener });
}

/**
 * Closes the Tag Manager.
 */
export function closeTagManager(): void {

  modalDialog.close(pageElement("#tag-manager-modal", HTMLDialogElement));
}

/**
 * Creates the tag the Tag Manager's input names, its refusal shown beside the input.
 */
export async function createTag(): Promise<void> {

  const tag = pageElement("#tag-manager-input", HTMLInputElement).value.trim();
  const error = pageElement("#tag-manager-error", HTMLElement);

  if(!tag) {

    return;
  }

  error.hidden = true;

  try {

    const answer = await postJson("/config/tags", { tag });

    if(!answer.success) {

      error.textContent = extractErrorMessage(answer, "Failed to create tag.");
      error.hidden = false;

      return;
    }

    applyTagResponse(answer, "Tag created: " + tag);
  } catch(failure) {

    // eslint-disable-next-line no-console -- The Tag Manager says the tag failed, so the console alone carries why.
    console.error("Tag creation request failed.", failure);
    error.textContent = "Failed to create tag.";
    error.hidden = false;
  }
}

/**
 * Deletes a tag at once, asking nothing, its toast offering Undo, which puts the tag back in the vocabulary and on every channel that carried it.
 * @param tag - The tag.
 */
export async function deleteTag(tag: string): Promise<void> {

  try {

    const answer = await readAnswer<UndoableAnswer>(await fetch("/config/tags/" + encodeURIComponent(tag), { method: "DELETE" }));

    if(!answer.success) {

      showToast(extractErrorMessage(answer, "Failed to delete tag."), { type: "error" });

      return;
    }

    const focus = undoMayFocus((element) => (element.getAttribute("data-click-action") === ACTIONS.deleteTag) && (element.getAttribute("data-tag-name") === tag));

    applyTagResponse(answer, "Tag deleted: " + tag, { undo: { focus, words: "Tag '" + tag + "' restored." } });
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the tag failed to delete, so the console alone carries why.
    console.error("Tag deletion request failed.", error);
    showToast("Failed to delete tag.", { type: "error" });
  }
}

/**
 * Restores a deleted predefined tag.
 * @param tag - The tag.
 */
export async function restoreTag(tag: string): Promise<void> {

  try {

    const answer = await postJson("/config/tags/restore", { tag });

    if(!answer.success) {

      showToast(extractErrorMessage(answer, "Failed to restore tag."), { type: "error" });

      return;
    }

    applyTagResponse(answer, "Tag restored: " + tag);
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the tag failed to restore, so the console alone carries why.
    console.error("Tag restore request failed.", error);
    showToast("Failed to restore tag.", { type: "error" });
  }
}

/**
 * Turns every box of the tag filter off when all are on, and on otherwise, then applies the filter, as Browse's Select All does.
 */
export function toggleTagColumnFilter(): void {

  const boxes = Array.from(document.querySelectorAll<HTMLInputElement>(".tag-filter-checkbox"));
  const allChecked = boxes.every((box) => box.checked);

  for(const box of boxes) {

    box.checked = !allChecked;
  }

  channelTable.applyTagColumnFilter();
}

/**
 * Draws the playlist address the tag filter names into its menu as the menu shows. The address takes whichever form is shorter, the tags shown or the tags hidden,
 * and the menu names the tags so the user sees what the address holds.
 * @param menu - The playlist address's menu.
 */
function drawPlaylistHint(menu: HTMLElement): void {

  const checked: string[] = [];
  const unchecked: string[] = [];

  for(const box of document.querySelectorAll<HTMLInputElement>(".tag-filter-checkbox")) {

    (box.checked ? checked : unchecked).push(attributeOf(box, "data-tag"));
  }

  const useExclude = unchecked.length < checked.length;
  const url = location.origin + "/playlist?tag=" + (useExclude ? unchecked.map((tag) => "-" + tag).join(",") : checked.join(","));
  const label = useExclude ? html("all channels except those tagged <strong>", joinMarkup(unchecked.map((tag) => escapeHtml(tag)), ", "), "</strong>") :
    html("channels tagged <strong>", joinMarkup(checked.map((tag) => escapeHtml(tag)), ", "), "</strong>");

  placeMarkup(menu, html("<div class=\"playlist-hint-content\"><p>Playlist URL for Channels DVR: ", label, ".</p><div class=\"playlist-hint-url\"><code>",
    escapeHtml(url), "</code><button type=\"button\" class=\"btn btn-tinted btn-sm\" data-click-action=\"", ACTIONS.copyPlaylistHintUrl, "\">Copy</button>",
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
 * Renames a tag in place: the tag's pill gives way to an input, and the same pill comes back on a cancel, an unchanged name or a failed rename. Enter or the
 * input losing the focus sends the rename once. The pill takes the focus back only when the input held it as it left, so Escape and a refused Enter land on the
 * pill and a blur leaves the focus where it went. Escape marks the rename sent before the pill returns, because a browser can fire a blur as the input leaves the
 * page, and that blur must send nothing. The input's handlers are its own properties, which live and end with it.
 * @param pill - The tag's pill.
 * @param oldTag - The tag's name.
 */
export function startTagRename(pill: HTMLElement, oldTag: string): void {

  const input = document.createElement("input");
  let submitted = false;

  const restore = (): void => {

    if(!input.parentNode) {

      return;
    }

    const focused = document.activeElement === input;

    input.replaceWith(pill);

    if(focused) {

      pill.focus({ preventScroll: true });
    }
  };

  const submit = async (): Promise<void> => {

    if(submitted) {

      return;
    }

    submitted = true;

    const newTag = input.value.trim();

    if(!newTag || (newTag === oldTag)) {

      restore();

      return;
    }

    try {

      const answer = await postJson("/config/tags/rename", { newTag, oldTag });

      if(!answer.success) {

        restore();
        showToast(extractErrorMessage(answer, "Failed to rename tag."), { type: "error" });

        return;
      }

      applyTagResponse(answer, "Tag renamed: " + oldTag + " → " + newTag, { rename: { newTag, oldTag } });
    } catch(error) {

      // eslint-disable-next-line no-console -- The toast says the rename failed, so the console alone carries why.
      console.error("Tag rename request failed.", error);
      restore();
      showToast("Failed to rename tag.", { type: "error" });
    }
  };

  input.type = "text";
  input.value = oldTag;
  input.className = "form-input tag-rename-input";
  input.maxLength = 30;
  input.onkeydown = (event): void => {

    if(event.key === "Enter") {

      event.preventDefault();
      void submit();
    }

    if(event.key === "Escape") {

      event.preventDefault();
      submitted = true;
      restore();
    }
  };

  input.onblur = (): void => {

    void submit();
  };

  pill.replaceWith(input);
  input.focus();
  input.select();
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
