/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tags.ts: Channel tags: the Tag Manager's create, delete, restore and rename, the one place a tag change's answer lands, the tag column filter's toggle and the
 * playlist address a filter names.
 */
import { attributeOf, pageElement } from "../kit/dom.ts";
import { extractErrorMessage, postJson, readAnswer } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";
import { channelTable } from "../kit/channelTable.ts";
import { copyToClipboard } from "../kit/clipboard.ts";
import { escapeHtml } from "../../utils/markup.shared.ts";
import { modalDialog } from "../kit/modal.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";
import { toggleDropdown } from "../kit/dropdowns.ts";

/**
 * A rename's names, which the answer's filter and the Tag Manager's focus follow.
 */
export interface TagRename {

  readonly newTag: string;
  readonly oldTag: string;
}

/**
 * Applies a tag change's answer, the one place every tag change lands, the Quick Actions tag toggle's among them: the Tag Manager's body, the tag filter's menu,
 * the channel table's patch, and a toast, the server's message winning over the caller's, so an answer can carry the playlist's reload hint.
 *
 * The filter menu's new content checks every tag, so the user's choice is read from the menu it replaces first and unchecked again in the new one, by each box's
 * tag, a renamed tag under its new name, and the filter then applies to it. A new tag starts checked, and a deleted one drops out with its box.
 *
 * Writing the Tag Manager's body again takes away the control that held the focus, so a focus inside it is read first and given back once the new body stands: to
 * the pill of a rename's new name for the rename's input, to the control of the same id, or of the same action and tag, else to that action's control at the same
 * place or the last, so a deleted tag's Delete hands the focus to the next tag's, and with none of these the modal places it on the body's first control. A tag's
 * name is compared through its attribute and never built into a selector, because a name can hold a quote. A focus outside the body stays where it is.
 * @param answer - The change's answer.
 * @param toastMessage - The toast shown when the answer carries no message.
 * @param rename - A rename's names, for a rename's answer.
 */
export function applyTagResponse(answer: SuccessEnvelope, toastMessage: string, rename?: TagRename): void {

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

    content.innerHTML = answer.modalBody;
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

  const filterMenu = pageElement("#tag-filter-menu", HTMLElement);

  if(answer.filterContent) {

    const unchecked = new Set(Array.from(filterMenu.querySelectorAll(".tag-filter-checkbox:not(:checked)"), (box) => box.getAttribute("data-tag")));

    if(rename && unchecked.has(rename.oldTag)) {

      unchecked.add(rename.newTag);
    }

    filterMenu.innerHTML = answer.filterContent;

    for(const box of filterMenu.querySelectorAll<HTMLInputElement>(".tag-filter-checkbox")) {

      if(unchecked.has(box.getAttribute("data-tag"))) {

        box.checked = false;
      }
    }

    channelTable.applyTagColumnFilter();
  }

  if(answer.patch) {

    channelTable.applyPatch(answer.patch);
  }

  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message says nothing, so the caller's toast stands in as it does for none.
  const toast = answer.message || toastMessage;

  if(toast) {

    showToast(toast);
  }
}

/**
 * Opens the Tag Manager.
 * @param opener - The control its close gives the focus back to.
 */
export function openTagManager(opener?: HTMLElement): void {

  modalDialog.open(pageElement("#tag-manager-modal", HTMLElement), opener);
}

/**
 * Closes the Tag Manager.
 */
export function closeTagManager(): void {

  modalDialog.close(pageElement("#tag-manager-modal", HTMLElement));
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

  error.style.display = "none";

  try {

    const answer = await postJson("/config/tags", { tag });

    if(!answer.success) {

      error.textContent = extractErrorMessage(answer, "Failed to create tag.");
      error.style.display = "";

      return;
    }

    applyTagResponse(answer, "Tag created: " + tag);
  } catch(failure) {

    // eslint-disable-next-line no-console -- The Tag Manager says the tag failed, so the console alone carries why.
    console.error("Tag creation request failed.", failure);
    error.textContent = "Failed to create tag.";
    error.style.display = "";
  }
}

/**
 * Deletes a tag.
 * @param tag - The tag.
 */
export async function deleteTag(tag: string): Promise<void> {

  try {

    const answer = await readAnswer(await fetch("/config/tags/" + encodeURIComponent(tag), { method: "DELETE" }));

    if(!answer.success) {

      showToast(extractErrorMessage(answer, "Failed to delete tag."), { type: "error" });

      return;
    }

    applyTagResponse(answer, "Tag deleted: " + tag);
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
 * Shows the playlist address the tag filter names in a menu beside its button, handing on the press, so a key's open gives the focus to its Copy. The address takes
 * whichever form is shorter, the tags shown or the tags hidden, and the menu names the tags so the user sees what the address holds.
 * @param button - The menu's button.
 * @param event - The press that opened it, none for an open no press made.
 */
export function showPlaylistHint(button: HTMLElement, event?: Event): void {

  const checked: string[] = [];
  const unchecked: string[] = [];

  for(const box of document.querySelectorAll<HTMLInputElement>(".tag-filter-checkbox")) {

    (box.checked ? checked : unchecked).push(attributeOf(box, "data-tag"));
  }

  const useExclude = unchecked.length < checked.length;
  const url = location.origin + "/playlist?tag=" + (useExclude ? unchecked.map((tag) => "-" + tag).join(",") : checked.join(","));
  const label = useExclude ? "all channels except those tagged <strong>" + unchecked.map((tag) => escapeHtml(tag)).join(", ") + "</strong>" :
    "channels tagged <strong>" + checked.map((tag) => escapeHtml(tag)).join(", ") + "</strong>";

  toggleDropdown(button, { event, onOpen: (menu) => {

    menu.innerHTML = "<div class=\"playlist-hint-content\"><p>Playlist URL for Channels DVR: " + label + ".</p><div class=\"playlist-hint-url\"><code>" +
      escapeHtml(url) + "</code><button type=\"button\" class=\"btn btn-primary btn-sm\" data-click-action=\"" + ACTIONS.copyPlaylistHintUrl + "\">Copy</button>" +
      "</div></div>";
  } });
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

      applyTagResponse(answer, "Tag renamed: " + oldTag + " → " + newTag, { newTag, oldTag });
    } catch(error) {

      // eslint-disable-next-line no-console -- The toast says the rename failed, so the console alone carries why.
      console.error("Tag rename request failed.", error);
      restore();
      showToast("Failed to rename tag.", { type: "error" });
    }
  };

  input.type = "text";
  input.value = oldTag;
  input.className = "tag-rename-input";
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
 * Starts the tags: the actions of the Tag Manager, the tag filter's toggle, the playlist address's menu and its Copy, and a pill's rename.
 */
export function startTags(): void {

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

  registerAction(ACTIONS.showPlaylistHint, (target, event) => {

    showPlaylistHint(target, event);
  });

  registerAction(ACTIONS.startTagRename, (target) => {

    startTagRename(target, attributeOf(target, "data-tag-name"));
  });

  registerAction(ACTIONS.toggleTagColumnFilter, () => {

    toggleTagColumnFilter();
  });
}
