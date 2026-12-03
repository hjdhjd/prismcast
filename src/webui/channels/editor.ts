/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editor.ts: The channel editor: the form the server builds for a channel, opened in the one editor shell and loaded again on its row's new render, its tabs, its
 * close and the question a changed form asks first, and the saves that submit it or revert the channel.
 */
import type { ChannelEditForm, ChannelSave } from "../../routes/config/channels/endpoints/crud.shared.ts";
import { ancestorOf, attributeOf, elementIn, pageElement } from "../kit/dom.ts";
import { channelTable, editFormBaseline, registerEditFormLoader } from "../kit/channelTable.ts";
import { expandedSourceRows, formOf, refreshSourcesView, setSourceSettings, sourceRowsOf, suggestForSourceRow } from "./sourceRows.ts";
import { failureOutcomes, failureSentence, readAnswer, refusalSentence, requestAnswer, thrownMessage } from "../kit/answers.ts";
import { saveTagDropdownIfChanged, tagDropdownKey } from "./tagDropdown.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ChannelPatch } from "../kit/channelTable.ts";
import { FOOT_HEIGHT_PROPERTY } from "../../routes/config/vocabulary.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { QUESTION_IDS } from "../../routes/root/question.shared.ts";
import type { Question } from "../kit/question.ts";
import type { UndoableAnswer } from "../../routes/config/http/envelope.shared.ts";
import { askDiscardChanges } from "../kit/question.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { hideAddForm } from "./addForm.ts";
import { keepHeightProperty } from "../kit/heightProperty.ts";
import { offerChannelsUndo } from "./tags.ts";
import { processServiceDisplays } from "../kit/render.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { rowSavesOf } from "./inlineEdit.ts";
import { setInputValue } from "../kit/controls.ts";
import { showServiceOrderWarning } from "../services/saveQueue.ts";
import { showToast } from "../kit/toast.ts";
import { undoMayFocus } from "../kit/undo.ts";

/**
 * A tab of the channel editor.
 */
export type EditorTab = "details" | "sources";

/**
 * The part of an open edit form that its values do not carry: its tab, its open Settings, its scroll, and the id of the control inside it holding the focus, empty
 * when the focus sits elsewhere or on a control with no id.
 */
export interface EditFormView {

  readonly expanded: readonly string[];
  readonly focusedId: string;
  readonly scroll: number;
  readonly tab: string;
}

/**
 * A load of a channel's edit form in flight: whether a close has marked it closed, its promise, and the tab a first open asks for.
 */
interface EditFormLoad {

  closed: boolean;
  done: Promise<void>;
  readonly tab: EditorTab;
}

/**
 * What a load of an edit form read from its route: the form, or the sentence of why it did not load.
 */
type EditFormAnswer = { readonly editor: Markup } | { readonly error: string };

/**
 * A press of a submit, as the dispatcher hands it on: its default and the form it submits.
 */
type SubmitPress = Pick<Event, "preventDefault" | "target">;

/* The edit form loads in flight per channel key. showEditForm registers its load here before its waits, so a second Edit on the row joins the first rather than
 * fetching again, an edit save waits on the row's entry before it reads the form, and hideEditForm marks the entry closed and drops it, which tells a load still
 * waiting on the server to drop its answer and a save waiting on the load to send nothing.
 */
const editFormLoads = new Map<string, EditFormLoad>();

/* The open edit forms that missed an update: a reload of the form was dropped or failed while it held the user's changes, so it stays the render from before the
 * update. A save reads the mark and loads the form again when the user has since undone those changes. The mark is kept by the form node, so a reload that places a
 * new form, a close and a removal each take it with the node, and only a form a reload left in place carries it, never the next channel's form in the one shell.
 */
const missedUpdates = new WeakSet<HTMLFormElement>();

// The selector, inside its row, of the control that opened the editor, which finds that control as the editor closes. A selector stands in for the element because
// an update can rebuild the row while the dialog is open. The tab a first open asks for names it: Sources opens from the row's Sources cell, whichever control asked,
// because the health panel's own Open Sources is hidden by then.
const EDIT_BUTTON = "[data-click-action=\"" + ACTIONS.showEditForm + "\"]";
const EDITOR_OPENERS: Readonly<Record<EditorTab, string>> = { details: EDIT_BUTTON, sources: ".sources-cell" };
let editorOpener = EDIT_BUTTON;

// The Discard Changes question the editor last asked, which a refused save closes, as the editor's own question, and null before any.
let discardQuestion: Nullable<Question> = null;

// The page's signal, which ends the measure of each placed form's foot as a page closes, held from the editor's start, and null before it.
let pageSignal: Nullable<AbortSignal> = null;

// The fields of a save's body read from the form's own controls, which the body carries apart from the identity fields.
const SOURCE_FIELDS = [ "anchor", "automaticRanking", "on", "order", "remove", "reset" ];

/**
 * Reads the channel key a channel's form posts under, which the server renders in every channel form.
 * @param form - The form.
 * @returns The key.
 * @throws An Error when the form posts no key.
 */
function formKey(form: HTMLFormElement): string {

  const key = new FormData(form).get("key");

  if(typeof key !== "string") {

    throw new Error("The page holds a channel form that posts no key.");
  }

  return key;
}

/**
 * Reads a channel's edit form the shell holds.
 * @param key - The channel's key.
 * @returns The form, or null while the shell holds none for the channel.
 */
function editFormOf(key: string): Nullable<HTMLFormElement> {

  const form = document.getElementById("edit-channel-form-" + key);

  return (form instanceof HTMLFormElement) ? form : null;
}

/* Open a channel's edit form, or load an open untouched form again on its row's new render. The server builds the form, so the open fetches it, and the dialog opens
 * when the form lands, the display row staying on screen. The open first lets its row's saves land, starting the inline tag menu's when the menu is open on the row,
 * so the form is the render those saves produce rather than one their patch would land on, which the open form would hold and a save from it would write back. The
 * display row the fetch was made against is kept, and when the answer lands the open checks the row again, in order: a row gone drops the answer; a save of the row
 * started meanwhile loads again once it lands, ahead of the next check because that save's own render closes the cell editor it was started from; a cell editor
 * open on the row or an open form the user has since changed drops the answer, marking that form as one that missed an update; and an open tag menu or a display
 * row an update rebuilt meanwhile loads again on the newer render. A save can start during the wait only on a first open, because the dialog covers its display
 * row's cells and tag menu, so the save check never loads again over a form the user changed. Placing the form records its values, the baseline that tells an
 * untouched editor from one holding the user's changes, and restores the view the open form had, its tab, its open Settings, its scroll and then its focus, read as
 * the new form replaces it, so a tab change or a focus move during the wait is kept. A first open has no view to restore, so it shows the tab asked for and gives
 * the focus to that tab's first field. A failed answer shows the reason. A failed first open leaves the row as it was. A failed reload closes an untouched editor,
 * because its form is older than the channel it edits, and leaves a form the user changed during the wait open with the typing, marked as a reload that lands marks
 * it.
 *
 * One shell serves every channel. A new open marks any other channel's load closed, and an open form that loses its reload this way is marked as having missed that
 * update. An answer that lands while the shell holds another channel's form is dropped when the user has changed that form, and otherwise closes that editor first,
 * which applies whatever its row held.
 */
export async function showEditForm(key: string, tab: EditorTab = "details"): Promise<void> {

  const joined = editFormLoads.get(key);

  if(joined) {

    return joined.done;
  }

  if(channelTable.editorKey() !== key) {

    for(const [ other, otherLoad ] of editFormLoads) {

      otherLoad.closed = true;
      editFormLoads.delete(other);
      markMissedUpdate(other);
    }
  }

  // The load's promise reads settled until the load below replaces it, which it does before anything reads it.
  const load: EditFormLoad = { closed: false, done: Promise.resolve(), tab };

  editFormLoads.set(key, load);
  load.done = loadEditForm(key, load).finally(() => {

    if(editFormLoads.get(key) === load) {

      editFormLoads.delete(key);
    }
  });

  return load.done;
}

/**
 * Loads a channel's form from its route and places it, under the checks showEditForm states.
 * @param key - The channel's key.
 * @param load - The load.
 */
async function loadEditForm(key: string, load: EditFormLoad): Promise<void> {

  for(;;) {

    if(tagDropdownKey() === key) {

      // eslint-disable-next-line no-await-in-loop -- The menu's save must land before the row's form is read, and a new render takes another turn of the loop.
      await saveTagDropdownIfChanged();
      dropdowns.close();
    }

    const saves = rowSavesOf(key);

    if(saves) {

      // eslint-disable-next-line no-await-in-loop -- The row's saves must land before its form is read, and a new render takes another turn of the loop.
      await Promise.all(saves);
    }

    const displayRow = document.getElementById("display-row-" + key);

    if((editFormLoads.get(key) !== load) || !displayRow) {

      return;
    }

    // eslint-disable-next-line no-await-in-loop -- Each turn of the loop fetches the newest render, which the previous turn's checks found it needed.
    const answer = await fetchEditForm(key);

    if(editFormLoads.get(key) !== load) {

      return;
    }

    const current = document.getElementById("display-row-" + key);

    if(!current) {

      return;
    }

    if("error" in answer) {

      showToast(answer.error, { type: "error" });

      const state = channelTable.editorState(key);

      if(state === "changed") {

        markMissedUpdate(key);
      } else if(state === "untouched") {

        hideEditForm(key);
      }

      return;
    }

    if(rowSavesOf(key)) {

      continue;
    }

    if(channelTable.editorState(key) === "changed") {

      markMissedUpdate(key);

      return;
    }

    if((tagDropdownKey() === key) || (current !== displayRow)) {

      continue;
    }

    const other = channelTable.editorKey();

    if((other !== null) && (other !== key)) {

      if(channelTable.editorState(other) === "changed") {

        return;
      }

      hideEditForm(other);
    }

    const view = readEditFormView(key);
    const isFirstOpen = channelTable.editorKey() !== key;

    if(isFirstOpen) {

      editorOpener = EDITOR_OPENERS[load.tab];
    }

    channelTable.placeEditForm(key, answer.editor);
    channelTable.recordEditForm(key);
    settleEditForm(pageElement("#edit-channel-form-" + key, HTMLFormElement), isFirstOpen ? { ...view, tab: load.tab } : view, isFirstOpen);

    return;
  }
}

/**
 * Fetches a channel's edit form. Its failure's sentence is returned rather than shown, because the load shows it only while it is still the row's load.
 * @param key - The channel's key.
 * @returns The form, or the sentence of why it did not load.
 */
async function fetchEditForm(key: string): Promise<EditFormAnswer> {

  const failure = "Failed to load the channel editor";

  try {

    const answer = await readAnswer<ChannelEditForm>(await fetch("/config/channels/" + encodeURIComponent(key) + "/edit-form",
      { headers: { "Accept": "application/json" } }));

    return answer.success ? { editor: answer.editor } : { error: refusalSentence(failure, answer) };
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the editor did not load, so the console alone carries what failed.
    console.error("Channel edit form request failed.", error);

    return { error: failureSentence(failure, thrownMessage(error)) };
  }
}

/* Set what a form just placed needs and its markup does not hold: the view, its icons, the listener that keeps a row's suggestions on its address and Next Tune
 * Tries on the Automatic Ranking select, which goes with the form node, and the measure of its foot's height, written on the shell's content, whose room at its
 * foot reads it. The page's dispatcher carries no input event, so the form listens for it, and a select fires one as its value changes. A row's suggestions run
 * as it expands, so a form with its rows closed asks the discovery route for nothing. The foot's measure starts once the tab is set, because the tab decides
 * which of the foot's buttons show, so the height it writes as it starts is the one the focus restored below reads. It ends itself once the form leaves the
 * shell, so a hide, a reload's new form and the row's removal each end it with no call of their own.
 */
function settleEditForm(form: HTMLFormElement, view: EditFormView, isFirstOpen: boolean): void {

  const content = pageElement("#channel-editor-content", HTMLElement);

  setEditorTab(form, view.tab);

  if(pageSignal) {

    keepHeightProperty(elementIn(form, ".form-buttons", HTMLElement), { holder: content, property: FOOT_HEIGHT_PROPERTY, signal: pageSignal, writeAtStart: true });
  }

  for(const row of sourceRowsOf(form)) {

    if(view.expanded.includes(attributeOf(row, "data-source-key"))) {

      setSourceSettings(row, true);
    }
  }

  content.scrollTop = view.scroll;
  processServiceDisplays();
  form.addEventListener("input", (event) => {

    const control = event.target;

    if(!(control instanceof HTMLInputElement) && !(control instanceof HTMLSelectElement)) {

      return;
    }

    if(control.name.startsWith("url:")) {

      suggestForSourceRow(ancestorOf(control, ".source-row", HTMLElement));
    } else if(control.name === "automaticRanking") {

      refreshSourcesView(form);
    }
  });

  if(view.focusedId) {

    document.getElementById(view.focusedId)?.focus();
  } else if(isFirstOpen) {

    form.querySelector<HTMLElement>("#edit-panel-" + view.tab + " input:not([type=\"hidden\"]), #edit-panel-" + view.tab + " select")?.focus();
  }
}

// Show one of the editor's tabs. The form's one attribute decides which panel and footer buttons the stylesheet shows. Each tab stays a Tab stop, because a tab is a
// button a keyboard reaches and presses without having to know the arrow keys.
function setEditorTab(form: HTMLFormElement, tab: string): void {

  form.setAttribute("data-editor-tab", tab);

  for(const control of form.querySelectorAll("[role=\"tab\"]")) {

    control.setAttribute("aria-selected", String(control.getAttribute("data-editor-tab") === tab));
  }
}

// A tab or the Sources summary shows its tab and leaves the focus on that tab, because the summary it may have pressed goes out of sight.
function switchEditorTab(control: Element): void {

  const form = formOf(control);

  setEditorTab(form, attributeOf(control, "data-editor-tab"));
  elementIn(form, "[role=\"tab\"][aria-selected=\"true\"]", HTMLElement).focus();
}

// The arrow keys, Home and End move between the tabs, the selection following the focus, and every other key is left to the page.
function moveEditorTab(control: Element, event: Event): void {

  const tabs = Array.from(control.parentElement?.querySelectorAll("[role=\"tab\"]") ?? []);
  const index = tabs.indexOf(control);
  const steps: Readonly<Record<string, number>> = { ArrowLeft: index - 1, ArrowRight: index + 1, End: tabs.length - 1, Home: 0 };
  const next = ("key" in event) ? steps[String(event.key)] : undefined;

  if(next === undefined) {

    return;
  }

  event.preventDefault();

  const target = tabs.at(next % tabs.length);

  if(target) {

    switchEditorTab(target);
  }
}

// Show a control the form needs the user at: its tab, its row's Settings and then the control itself.
function revealEditorControl(form: HTMLFormElement, control: HTMLElement): void {

  setEditorTab(form, control.closest("#edit-panel-sources") ? "sources" : "details");

  const row = control.closest(".source-row");

  if(row) {

    setSourceSettings(row, true);
  }

  control.focus();
}

// Reveal the control of the first error a save's answer names, each keyed by the field or by <sourceKey>.<field>, which is the name:key the control posts under.
function revealFirstError(form: HTMLFormElement, errors: object): void {

  const names = new Set(Object.keys(errors).map((field) => {

    const dot = field.lastIndexOf(".");

    return (dot === -1) ? field : field.slice(dot + 1) + ":" + field.slice(0, dot);
  }));
  const control = Array.from(form.elements).find((element): element is HTMLElement => (element instanceof HTMLElement) && names.has(element.getAttribute("name") ?? ""));

  if(control) {

    revealEditorControl(form, control);
  }
}

/* Read the body of a save from its form: identity at the top, as the form's text, and one row per source whose fields are live, the original beside a custom source
 * having none. An order, switches, anchors and the automatic-ranking choice go only when they differ from what the form opened with, so a save from a form whose list
 * moved since it opened names no order the user never set. The form's own opening serialization is what they compare against. The anchors are each live row whose
 * toggle differs from its service's anchor, read the same way at the form's opening, so a save names no anchor the user never set and one returning every toggle to
 * its service's posts none. The choice posts as null for following the Services tab, which clears what the channel holds, and as true or false for the channel's
 * own.
 */
function readEditorBody(form: HTMLFormElement): Record<string, unknown> {

  const formData = new FormData(form);
  const opened = new URLSearchParams(editFormBaseline(form) ?? "");
  const data: Record<string, unknown> = {};

  for(const [ name, value ] of formData.entries()) {

    if(!name.includes(":") && !SOURCE_FIELDS.includes(name)) {

      data[name] = value;
    }
  }

  const order = formData.getAll("order").map(String);
  const offOf = (keys: readonly string[], on: readonly string[]): string[] => keys.filter((sourceKey) => !on.includes(sourceKey)).toSorted();
  const off = offOf(order, formData.getAll("on").map(String));

  data["sources"] = order.filter((sourceKey) => formData.has("url:" + sourceKey)).map((sourceKey) => ({ channelSelector: formData.get("channelSelector:" + sourceKey),
    key: sourceKey, profile: formData.get("profile:" + sourceKey), url: formData.get("url:" + sourceKey) }));

  if(order.join() !== opened.getAll("order").join()) {

    data["order"] = order;
  }

  if(off.join() !== offOf(opened.getAll("order"), opened.getAll("on")).join()) {

    data["off"] = off;
  }

  const toggles = Array.from(form.querySelectorAll<HTMLInputElement>("[name=\"anchor\"]:not(:disabled)"));
  const anchorsOf = (anchored: readonly string[]): Record<string, boolean> => Object.fromEntries(toggles.filter((toggle) => anchored.includes(toggle.value) !==
    (toggle.getAttribute("data-service-anchored") === "true")).map((toggle) => [ toggle.value, anchored.includes(toggle.value) ]));
  const anchors = anchorsOf(formData.getAll("anchor").map(String));

  if(JSON.stringify(anchors) !== JSON.stringify(anchorsOf(opened.getAll("anchor")))) {

    data["anchors"] = anchors;
  }

  const ranking = formData.get("automaticRanking");

  if((ranking !== null) && (ranking !== opened.get("automaticRanking"))) {

    data["automaticRanking"] = (ranking === "") ? null : (ranking === "true");
  }

  if(formData.get("reset") === "true") {

    data["reset"] = true;
  }

  if(formData.has("remove")) {

    data["remove"] = formData.getAll("remove");
  }

  return data;
}

// Mark a channel's open edit form as one that missed an update.
function markMissedUpdate(key: string): void {

  const form = editFormOf(key);

  if(form) {

    missedUpdates.add(form);
  }
}

/**
 * Closes a channel's editor: the form leaves the shell, the dialog closes, and the update the row held while the editor was open applies, followed by the patch of the
 * save or revert that closed it. A load in flight for the row is dropped, so its answer places no form, and marked closed first, so a save waiting on it sends
 * nothing, even once a new Edit has opened the form again under a load of its own. A dialog holding the focus gives it to the control that opened the editor through
 * channelTable.focusRowControl, last because the held update and the patch each rebuild the display row, so the page follows the control and a rebuilt row the
 * stylesheet hides hands it to its nearest shown neighbor's. A focus on the page's body counts as the dialog's, because a click on a button focuses nothing in some
 * browsers, as does one on the Discard Changes question above it, which closes with it, and a focus on a control outside the dialog stays there.
 * @param key - The channel's key.
 * @param patch - The patch of the save or revert that closed it, none for a close with nothing to apply.
 */
export function hideEditForm(key: string, patch?: ChannelPatch): void {

  const active = document.activeElement;
  const focused = (channelTable.editorKey() === key) && ((active === document.body) || Boolean(active?.closest("#channel-editor, #" + QUESTION_IDS.dialog)));
  const load = editFormLoads.get(key);

  channelTable.removeEditForm(key);

  if(load) {

    load.closed = true;
  }

  editFormLoads.delete(key);
  channelTable.releaseRow(key);
  channelTable.applyPatch(patch);

  if(focused) {

    channelTable.focusRowControl(key, editorOpener);
  }
}

/**
 * Asks Discard Changes over a changed editor, in the page's question dialog rather than a native confirm, because Safari drops a confirm opened from an Escape
 * keydown as soon as it shows. The question stacks over the editor as the editor's own.
 * @param key - The channel the editor holds.
 * @returns Whether the person chose Discard while the editor still holds the channel.
 */
async function discardAsked(key: string): Promise<boolean> {

  const name = attributeOf(pageElement("#edit-channel-form-" + key, HTMLFormElement), "data-channel-name");

  discardQuestion = askDiscardChanges(pageElement("#channel-editor", HTMLDialogElement), "Your changes to " + name + " have not been saved.");

  return (await discardQuestion.answer) && (channelTable.editorKey() === key);
}

/**
 * Answers the dialog's X, which its Escape clicks. A stray press of a key or a corner should lose no typing, so a changed editor asks Discard Changes first, and
 * Cancel, which says what it does, discards at once.
 */
export async function closeChannelEditor(): Promise<void> {

  const key = channelTable.editorKey();

  if(key === null) {

    return;
  }

  if((channelTable.editorState(key) !== "changed") || await discardAsked(key)) {

    hideEditForm(key);
  }
}

/**
 * Reads the part of a channel's open edit form that its values do not carry, which showEditForm reads as a reloaded form replaces the open one and restores on the
 * new render.
 * @param key - The channel's key.
 * @returns The form's view.
 */
export function readEditFormView(key: string): EditFormView {

  const form = editFormOf(key);
  const focused = document.activeElement;

  return { expanded: form ? expandedSourceRows(form) : [], focusedId: (focused && form?.contains(focused)) ? focused.id : "",
    scroll: form ? pageElement("#channel-editor-content", HTMLElement).scrollTop : 0, tab: form?.getAttribute("data-editor-tab") ?? "details" };
}

/**
 * Resets a field of a channel's edit form to its predefined default: the default its data-default attribute carries is set, the modified treatment goes (the dot
 * and the reset button), and input and change events go out, so what follows a field, the tag boxes' hidden field among them, follows it as the settings form's
 * reset does.
 * @param inputId - The field's id.
 */
export function resetChannelField(inputId: string): void {

  const input = document.getElementById(inputId);

  if(!(input instanceof HTMLInputElement) && !(input instanceof HTMLSelectElement) && !(input instanceof HTMLTextAreaElement)) {

    return;
  }

  const defaultValue = input.getAttribute("data-default");

  if(defaultValue === null) {

    return;
  }

  setInputValue(input, defaultValue);

  const row = input.closest(".form-row");

  if(row) {

    row.querySelector(".modified-dot")?.remove();
    row.querySelector(".btn-reset")?.remove();
  }

  input.dispatchEvent(new Event("input", { bubbles: true }));
  input.dispatchEvent(new Event("change", { bubbles: true }));
}

/* Submit a channel's form, an add or an edit. An edit made while its row's form loads again on a new render waits for that load, whatever it settles to, and then
 * submits the form the page holds for the row, because until the new form lands the open one is the render from before the update, and a save from it would undo
 * the update. A Cancel or a failed reload that closes the editor during the wait marks the load closed, so the edit sends nothing even when a new Edit has opened the
 * form again, and a removal takes the form with its row, so the edit finds none to send. A form that missed an update while it held the user's changes, and that
 * matches the values it opened with again by the time of the save, loads again first through the same open, and the edit waits for that load as it waits for any,
 * so it sends the channel's newest values rather than the render from before the update. A marked form that still holds the user's changes saves them as they stand.
 * Controls the browser would refuse are shown to the user on their own tab, because the form opts out of the browser's own check, whose bubble cannot point at a
 * control on a tab out of sight. An edit closes its editor through hideEditForm, which applies the save's patch once the form has left the shell, so the patch finds
 * the row with no editor open and applies at once, rather than loading the form of an editor the save is closing again. A new channel posts to the channel list,
 * and an edit puts to the channel's own route.
 */
export async function submitChannelForm(event: SubmitPress, action: "add" | "edit"): Promise<void> {

  event.preventDefault();

  const submitted = event.target;

  if(!(submitted instanceof HTMLFormElement)) {

    throw new Error("The page holds no channel form where a submit reads one.");
  }

  let form = submitted;

  if(action === "edit") {

    const key = formKey(form);
    const marked = editFormOf(key);

    if(marked && missedUpdates.has(marked) && (channelTable.editorState(key) === "untouched")) {

      void showEditForm(key);
    }

    const load = editFormLoads.get(key);

    if(load) {

      await Promise.allSettled([load.done]);

      const reloaded = editFormOf(key);

      if(load.closed || !reloaded) {

        return;
      }

      form = reloaded;
    }
  }

  let data: Record<string, unknown> = {};

  if(action === "add") {

    data = Object.fromEntries(new FormData(form).entries());
  } else {

    const invalid = Array.from(form.elements).filter((control) => (control instanceof HTMLInputElement) || (control instanceof HTMLSelectElement) ||
      (control instanceof HTMLTextAreaElement)).find((control) => control.willValidate && !control.checkValidity());

    if(invalid) {

      revealEditorControl(form, invalid);
      invalid.reportValidity();

      return;
    }

    data = readEditorBody(form);
  }

  const failure = "Failed to save channel";
  const url = (action === "add") ? "/config/channels" : ("/config/channels/" + encodeURIComponent(formKey(form)));
  const request = { body: JSON.stringify(data), headers: { "Accept": "application/json", "Content-Type": "application/json" },
    method: (action === "add") ? "POST" : "PUT" };

  // A refusal says why in its toast, and an edit's refusal naming fields shows the first of them on its tab as well.
  const answer = await requestAnswer<ChannelSave>(async () => readAnswer(await fetch(url, request)), { failure, refuse: (refusal) => {

    failureOutcomes(failure).refuse(refusal);

    // A save refused while the discard question stands closes the question first, so the focus the error takes is never beneath an overlay.
    const errors = ("errors" in refusal) ? refusal.errors : undefined;

    if((action === "edit") && (typeof errors === "object") && (errors !== null) && form.isConnected) {

      discardQuestion?.close();
      revealFirstError(form, errors);
    }
  } });

  if(!answer) {

    return;
  }

  showToast(answer.message ?? "", { type: "success" });

  if(action === "edit") {

    hideEditForm(answer.key, answer.patch);
  } else {

    channelTable.applyPatch(answer.patch);
    hideAddForm();
  }

  if(answer.serviceWarning) {

    showServiceOrderWarning(answer.serviceWarning);
  }
}

/**
 * Reverts a channel's override to its predefined defaults at once, its toast offering Undo. An editor holding unsaved edits for the channel asks Discard Changes
 * first, since the revert takes those edits with the form. The editor closes before the revert's patch applies, so the patch finds the row with no editor open and
 * applies at once, rather than loading the form of an editor the revert is closing again, and before the Undo is offered, so the toast stands on the page.
 * @param key - The channel's key.
 */
export async function revertChannel(key: string): Promise<void> {

  if((channelTable.editorKey() === key) && (channelTable.editorState(key) === "changed") && !(await discardAsked(key))) {

    return;
  }

  const answer = await requestAnswer<ChannelSave & UndoableAnswer>(async () => readAnswer(await fetch("/config/channels/" + encodeURIComponent(key) + "/revert",
    { headers: { "Content-Type": "application/json" }, method: "POST" })), { failure: "Failed to revert channel" });

  if(!answer) {

    return;
  }

  const focus = undoMayFocus((element) => element.getAttribute("data-click-action") === ACTIONS.revertChannel);

  hideEditForm(key, answer.patch);
  offerChannelsUndo(answer.message ?? "", { focus, previous: answer.previous, type: "success", words: "Channel '" + key + "' restored." });
}

/**
 * Collects the edit form's checked tag boxes into its hidden tags field, which the form submits, as any tag box changes.
 * @param formRow - The form row the tag boxes stand in.
 */
export function updateTagsHidden(formRow: Element): void {

  const tags = Array.from(formRow.querySelectorAll(".tag-checkbox:checked"), (box) => attributeOf(box, "data-tag"));
  const hidden = formRow.querySelector<HTMLInputElement>("input[type=\"hidden\"][name=\"tags\"]");

  if(hidden) {

    hidden.value = tags.toSorted().join(", ");
  }
}

/**
 * Starts the channel editor: the loader the channel table calls to load an untouched form again on its row's new render, and the actions of the editor, its
 * tabs, its close and its fields.
 * @param signal - The page's signal, which ends the measure of each placed form's foot.
 */
export function startChannelEditor(signal: AbortSignal): void {

  pageSignal = signal;
  registerEditFormLoader(async (key) => showEditForm(key));

  registerAction(ACTIONS.closeChannelEditor, () => {

    void closeChannelEditor();
  });

  registerAction(ACTIONS.hideEditForm, (target) => {

    hideEditForm(attributeOf(target, "data-channel-key"));
  });

  registerAction(ACTIONS.moveEditorTab, (target, event) => {

    moveEditorTab(target, event);
  });

  // A row's Sources cell and the health panel's Open Sources open the channel's editor on its Sources tab.
  registerAction(ACTIONS.openChannelSources, (target) => {

    void showEditForm(attributeOf(target, "data-channel-key"), "sources");
  });

  registerAction(ACTIONS.resetChannelField, (target) => {

    resetChannelField(attributeOf(target, "data-field-id"));
  });

  registerAction(ACTIONS.revertChannel, (target) => {

    void revertChannel(attributeOf(target, "data-channel-key"));
  });

  registerAction(ACTIONS.showEditForm, (target) => {

    void showEditForm(attributeOf(target, "data-channel-key"));
  });

  registerAction(ACTIONS.submitChannelFormAdd, (_target, event) => {

    void submitChannelForm(event, "add");
  });

  registerAction(ACTIONS.submitChannelFormEdit, (_target, event) => {

    void submitChannelForm(event, "edit");
  });

  registerAction(ACTIONS.switchEditorTab, (target) => {

    switchEditorTab(target);
  });

  registerAction(ACTIONS.updateTagsHidden, (target) => {

    updateTagsHidden(ancestorOf(target, ".form-row", HTMLElement));
  });
}
