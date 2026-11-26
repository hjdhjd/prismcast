/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * topLayer.helpers.ts: The browser's top layer as the synthetic DOM's tests meet it, which happy-dom does not render: the one model of its rules, the stand-in
 * the DOM tier installs on every window it builds, and the record a row reads of what that stand-in holds.
 *
 * The model keeps the top layer's elements in the order each entered it, the last one on top, and states each rule a call meets once: a popover call refused
 * on an element with no popover attribute, a show refused off the page, a show of an open popover and a hide of a closed one doing nothing, an auto popover's
 * show hiding every other open auto popover while a manual one leaves them open, a modal show refused on a dialog off the page or open and not modal and
 * returning on one already modal, and an element leaving the top layer with no event as it leaves the page. What a change tells the page goes through the
 * model's host. The stand-in's host fires the events and marks the element, and installTopLayerShim builds on the same model with a host that fires and marks
 * nothing, since the in-page functions it serves read neither.
 *
 * The stand-in rests on happy-dom's public surface alone. It marks an open popover and a modal dialog with an attribute of its own, and rewrites :popover-open
 * and :modal to those marks in matches, closest, querySelector and querySelectorAll on elements, documents and fragments. happy-dom keeps each query's, match's
 * and computed style's answer until the page's elements change, and the mark is such a change, so every show and hide is read afresh. One style rule ahead of
 * the page's sheets keeps a closed popover undisplayed, written with :where so a display the page gives a popover wins over it as it wins over the browser's
 * own rule. An observer, watching only while the top layer holds an element, takes the mark off an element found off the page.
 *
 * The patches sit on happy-dom's exported prototypes, which every window of the process shares, so they are made once for the process and act only for a
 * document the stand-in holds state for: any other document keeps happy-dom's own answers, an absent showPopover among them. What the DOM tier models through
 * the stand-in, and where it differs from a browser on purpose, is stated in the header of test/helpers/dom.helpers.ts.
 */
import { Document, DocumentFragment, Element, Event, EventTarget, HTMLButtonElement, HTMLDialogElement, HTMLElement, MouseEvent } from "happy-dom";
import type { MutationObserver, Node, Window } from "happy-dom";

// The attribute the stand-in marks an open popover with, and the one it marks a modal dialog with, which :popover-open and :modal are rewritten to.
const POPOVER_MARK = "data-harness-popover-open";
const MODAL_MARK = "data-harness-modal";

// The selectors the stand-in answers, each matched as a whole pseudo-class name, so a longer name opening with :modal or :popover-open stands as written.
const TOP_LAYER_SELECTORS = /:(modal|popover-open)(?![\w-])/g;

// The tree the observer watches: every node added or removed anywhere in the document.
const OBSERVED_TREE = { childList: true, subtree: true };

/**
 * The state a popover's toggle events name on each side of a change.
 */
type ToggleState = "closed" | "open";

/**
 * One change of a popover's state as its events report it: the state before, the state after, and the element that caused it, or null for a script's own call.
 */
interface ToggleChange {

  readonly newState: ToggleState;
  readonly oldState: ToggleState;
  readonly source: Element | null;
}

/**
 * What a top layer tells its host of each change it makes, and how it refuses a call.
 */
interface TopLayerHost {

  /**
   * Fires beforetoggle on a popover at once.
   * @param element - The popover.
   * @param change - The change it announces.
   * @returns False when a listener canceled a show, which keeps the show from happening.
   */
  beforeToggle(element: Element, change: ToggleChange): boolean;

  /**
   * Writes or clears the mark an element in the top layer carries.
   * @param element - The element.
   * @param present - Whether the element is in the top layer.
   * @param kind - Whether it is there as a modal dialog or as a popover.
   */
  mark(element: Element, present: boolean, kind: "modal" | "popover"): void;

  /**
   * Throws the DOMException the browser throws for a call it refuses.
   * @param name - The exception's name.
   * @param message - Its sentence.
   */
  refuse(name: "InvalidStateError" | "NotSupportedError", message: string): never;

  /**
   * Queues toggle on a popover for after the task that changed it.
   * @param element - The popover.
   * @param change - The change it reports.
   */
  toggle(element: Element, change: ToggleChange): void;
}

/**
 * How a popover call was made: the element that caused it, and whether a refusal throws, as a script's call does, or passes in silence, as a press does.
 */
interface PopoverCall {

  readonly source?: Element | null;
  readonly throwing?: boolean;
}

/**
 * Reads whether an element is an auto popover: its popover attribute empty or auto, in any case, which the browser reads as the auto state.
 * @param element - The element.
 * @returns Whether it is.
 */
function isAutoPopover(element: Element): boolean {

  const value = element.getAttribute("popover");

  return (value !== null) && [ "", "auto" ].includes(value.toLowerCase());
}

/**
 * One top layer: its elements in the order each entered it, and every rule a call on it meets.
 */
export class TopLayer {

  /**
   * The elements in the top layer, in the order each entered it, the last on top. The array is the layer's own state, which installTopLayerShim hands its rows
   * as the elements its top layer shows.
   */
  readonly elements: Element[];

  readonly #host: TopLayerHost;
  readonly #modal = new Set<Element>();

  /**
   * Makes a top layer.
   * @param options - The layer's options.
   * @param options.elements - The array the layer keeps its elements in, empty. Defaults to a new one.
   * @param options.host - What the layer tells of each change and how it refuses a call.
   */
  constructor({ elements = [], host }: { readonly elements?: Element[]; readonly host: TopLayerHost }) {

    this.elements = elements;
    this.#host = host;
  }

  /**
   * Reads whether an element is in the top layer.
   * @param element - The element.
   * @returns Whether it is.
   */
  isOpen(element: Element): boolean {

    return this.elements.includes(element);
  }

  /**
   * Reads whether a dialog is in the top layer as a modal dialog.
   * @param dialog - The dialog.
   * @returns Whether it is.
   */
  isModal(dialog: Element): boolean {

    return this.#modal.has(dialog) && this.isOpen(dialog);
  }

  /**
   * Shows a popover: refused on an element with no popover attribute or off the page, nothing for one already open, and otherwise announced by beforetoggle,
   * which a listener can cancel, then added to the top of the layer, an auto popover first hiding every other open auto popover, the topmost first.
   * @param element - The popover.
   * @param call - How the call was made.
   */
  showPopover(element: Element, { source = null, throwing = true }: PopoverCall = {}): void {

    const change: ToggleChange = { newState: "open", oldState: "closed", source };

    // The browser checks the call again once beforetoggle's listeners have run, since one of them may have shown the popover or taken it off the page.
    if(!this.#check(element, false, throwing) || !this.#host.beforeToggle(element, change) || !this.#check(element, false, throwing)) {

      return;
    }

    if(isAutoPopover(element)) {

      for(const other of this.#openAutoPopovers().toReversed()) {

        this.hidePopover(other, { throwing: false });
      }
    }

    this.#enter(element, "popover");
    this.#host.toggle(element, change);
  }

  /**
   * Hides a popover: refused on an element with no popover attribute, nothing for one already closed, and otherwise announced by beforetoggle and taken out of
   * the layer.
   * @param element - The popover.
   * @param call - How the call was made.
   */
  hidePopover(element: Element, { source = null, throwing = true }: PopoverCall = {}): void {

    const change: ToggleChange = { newState: "closed", oldState: "open", source };

    if(!this.#check(element, true, throwing)) {

      return;
    }

    this.#host.beforeToggle(element, change);

    // A listener of beforetoggle may have hidden the popover or taken it off the page meanwhile.
    if(!this.#check(element, true, false)) {

      return;
    }

    this.#leave(element);
    this.#host.toggle(element, change);
  }

  /**
   * Runs a press on a button naming a popover, by its action: show only shows, hide only hides, and toggle does whichever the popover's state calls for, the
   * button the change's source. A press refuses nothing aloud.
   * @param element - The popover the button names.
   * @param action - The button's action.
   * @param source - The button.
   */
  invoke(element: Element, action: "hide" | "show" | "toggle", source: Element): void {

    const open = this.isOpen(element);

    if(((action === "show") && open) || ((action === "hide") && !open)) {

      return;
    }

    if(open) {

      this.hidePopover(element, { source, throwing: false });

      return;
    }

    this.showPopover(element, { source, throwing: false });
  }

  /**
   * Shows a dialog as a modal dialog: nothing for one already modal, refused on one open and not modal or off the page, and otherwise added to the top of the
   * layer once every open auto popover has left it with no event, as Safari closes them.
   * @param dialog - The dialog.
   * @param open - Opens the dialog as happy-dom's own show does, setting its open attribute.
   */
  showModal(dialog: HTMLDialogElement, open: () => void): void {

    if(dialog.open && this.isModal(dialog)) {

      return;
    }

    if(dialog.open) {

      this.#host.refuse("InvalidStateError", "The dialog is already open as a non-modal dialog.");
    }

    if(!dialog.isConnected) {

      this.#host.refuse("InvalidStateError", "The dialog is not on the page.");
    }

    for(const popover of this.#openAutoPopovers()) {

      this.remove(popover);
    }

    open();
    this.#modal.add(dialog);
    this.#enter(dialog, "modal");
  }

  /**
   * Closes a dialog, taking a modal one out of the layer first, so a listener of the close event happy-dom fires inside its own close reads the dialog closed,
   * as a listener of the browser's later event does.
   * @param dialog - The dialog.
   * @param close - Closes the dialog as happy-dom's own close does.
   */
  close(dialog: HTMLDialogElement, close: () => void): void {

    this.remove(dialog);
    close();
  }

  /**
   * Takes an element out of the layer with no event, as its leaving the page or losing its popover attribute does in the browser. Nothing for one outside it.
   * @param element - The element.
   */
  remove(element: Element): void {

    if(this.isOpen(element)) {

      this.#leave(element);
    }
  }

  /**
   * Takes every element that has left the page out of the layer with no event.
   */
  removeDisconnected(): void {

    for(const element of this.elements.filter((open) => !open.isConnected)) {

      this.remove(element);
    }
  }

  // The browser's check of a popover call: an element with no popover attribute refused, a call finding the popover already in the state it asks for doing
  // nothing, and a show of an element off the page refused. A popover the page took off the page leaves the layer first, as the browser hid it as it left, so
  // a hide of it does nothing where the stand-in's observer has not yet run.
  #check(element: Element, showing: boolean, throwing: boolean): boolean {

    if(!element.isConnected) {

      this.remove(element);
    }

    if(!element.hasAttribute("popover")) {

      return throwing ? this.#host.refuse("NotSupportedError", "The element is not a popover.") : false;
    }

    if(this.isOpen(element) !== showing) {

      return false;
    }

    if(!element.isConnected) {

      return throwing ? this.#host.refuse("InvalidStateError", "The popover is not on the page.") : false;
    }

    return true;
  }

  // Puts an element on top of the layer and marks it.
  #enter(element: Element, kind: "modal" | "popover"): void {

    this.elements.push(element);
    this.#host.mark(element, true, kind);
  }

  // Takes an element out of the layer and clears its mark.
  #leave(element: Element): void {

    this.elements.splice(this.elements.indexOf(element), 1);
    this.#host.mark(element, false, this.#modal.has(element) ? "modal" : "popover");
    this.#modal.delete(element);
  }

  // The open auto popovers, from the bottom of the layer up.
  #openAutoPopovers(): Element[] {

    return this.elements.filter((element) => !this.#modal.has(element) && isAutoPopover(element));
  }
}

/**
 * The event a popover's beforetoggle and toggle are, naming the change's states and its source, which happy-dom has no class for.
 */
class ToggleEvent extends Event {

  readonly newState: ToggleState;
  readonly oldState: ToggleState;
  readonly source: Element | null;

  /**
   * Makes the event, as the browser's own constructor takes it.
   * @param type - The event's type.
   * @param init - The change it reports, and whether a listener can cancel it, which a show's beforetoggle alone allows.
   */
  constructor(type: "beforetoggle" | "toggle", { cancelable = false, newState, oldState, source }: ToggleChange & { readonly cancelable?: boolean }) {

    super(type, { cancelable });

    this.newState = newState;
    this.oldState = oldState;
    this.source = source;
  }
}

/**
 * What the stand-in recorded of one ariaNotify call: its words, its priority, and the document or element it was made on.
 */
export interface TopLayerAnnouncement {

  readonly message: string;
  readonly priority: string;
  readonly target: Document | Element;
}

/**
 * What a row reads of a document's stand-in: every ariaNotify call made in it, in order, and the elements its top layer holds, the last on top.
 */
export interface TopLayerReading {

  readonly announcements: readonly TopLayerAnnouncement[];
  readonly elements: readonly Element[];
}

/**
 * One document's stand-in: its top layer, the toggle each popover has queued, the record of its announcements, and the observer that finds an element off
 * the page. It is the top layer's host, firing the events and writing the marks.
 */
class DocumentStandIn implements TopLayerHost {

  readonly announcements: TopLayerAnnouncement[] = [];
  readonly layer = new TopLayer({ host: this });
  readonly #clearTimer: Window["clearTimeout"];
  readonly #document: Document;
  readonly #observer: MutationObserver;
  readonly #queued = new Map<Element, { readonly oldState: ToggleState; readonly timer: NodeJS.Timeout }>();
  readonly #setTimer: Window["setTimeout"];
  readonly #window: Window;

  /**
   * Makes the stand-in of a window's document.
   * @param window - The window.
   */
  constructor(window: Window) {

    this.#clearTimer = window.clearTimeout.bind(window);
    this.#document = window.document;
    this.#setTimer = window.setTimeout.bind(window);
    this.#window = window;
    this.#observer = new window.MutationObserver(() => {

      this.layer.removeDisconnected();

      if(this.layer.elements.length === 0) {

        this.#observer.disconnect();
      }
    });
  }

  beforeToggle(element: Element, change: ToggleChange): boolean {

    return element.dispatchEvent(new ToggleEvent("beforetoggle", { ...change, cancelable: change.newState === "open" }));
  }

  mark(element: Element, present: boolean, kind: "modal" | "popover"): void {

    const name = (kind === "modal") ? MODAL_MARK : POPOVER_MARK;

    if(!present) {

      element.removeAttribute(name);

      return;
    }

    element.setAttribute(name, "");

    // The observer watches only while the top layer holds an element, so a page whose top layer stays empty pays for no record of its changes. Observing a node
    // already observed replaces its options, so a repeat changes nothing.
    this.#observer.observe(this.#document, OBSERVED_TREE);
  }

  refuse(name: "InvalidStateError" | "NotSupportedError", message: string): never {

    throw new this.#window.DOMException(message, name);
  }

  /* A popover's toggle fires a task after the change, and a second change before it fires replaces it, keeping the state the first started from, so a hide and
   * a show in one task make one toggle. The window's own timer functions, taken as the stand-in installs, queue it, since a toggle is the browser's task and a
   * row that stands in for the page's timers through window.setTimeout never takes it, and the window's close cancels it.
   */
  toggle(element: Element, change: ToggleChange): void {

    const earlier = this.#queued.get(element);

    if(earlier) {

      this.#clearTimer(earlier.timer);
    }

    const oldState = earlier?.oldState ?? change.oldState;
    const timer = this.#setTimer(() => {

      this.#queued.delete(element);
      element.dispatchEvent(new ToggleEvent("toggle", { ...change, oldState }));
    }, 0);

    this.#queued.set(element, { oldState, timer });
  }
}

// Each document the stand-in holds state for, and its state, which dies with the document.
const standIns = new WeakMap<Document, DocumentStandIn>();

// Whether this process has patched happy-dom's prototypes, which every window shares.
let patched = false;

/**
 * Reads the stand-in of the document a node belongs to.
 * @param node - The node, a document among them.
 * @returns The stand-in, or undefined for a document it holds no state for.
 */
function standInOf(node: Node): DocumentStandIn | undefined {

  return standIns.get((node instanceof Document) ? node : node.ownerDocument);
}

/**
 * Rewrites :popover-open and :modal to the stand-in's marks.
 * @param selector - The selector.
 * @returns The selector a held document's query reads.
 */
function rewriteSelector(selector: string): string {

  return selector.replace(TOP_LAYER_SELECTORS, (_match, name: string) => "[" + ((name === "modal") ? MODAL_MARK : POPOVER_MARK) + "]");
}

/**
 * Wraps a prototype's method in place.
 * @param prototype - The prototype that owns the method.
 * @param name - The method's name.
 * @param wrap - Makes the method that replaces it from the one it replaces.
 */
function wrapMethod(prototype: object, name: string, wrap: (original: (...args: unknown[]) => unknown) => (this: Node, ...args: unknown[]) => unknown): void {

  Object.defineProperty(prototype, name, { configurable: true, value: wrap(Reflect.get(prototype, name) as (...args: unknown[]) => unknown), writable: true });
}

/**
 * Adds a method happy-dom lacks to a prototype, present only on a node of a held document, so every other document's page still finds it absent.
 * @param prototype - The prototype.
 * @param name - The method's name.
 * @param method - The method.
 */
function addHeldMethod(prototype: object, name: string, method: (this: Node, ...args: unknown[]) => void): void {

  Object.defineProperty(prototype, name, {

    configurable: true,
    get(this: Node): typeof method | undefined {

      return standInOf(this) ? method : undefined;
    }
  });
}

/**
 * Runs a press's activation once its dispatch has ended uncanceled, as the browser does: the press's target or the button holding it, carrying popovertarget
 * for a popover on the page, runs its popovertargetaction on that popover. A disabled button and a form's submit button carry out no popover action.
 * @param event - The press.
 */
function runPopoverActivation(event: Event): void {

  const target = event.target;
  const standIn = (target instanceof Element) ? standInOf(target) : undefined;
  const button = (standIn && (target instanceof Element)) ? target.closest("button") : null;

  if(!standIn || !(button instanceof HTMLButtonElement) || button.disabled || ((button.type === "submit") && (button.form !== null))) {

    return;
  }

  const id = button.getAttribute("popovertarget");
  const popover = id ? button.ownerDocument.getElementById(id) : null;

  if(!(popover instanceof Element) || !popover.hasAttribute("popover")) {

    return;
  }

  const action = button.getAttribute("popovertargetaction")?.toLowerCase();

  standIn.layer.invoke(popover, ((action === "hide") || (action === "show")) ? action : "toggle", button);
}

/**
 * Patches happy-dom's exported prototypes for the stand-in, once for the process. Each patch acts only for a document the stand-in holds state for.
 */
function patchPrototypes(): void {

  if(patched) {

    return;
  }

  patched = true;

  const selectorMethods: [ object, string[] ][] = [

    [ Element.prototype, [ "closest", "matches", "querySelector", "querySelectorAll" ] ],
    [ Document.prototype, [ "querySelector", "querySelectorAll" ] ],
    [ DocumentFragment.prototype, [ "querySelector", "querySelectorAll" ] ]
  ];

  for(const [ prototype, names ] of selectorMethods) {

    for(const name of names) {

      wrapMethod(prototype, name, (original) => function(this: Node, selector: unknown, ...rest: unknown[]): unknown {

        return original.call(this, ((typeof selector === "string") && standInOf(this)) ? rewriteSelector(selector) : selector, ...rest);
      });
    }
  }

  addHeldMethod(HTMLElement.prototype, "showPopover", function(this: Node, options?: unknown): void {

    const source = (options as { readonly source?: unknown } | undefined)?.source;

    if(this instanceof Element) {

      standInOf(this)?.layer.showPopover(this, { source: (source instanceof Element) ? source : null });
    }
  });

  addHeldMethod(HTMLElement.prototype, "hidePopover", function(this: Node): void {

    if(this instanceof Element) {

      standInOf(this)?.layer.hidePopover(this);
    }
  });

  // ariaNotify records each call, since a row reads what the page announced and happy-dom speaks nothing.
  for(const prototype of [ Document.prototype, Element.prototype ]) {

    addHeldMethod(prototype, "ariaNotify", function(this: Node, message: unknown, options?: unknown): void {

      const priority = (options as { readonly priority?: unknown } | undefined)?.priority;

      standInOf(this)?.announcements.push({ message: String(message), priority: (typeof priority === "string") ? priority : "normal",
        target: this as Document | Element });
    });
  }

  wrapMethod(HTMLDialogElement.prototype, "showModal", (original) => function(this: Node): unknown {

    const standIn = standInOf(this);

    if(!standIn || !(this instanceof HTMLDialogElement)) {

      return original.call(this);
    }

    standIn.layer.showModal(this, () => {

      original.call(this);
    });

    return undefined;
  });

  wrapMethod(HTMLDialogElement.prototype, "close", (original) => function(this: Node, ...args: unknown[]): unknown {

    const standIn = standInOf(this);

    if(!standIn || !(this instanceof HTMLDialogElement)) {

      return original.call(this, ...args);
    }

    standIn.layer.close(this, () => {

      original.call(this, ...args);
    });

    return undefined;
  });

  // happy-dom calls dispatchEvent on each node of an event's path as it goes, so the press's activation runs from the outermost call alone, the one made with
  // the event's phase still none, once the dispatch has ended, as the browser runs it after every listener.
  wrapMethod(EventTarget.prototype, "dispatchEvent", (original) => function(this: Node, event: unknown): unknown {

    const outermost = (event instanceof Event) && (event.eventPhase === Event.NONE);
    const result = original.call(this, event);

    if(outermost && (event.type === "click") && (event instanceof MouseEvent) && !event.defaultPrevented) {

      runPopoverActivation(event);
    }

    return result;
  });
}

/**
 * Installs the top layer stand-in on a window's document: the prototypes patched once for the process, the document's own state, the window's ToggleEvent,
 * and the style rule that keeps a closed popover undisplayed, written ahead of the page's sheets. A second install on the same document changes nothing.
 * @param window - The window, its document loaded.
 */
export function installTopLayer(window: Window): void {

  patchPrototypes();

  const { document } = window;

  if(standIns.has(document)) {

    return;
  }

  standIns.set(document, new DocumentStandIn(window));
  Object.defineProperty(window, "ToggleEvent", { configurable: true, value: ToggleEvent, writable: true });

  const style = document.createElement("style");

  style.setAttribute("data-harness-top-layer", "");
  style.textContent = ":where([popover]:not([" + POPOVER_MARK + "])) { display: none; }";
  document.head.prepend(style);
}

/**
 * Reads a document's stand-in: every announcement made in it and the elements its top layer holds, each the stand-in's own live record.
 * @param document - The document.
 * @returns The reading.
 * @throws An Error saying the document holds no stand-in, for a document no DOM-tier window holds.
 */
export function readTopLayer(document: Document): TopLayerReading {

  const standIn = standIns.get(document);

  if(!standIn) {

    throw new Error("The document holds no top layer stand-in, which only a window the DOM tier builds carries.");
  }

  return { announcements: standIn.announcements, elements: standIn.layer.elements };
}
