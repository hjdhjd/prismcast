/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * shared.ts: Shared client-side utilities for all tabs. This script runs before any tab-specific script so that cross-tab functions (toast notifications,
 * dropdown menus, channel display rendering) are available during both initialization and event handling.
 */
import { CHANNELS_SUBTAB_GROUP, MAIN_TAB_GROUP } from "../tabGroups.ts";
import { ROW_SLIDE_EASING, ROW_SLIDE_MS, generateRowLandingDeclaration } from "./rowLanding.ts";
import { ACTIONS } from "../../clientActions.ts";
import { CHANNEL_WEBSITE_TAG } from "../../../config/services.ts";
import { THEME_CHOICE } from "../../theme.ts";
import { generateClientEscapeAssignment } from "./clientEscape.ts";
import { generateClientSafeUrlAssignment } from "./clientUrl.ts";
import { generateOwnOrderLabelDeclaration } from "./ownOrderLabel.ts";

/**
 * Generates the shared utilities script block containing cross-tab client-side functions. Runs before all tab-specific scripts to eliminate execution order
 * dependencies. Functions are exposed on window for access from any script context or inline event handler.
 * @returns HTML script block with shared utility functions.
 */
export function generateSharedUtilitiesScript(): string {

  return [
    "<script>",
    "(function() {",

    /* Client-side render-safety single sources of truth, installed first in the shared utilities IIFE so window.escapeHtml and window.safeUrl are defined before any
     * client script runs: shared.ts's own channel/service renderers below, the status display, the channels wizards, the config changelog, and the inline log viewer
     * all route their escaping through them. escapeHtml encodes a value for an HTML text or attribute context (generated from clientEscapeHtml, which a byte-parity
     * guard holds identical to the server-side markup.escapeHtml); safeUrl vets a URL's scheme before it is placed in a URL-bearing attribute (generated from
     * clientSafeUrl). They are independent and composable - escapeHtml(safeUrl(url)) for a URL attribute. The local const bindings let the renderers in this IIFE
     * call them without a global property lookup.
     */
    generateClientEscapeAssignment(),
    generateClientSafeUrlAssignment(),

    // The own-order count's words, the same function the server renders the count card through, which the channel table's patch below reads.
    generateOwnOrderLabelDeclaration(),

    /* Action dispatcher. The single project-wide primitive for event handling. Subsystems register named handlers via window.registerAction(name, handler), and
     * one document-level delegated listener routes click / change / keydown / submit events to the registered handler. Triggers declare their intent on the
     * element via data-<event>-action="name" (with optional sibling data-* attributes for per-instance arguments).
     *
     * Event mechanics are also declarative AND event-type-scoped, symmetric with actions: data-<event>-prevent-default calls event.preventDefault() and
     * data-<event>-close-dropdown closes any open dropdown menus. Each modifier fires only for the event type encoded in its attribute name, so a
     * <form data-submit-prevent-default> prevents the form's submit default without affecting keydown events on input fields inside the form. The
     * event-type-in-the-name shape is self-documenting and uniform with data-<event>-action: one mental model for "when does this fire", expressed entirely
     * in the attribute name.
     *
     * The registration API enforces uniqueness - a second registerAction call for an already-registered name throws, so silent overwrites are impossible.
     * When a click/change/etc. lands on an element carrying a data-<event>-action whose value is not registered, the dispatcher logs a console warning
     * naming the missing action - typos surface fast.
     */
    "  const actionHandlers = new Map();",
    "  window.registerAction = (name, handler) => {",
    "    if(actionHandlers.has(name)) {",
    "      throw new Error('Action \"' + name + '\" is already registered. Action names must be globally unique.');",
    "    }",
    "    actionHandlers.set(name, handler);",
    "  };",
    /* Modifier handling runs in the capture phase, where the document sees the event before anything between it and the trigger: a close-dropdown modifier
     * closes the open menus before the trigger's own action runs, and a prevented default lands before any element-level listener observes the event. The
     * selector is built from event.type so each modifier fires only for its own event type.
     *
     * The dispatcher never stops the event's propagation. A stop issued from this capture listener would cancel every later listener invocation for that
     * event - the document's own bubble-phase action dispatch included - so the trigger asking for it would lose its own action. Delegation removes the need
     * for propagation control anyway: dispatchAction resolves the closest trigger, so a trigger nested inside another never fires the outer one, and the
     * outside-click closer decides by containment rather than by whether the click reached it.
     */
    "  const dispatchModifiers = (event) => {",
    "    const prefix = 'data-' + event.type + '-';",
    "    const modTarget = event.target.closest('[' + prefix + 'prevent-default], [' + prefix + 'close-dropdown]');",
    "    if(!modTarget) return;",
    "    if(modTarget.hasAttribute(prefix + 'prevent-default')) event.preventDefault();",
    "    if(modTarget.hasAttribute(prefix + 'close-dropdown') && window.dropdowns) window.dropdowns.close();",
    "  };",
    /* Action dispatch runs in the bubble phase so element-level listeners get a chance to fire first. Action handlers see the event after the element-level
     * processing has run. Missing handlers log a console warning so typos surface fast.
     */
    "  const dispatchAction = (event) => {",
    "    const attrName = 'data-' + event.type + '-action';",
    "    const target = event.target.closest('[' + attrName + ']');",
    "    if(!target) return;",
    "    const action = target.getAttribute(attrName);",
    "    const handler = actionHandlers.get(action);",
    "    if(handler) {",
    "      handler(target, event);",
    "    } else {",
    "      console.warn('No handler registered for ' + attrName + '=\"' + action + '\".');",
    "    }",
    "  };",
    "  for(const type of [ 'click', 'change', 'keydown', 'submit' ]) {",
    "    document.addEventListener(type, dispatchModifiers, { capture: true });",
    "    document.addEventListener(type, dispatchAction);",
    "  }",

    // Show a toast notification. Auto-dismiss durations: success/info = 5s, warning = 8s, error = no auto-dismiss. Optional action: { label, onclick } appends an
    // inline button between the message text and the close button. Returns the toast it shows, or null with no toast container, so a caller that holds a toast
    // open dismisses it through dismissToast when it is done with it.
    "  function showToast(message, type, duration, action) {",
    "    const container = document.getElementById('toast-container');",
    "    if(!container) return null;",
    "    const toast = document.createElement('div');",
    "    toast.className = 'toast ' + (type || 'info');",
    "    toast.textContent = message;",
    "    toast.setAttribute('role', ((type === 'error') || (type === 'warning')) ? 'alert' : 'status');",
    "    if(action && action.label) {",
    "      const actionBtn = document.createElement('button');",
    "      actionBtn.type = 'button';",
    "      actionBtn.className = 'toast-action';",
    "      actionBtn.textContent = action.label;",
    "      actionBtn.onclick = () => { if(action.onclick) action.onclick(); dismissToast(toast); };",
    "      toast.appendChild(actionBtn);",
    "    }",
    "    const closeBtn = document.createElement('button');",
    "    closeBtn.type = 'button';",
    "    closeBtn.className = 'toast-close';",
    "    closeBtn.textContent = '\\u00d7';",
    "    closeBtn.setAttribute('aria-label', 'Dismiss');",
    "    closeBtn.onclick = () => { dismissToast(toast); };",
    "    toast.appendChild(closeBtn);",
    "    container.appendChild(toast);",
    "    const ms = (duration !== undefined) ? duration : ((type === 'error') ? 0 : ((type === 'warning') ? 8000 : 5000));",
    "    if(ms > 0) { setTimeout(() => { dismissToast(toast); }, ms); }",
    "    return toast;",
    "  }",

    "  window.showToast = showToast;",
    "  window.dismissToast = dismissToast;",

    /* Single source of truth for extracting a user-facing error message from a server error response. The envelope emits either a top-level message,
     * carried as { error: string } or { message: string } for failures (validation, not-found, conflict, server error), or { errors: Record<field,
     * message> } for form submissions that surface multiple field errors at once. The helper reads errors first, then error, then message, so it consults
     * every field the envelope carries. Callers pass a fallback string for the rare case where none of them is present. Each field error is a complete sentence
     * naming its own field, so the messages are joined alone, a space between them...the map's keys are the form's input names, which the page never shows. Every
     * client that handles a !success response flows through this helper so error-reading logic lives in one place instead of drifting per call site.
     */
    "  window.extractErrorMessage = (response, fallback) => {",
    "    if(response && response.errors) {",
    "      const messages = Object.values(response.errors);",
    "      if(messages.length > 0) {",
    "        return messages.join(' ');",
    "      }",
    "    }",
    "    return (response && (response.error || response.message)) || fallback;",
    "  };",

    // Dismiss a toast with slide-out animation. A toast already leaving, by its close button or its timer, is left as it is, so a caller holding a toast the
    // user has closed can still dismiss it.
    "  function dismissToast(toast) {",
    "    if(toast.classList.contains('toast-exit')) return;",
    "    toast.classList.add('toast-exit');",
    "    toast.addEventListener('animationend', () => { toast.remove(); });",
    "  }",

    // The controls Tab reaches inside a container, in document order: enabled, not taken out of the tab order, and shown, which a stylesheet can decide as well as
    // the markup. The modal dialogs read a modal's, and the menus a menu's.
    "  function tabStops(container) {",
    "    return Array.from(container.querySelectorAll('a[href], button, input, select, textarea, [tabindex]')).filter((control) => {",
    "      if(control.disabled || (control.type === 'hidden') || (control.getAttribute('tabindex') === '-1')) return false;",
    "      for(let node = control; node !== container; node = node.parentElement) {",
    "        if(window.getComputedStyle(node).display === 'none') return false;",
    "      }",
    "      return true;",
    "    });",
    "  }",

    /* Client-side namespace SSOT for all dropdown operations: closing every menu, registering a before-close hook, and recording and reading each menu's opener.
     * Private state (the hooks, the openers and the menu toggleDropdown shows) lives in module-scope closures so the scroll and resize listener references stay
     * stable across open/close cycles, and the namespace object exposes the operations as property references into those functions, which preserves identity for
     * addEventListener / removeEventListener. Consumers call dropdowns.close() to close every open menu and dropdowns.addHook(fn) to register a before-close
     * callback, which runs on every close before any menu hides, as the inline tag editor's batch save does. Registration is de-duplicated, so a repeat
     * registration is a no-op.
     *
     * A menu's opener is a function answering the control the focus goes back to, read when it is needed because a rebuild can replace that control while the
     * menu is open. A record stands until the menu's next open writes another, so a control in a menu that has closed still answers its opener: a close that finds
     * the focus in a shown menu hands it to that menu's opener, and a dialog a menu's item opens reads the opener through openerOf, so its close gives the focus to
     * the menu's button rather than to an item the menu has hidden.
     *
     * This is the "closure-backed" variant of the client-side namespace pattern. The channelTable namespace uses the this.*-backed variant because its methods are
     * only ever called as methods, never as detached listener references; dropdowns cannot use that variant because close() must survive being passed to
     * addEventListener and later matched in removeEventListener.
     */
    "  const dropdownHooks = [];",
    "  const dropdownOpeners = new WeakMap();",
    "  let shownMenu = null;",
    "  function addDropdownHook(fn) {",
    "    if(!dropdownHooks.includes(fn)) dropdownHooks.push(fn);",
    "  }",
    "  function setDropdownOpener(menu, opener) {",
    "    dropdownOpeners.set(menu, opener);",
    "  }",

    // The control a menu's recorded opener answers at the call, null with no record or no control.
    "  function openerControl(menu) {",
    "    return dropdownOpeners.get(menu)?.() ?? null;",
    "  }",

    // The element the recorded opener of the menu holding a control answers, or the control itself when no menu holding it has a record or the opener answers none.
    // A value that is no element passes as it is, because a dialog can open with no opener.
    "  function dropdownOpenerOf(control) {",
    "    if(!(control instanceof Element)) return control;",
    "    const menu = control.closest('.dropdown-menu');",
    "    return (menu ? openerControl(menu) : null) ?? control;",
    "  }",

    // Close every shown menu once the hooks have run. A menu holding the focus as it closes hands it to its opener's control while that control stands on the page,
    // because the menu hides the control that held it.
    "  function closeAllDropdowns() {",
    "    for(const hook of dropdownHooks) hook();",
    "    shownMenu = null;",
    "    const menus = Array.from(document.querySelectorAll('.dropdown-menu.show'));",
    "    const holder = menus.find((menu) => menu.contains(document.activeElement));",
    "    for(const menu of menus) menu.classList.remove('show');",
    "    window.removeEventListener('scroll', closeOnScroll, true);",
    "    window.removeEventListener('resize', closeAllDropdowns);",
    "    const opener = holder ? openerControl(holder) : null;",
    "    if(opener?.isConnected) opener.focus({ preventScroll: true });",
    "  }",

    // A scroll closes the menus, because a portaled menu stays where it was placed while its button moves, unless the scroll is a shown menu's own, so a menu taller
    // than the window scrolls inside itself and stays open.
    "  function closeOnScroll(event) {",
    "    if((event.target instanceof Element) && event.target.closest('.dropdown-menu.show')) return;",
    "    closeAllDropdowns();",
    "  }",
    "  window.dropdowns = {",
    "    addHook: addDropdownHook,",
    "    close: closeAllDropdowns,",
    "    openerOf: dropdownOpenerOf,",
    "    setOpener: setDropdownOpener",
    "  };",

    /* The keys of the menu toggleDropdown shows, read in the capture phase so they reach the menu before any control's own listener. Escape, unless an input
     * method is composing or something already handled it, is marked handled, so a dialog's Escape leaves it alone, and closes the menus: the close hands back a
     * focus the menu held, and a focus on the page's body, where a Safari click leaves it, goes to the menu's opener too. Tab on the menu's last stop or Shift+Tab
     * on its first closes them the same way, because the menu sits at the end of the page and the browser's next stop would leave it open behind the focus.
     *
     * Down, Up, Home, End, Page Down, Page Up and Space are read while the focus is in the menu, on its opener's control or on the page's body, with no Alt,
     * Control or Meta held, unless an input method is composing or something already handled them, and each key it reads is marked handled, so the page never
     * scrolls under a menu its scroll would close. Down and Up move to the next and the previous stop and stay at either end, Home and End move to the first and the
     * last, and from the opener, the body or a control that is no stop, Down and Home enter at the first and Up and End at the last. The step is a plain focus,
     * as Tab's is, so a menu taller than the window scrolls inside itself. Page Down and Page Up scroll the menu down and up by its own height and move no focus,
     * so a menu taller than the window shows its next or its previous part and one that fits stays still. Space is read on the page's body alone, where the
     * browser would scroll the page by it, and does nothing there.
     *
     * A focused control keeps the keys it uses as its own: a text-like input, textarea or select keeps Down, Up, Home and End, so a number input in a menu keeps
     * its arrows, and a textarea or select keeps Page Down and Page Up, which a single-line input makes no use of and leaves to the menu. Every control keeps
     * Space, so a button, a checkbox or the menu's toggle still presses with it and an input still types it. Every other key, a Tab between the stops among
     * them, is the browser's or the control's.
     */
    "  document.addEventListener('keydown', (event) => {",
    "    const menu = shownMenu;",
    "    if(!menu) return;",
    "    if(event.key === 'Escape') {",
    "      if(event.isComposing || event.defaultPrevented) return;",
    "      event.preventDefault();",
    "      const onBody = document.activeElement === document.body;",
    "      closeAllDropdowns();",
    "      const opener = onBody ? openerControl(menu) : null;",
    "      if(opener?.isConnected) opener.focus({ preventScroll: true });",
    "      return;",
    "    }",
    "    if([ ' ', 'ArrowDown', 'ArrowUp', 'End', 'Home', 'PageDown', 'PageUp' ].includes(event.key)) {",
    "      if(event.altKey || event.ctrlKey || event.metaKey || event.isComposing || event.defaultPrevented) return;",
    "      const focused = document.activeElement;",
    "      if(!menu.contains(focused) && (focused !== openerControl(menu)) && (focused !== document.body)) return;",
    "      const page = { PageDown: 1, PageUp: -1 }[event.key];",
    "      const textLike = (focused.tagName === 'INPUT') && ![ 'button', 'checkbox', 'radio', 'reset', 'submit' ].includes(focused.type);",
    "      const ownKeys = (event.key === ' ') ? (focused !== document.body) : ([ 'SELECT', 'TEXTAREA' ].includes(focused.tagName) || (textLike && !page));",
    "      if(ownKeys) return;",
    "      event.preventDefault();",
    "      if(event.key === ' ') return;",
    "      if(page) {",
    "        menu.scrollTop += page * menu.clientHeight;",
    "        return;",
    "      }",
    "      const stops = tabStops(menu);",
    "      const at = stops.indexOf(focused);",
    "      const last = stops.length - 1;",
    "      const to = { ArrowDown: (at < 0) ? 0 : Math.min(at + 1, last), ArrowUp: (at < 0) ? last : Math.max(at - 1, 0), End: last, Home: 0 }[event.key];",
    "      stops[to]?.focus();",
    "      return;",
    "    }",
    "    if((event.key !== 'Tab') || !menu.contains(document.activeElement)) return;",
    "    const stops = tabStops(menu);",
    "    if(document.activeElement !== (event.shiftKey ? stops[0] : stops.at(-1))) return;",
    "    event.preventDefault();",
    "    closeAllDropdowns();",
    "  }, { capture: true });",

    /* Safe localStorage wrappers. localStorage access can throw in private browsing mode or when storage quota is exceeded. Centralizing the try/catch here
     * means every call site treats localStorage as best-effort persistence without repeating the same try/catch at every site. Failures are silently ignored
     * because they are not actionable by the client - there is no way to recover quota or exit private browsing from JavaScript, and log noise from every
     * subtab switch or page load would dominate useful diagnostics. Callers that need to react to failure should use the raw localStorage API directly.
     */
    "  window.safeStorageGet = (key) => {",
    "    try { return localStorage.getItem(key); }",
    "    catch(e) { return null; }",
    "  };",
    "  window.safeStorageSet = (key, value) => {",
    "    try { localStorage.setItem(key, value); }",
    "    catch(e) {}",
    "  };",
    "  window.safeStorageRemove = (key) => {",
    "    try { localStorage.removeItem(key); }",
    "    catch(e) {}",
    "  };",

    /* The theme choice. The head script put the stored choice on the root element before the first paint, and the header's theme control steps it from Auto
     * through each forced mode and back to Auto, writing the root's attribute and the stored choice together, Auto removing them. The stylesheet shows the
     * control's icon for the choice the attribute holds, so nothing else is written. A choice another tab makes arrives as a storage event, and the page applies
     * what storage holds once the event lands rather than the value the event carries, so tabs that change the choice at once still settle on the last one
     * stored, and a cleared storage, whose event names no key, reads as Auto.
     */
    "  const themeModes = " + JSON.stringify(THEME_CHOICE.modes) + ";",
    "  const applyTheme = (choice) => {",
    "    if(themeModes.includes(choice)) document.documentElement.setAttribute('" + THEME_CHOICE.attribute + "', choice);",
    "    else document.documentElement.removeAttribute('" + THEME_CHOICE.attribute + "');",
    "  };",
    "  const cycleTheme = () => {",
    "    const cycle = [ null, ...themeModes ];",
    "    const next = cycle[(cycle.indexOf(document.documentElement.getAttribute('" + THEME_CHOICE.attribute + "')) + 1) % cycle.length];",
    "    applyTheme(next);",
    "    if(next) safeStorageSet('" + THEME_CHOICE.storageKey + "', next);",
    "    else safeStorageRemove('" + THEME_CHOICE.storageKey + "');",
    "  };",
    "  window.addEventListener('storage', (event) => {",
    "    if((event.key === null) || (event.key === '" + THEME_CHOICE.storageKey + "')) applyTheme(safeStorageGet('" + THEME_CHOICE.storageKey + "'));",
    "  });",

    /* Persist channel table display preferences to the server. Single source of truth for POSTs to /config/channels/display-prefs so every call site (sort,
     * column visibility, and any future preference) shares one fetch path and one error-handling decision. The client state is already updated when it runs and
     * the persist is a best-effort sync to the server, so a failed request changes nothing on the page. The answer is read for a refusal, shown as an error
     * toast, and for the unsaved-change warning a success carries when the configuration file refused the write, shown as a warning toast. It resolves to the
     * save's outcome, 'saved', 'refused' or 'failed', the last when the request never answered or its answer's body is not JSON, so a caller that follows the
     * server's answer awaits it and a caller that keeps its change does not.
     */
    "  window.persistDisplayPrefs = async (body) => {",
    "    try {",
    "      const res = await fetch('/config/channels/display-prefs', {",
    "        body: JSON.stringify(body),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await res.json();",
    "      if(!result.success) {",
    "        showToast(extractErrorMessage(result, 'Failed to save the display preferences.'), 'error');",
    "        return 'refused';",
    "      }",
    "      if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "      return 'saved';",
    "    } catch(err) {",
    "      console.warn('Display preferences failed to persist.', err);",
    "      return 'failed';",
    "    }",
    "  };",

    /* Subtab switching factory. Creates a reusable switch function parameterized by the group's root attribute, CSS selectors, storage key, and hash format, and
     * attaches click event handlers to all matching buttons so consumers need not wire the click-to-switch binding separately. The root attribute is the
     * selection, which the stylesheet reads to show the panel and mark the button. The returned function writes it, sets each button's aria-selected, persists the
     * choice (via safeStorageSet), and updates the URL hash. Used by both the Config and Channels tab subtab systems.
     *
     * The selection script chose each group's subtab before the page drew, so the factory only marks that subtab's button for assistive technology, and never
     * resolves the selection a second time.
     */
    "  window.createSubtabSwitcher = (config) => {",
    "    const markButtons = (subtab) => {",
    "      for(const btn of document.querySelectorAll(config.btnSelector)) {",
    "        btn.setAttribute('aria-selected', (btn.getAttribute(config.dataAttr) === subtab) ? 'true' : 'false');",
    "      }",
    "    };",
    "    const switchFn = (subtab, updateUrl) => {",
    "      document.documentElement.setAttribute(config.attribute, subtab);",
    "      markButtons(subtab);",
    "      window.modalDialog.refresh();",
    "      safeStorageSet(config.storageKey, subtab);",
    "      if(updateUrl !== false) {",
    "        const newHash = config.hashFn(subtab);",
    "        if(window.location.hash !== newHash) window.location.hash = newHash;",
    "      }",
    "    };",
    "    for(const btn of document.querySelectorAll(config.btnSelector)) {",
    "      btn.addEventListener('click', function() { switchFn(this.getAttribute(config.dataAttr)); });",
    "    }",
    "    markButtons(document.documentElement.getAttribute(config.attribute));",
    "    return switchFn;",
    "  };",

    /* Copy text to the clipboard and show a toast. Uses the modern Clipboard API when available (secure contexts), which moves no focus, falling back to execCommand
     * for plain HTTP access via IP address. The fallback selects a hidden textarea, which a browser focuses, so the element that held the focus takes it back once
     * the textarea is gone, and a copy by key from a menu or the playlist hint keeps its place.
     */
    "  window.copyToClipboard = async (text, successMessage) => {",
    "    if(navigator.clipboard?.writeText) {",
    "      try { await navigator.clipboard.writeText(text); showToast(successMessage, 'success'); }",
    "      catch(e) { showToast('Failed to copy to clipboard.', 'error'); }",
    "    } else {",
    "      const focused = document.activeElement;",
    "      const ta = document.createElement('textarea');",
    "      ta.value = text;",
    "      ta.style.position = 'fixed';",
    "      ta.style.opacity = '0';",
    "      document.body.appendChild(ta);",
    "      ta.select();",
    "      try { document.execCommand('copy'); showToast(successMessage, 'success'); }",
    "      catch(e) { showToast('Failed to copy to clipboard.', 'error'); }",
    "      document.body.removeChild(ta);",
    "      if(focused?.isConnected) focused.focus({ preventScroll: true });",
    "    }",
    "  };",

    /* Layer 1: Portal positioning, the single source of truth for all portal positioning math. A menu opens below its anchor, or above it when the room below is
     * short, held 4px inside the window's edges, at absolute coordinates carrying the scroll offsets for reliable behavior at all browser zoom levels. The menu must
     * be visible (display: block) for offsetWidth/offsetHeight measurement. Before it measures, the menu's whole box, its padding and border read from its computed
     * style among it, is capped at the window's height less the 4px held at each edge, so a menu taller than the window scrolls inside itself with its last control
     * whole, and a scroll that reaches its end stays in the menu rather than scrolling the page, which would close it. A menu that fits opens where it would with no
     * cap.
     */
    "  function positionPortal(menu, anchor) {",
    "    const frame = window.getComputedStyle(menu);",
    "    const edges = parseFloat(frame.paddingTop) + parseFloat(frame.paddingBottom) + parseFloat(frame.borderTopWidth) + parseFloat(frame.borderBottomWidth);",
    "    menu.style.maxHeight = (window.innerHeight - edges - 8) + 'px';",
    "    menu.style.overflowY = 'auto';",
    "    menu.style.overscrollBehavior = 'contain';",
    "    const rect = anchor.getBoundingClientRect();",
    "    let top = rect.bottom + 2;",
    "    let left = rect.left;",
    "    if((left + menu.offsetWidth) > (window.innerWidth - 4)) left = rect.right - menu.offsetWidth;",
    "    if(left < 4) left = 4;",
    "    if((top + menu.offsetHeight) > (window.innerHeight - 4)) top = rect.top - menu.offsetHeight - 2;",
    "    if(top < 4) top = 4;",
    "    const sx = window.scrollX || 0;",
    "    const sy = window.scrollY || 0;",
    "    menu.style.top = (top + sy) + 'px';",
    "    menu.style.left = (left + sx) + 'px';",
    "  }",

    "  window.positionPortal = positionPortal;",

    /* Layer 2: Dropdown toggle with lifecycle hooks. Manages portal append, toggle state, scroll/resize dismissal, and optional lifecycle callbacks. The plain form
     * (toggleDropdown(btn)) serves a standard dropdown, whose menu follows its button. The options form adds: event (the click that opened the menu, whose detail
     * reads 0 for a key's press, so the menu's first control takes the focus once the menu is placed, while a mouse's open moves none), menu (explicit menu
     * element), onOpen (called after show but before positioning so content can be set and measured correctly for viewport clamping), and opener (a function
     * answering the control the focus goes back to as the menu closes, the button when absent). btn._portalMenu caches the resolved menu on first open because
     * the portal moves the menu to document.body, out of btn.nextElementSibling's place.
     */
    "  window.toggleDropdown = (btn, opts) => {",
    "    const o = opts || {};",
    "    const menu = btn._portalMenu || o.menu || btn.nextElementSibling;",
    "    if(!menu) return;",
    "    const isOpen = menu.classList.contains('show');",
    "    closeAllDropdowns();",
    "    if(isOpen) return;",
    "    btn._portalMenu = menu;",
    "    if(!menu._portaled) {",
    "      document.body.appendChild(menu);",
    "      menu.style.position = 'absolute';",
    "      menu.style.marginTop = '0';",
    "      menu._portaled = true;",
    "    }",
    "    setDropdownOpener(menu, o.opener ?? (() => btn));",
    "    shownMenu = menu;",
    "    menu.classList.add('show');",
    "    if(o.onOpen) o.onOpen(menu);",
    "    positionPortal(menu, btn);",
    "    if(o.event?.detail === 0) tabStops(menu)[0]?.focus({ preventScroll: true });",
    "    window.addEventListener('scroll', closeOnScroll, true);",
    "    window.addEventListener('resize', closeAllDropdowns);",
    "  };",

    // Shared channel display renderer with three modes. The mode parameter controls presentation: 'logo' (default) shows the logo with text as an onerror
    // fallback, 'both' shows the logo and text side by side with onerror hiding the broken image, 'text' shows only the text and ignores the logo URL. The name is
    // escaped once through the shared escapeHtml SSOT and reused for both the text span and the title/alt attributes, so callers pass raw names and this is the one
    // escape boundary for channel names regardless of the call site (status popover, channels table logos, browse wizard).
    "  window.channelDisplayHtml = (logoUrl, name, logoClass, textClass, mode) => {",
    "    const m = mode || 'logo';",
    "    const safeName = escapeHtml(name);",
    "    if((m === 'text') || !logoUrl) {",
    "      return '<span class=\"' + textClass + '\">' + safeName + '</span>';",
    "    }",
    "    const safeLogo = escapeHtml(safeUrl(logoUrl));",
    "    if(m === 'both') {",
    "      return '<img src=\"' + safeLogo + '\" class=\"' + logoClass + '\" alt=\"\" title=\"' + safeName + '\" ' +",
    "        'onerror=\"imgFallback(this)\">' +",
    "        '<span class=\"' + textClass + '\">' + safeName + '</span>';",
    "    }",
    "    return '<img src=\"' + safeLogo + '\" class=\"' + logoClass + '\" alt=\"' + safeName + '\" title=\"' + safeName + '\" ' +",
    "      'onerror=\"imgFallback(this)\">' +",
    "      '<span class=\"' + textClass + '\" style=\"display:none\">' + safeName + '</span>';",
    "  };",

    // Image fallback handler. Reads pipe-separated fallback URLs from a data-fallbacks attribute and tries each in sequence on error. When all fallbacks are
    // exhausted, hides the image and reveals the sibling logo mode hid, clearing its inline display so the sibling takes its own class's: a channel's text reads
    // inline, and a service's initial tile keeps the icon's box.
    "  window.imgFallback = (img) => {",
    "    const fallbacks = (img.getAttribute('data-fallbacks') || '').split('|').filter(Boolean);",
    "    const idx = parseInt(img.getAttribute('data-fb-idx') || '0', 10);",
    "    if(idx < fallbacks.length) {",
    "      img.setAttribute('data-fb-idx', String(idx + 1));",
    "      img.src = fallbacks[idx];",
    "    } else {",
    "      img.style.display = 'none';",
    "      const sib = img.nextElementSibling;",
    "      if(sib && (sib.style.display === 'none')) sib.style.display = '';",
    "    }",
    "  };",

    // Service icon renderer with three modes, mirroring channelDisplayHtml. The icon source chain is: iconUrl (if specified) -> Apple touch icon -> favicon.
    // Fallback URLs are stored in a data-fallbacks attribute and processed by the shared imgFallback handler. As with channelDisplayHtml, the name is escaped once
    // through the shared escapeHtml SSOT and reused for the text span, so callers pass raw service names. The optional options carry the label the title and alt
    // attributes read, the name when absent, so a surface can say more on hover than the name, as the dashboard's "via" words do, and eager. The images load
    // lazily, because the channel table draws one per row, those Show disabled hides among them, unless eager asks for them at once: a surface that redraws a few
    // icons whole, as the dashboard does on every expand, would otherwise show each blank until the page lays out, then draw it in.
    "  window.serviceIconHtml = (domain, name, iconClass, textClass, mode, iconUrl, options) => {",
    "    const m = mode || 'logo';",
    "    const safeName = escapeHtml(name);",
    "    const safeLabel = escapeHtml(options?.label || name);",
    "    const loading = options?.eager ? '' : 'loading=\"lazy\" ';",
    "    if((m === 'text') || ((m === 'both') && !domain)) {",
    "      return '<span class=\"' + textClass + '\">' + safeName + '</span>';",
    "    }",
    // Logo mode shows a service as its icon alone, so where no icon can show, the name's initial stands in a tile titled with the label: at once for a span with no
    // domain to draw from, and as the hidden sibling imgFallback reveals once every fallback fails. The tile keeps an icon's box, so a run of icons keeps its spacing.
    "    const tile = (style) => '<span class=\"provider-icon-tile\" title=\"' + safeLabel + '\"' + style + '>' + escapeHtml(name.charAt(0)) + '</span>';",
    "    if(!domain) {",
    "      return tile('');",
    "    }",
    "    const touchIcon = 'https://' + domain + '/apple-touch-icon.png';",
    "    const favicon = 'https://' + domain + '/favicon.ico';",
    "    const src = iconUrl || touchIcon;",
    "    const fallbacks = (iconUrl ? [ touchIcon, favicon ] : [ favicon ]).join('|');",
    // The src is scheme-vetted (an iconUrl can be an arbitrary configured URL) and then escaped; the fallback list is built from the domain over a hardcoded https
    // scheme so it only needs escaping for the attribute. imgFallback reads the decoded data-fallbacks values back into img.src, so escaping here keeps the attribute
    // safe without altering the URLs imgFallback ultimately loads.
    "    const safeSrc = escapeHtml(safeUrl(src));",
    "    const safeFallbacks = escapeHtml(fallbacks);",
    "    if(m === 'both') {",
    "      return '<img ' + loading + 'src=\"' + safeSrc + '\" class=\"' + iconClass + '\" alt=\"\" title=\"' + safeLabel + '\" ' +",
    "        'data-fallbacks=\"' + safeFallbacks + '\" onerror=\"imgFallback(this)\">' +",
    "        '<span class=\"' + textClass + '\">' + safeName + '</span>';",
    "    }",
    "    return '<img ' + loading + 'src=\"' + safeSrc + '\" class=\"' + iconClass + '\" alt=\"' + safeLabel + '\" title=\"' + safeLabel + '\" ' +",
    "      'data-fallbacks=\"' + safeFallbacks + '\" onerror=\"imgFallback(this)\">' + tile(' style=\"display:none\"');",
    "  };",

    // Process service display spans. Finds all .provider-display elements and renders them via serviceIconHtml, in 'logo' mode for a span flagged logo-only and in 'both'
    // mode for any other. Called on page load and after any DOM mutation that introduces new service display elements (a placed panel, a login panel's answer).
    "  window.processServiceDisplays = () => {",
    "    const els = document.querySelectorAll('.provider-display');",
    "    for(const el of els) {",
    "      if(el.getAttribute('data-processed')) continue;",
    "      const domain = el.getAttribute('data-domain') || '';",
    "      const iconUrl = el.getAttribute('data-icon-url') || '';",
    "      const name = el.textContent || '';",
    "      const sm = el.hasAttribute('data-sm');",
    "      el.innerHTML = serviceIconHtml(domain, name, sm ? 'provider-icon-sm' : 'provider-icon',",
    "        sm ? 'provider-icon-text-sm' : 'provider-icon-text', el.hasAttribute('data-logo-only') ? 'logo' : 'both', iconUrl);",
    "      el.setAttribute('data-processed', '1');",
    "    }",
    "  };",

    /* The page's modal dialogs, one namespace as the channel table's is, every method called as a method of window.modalDialog. The stack holds each open modal with
     * the control its close gives the focus back to. The caller passes it because the focused element cannot name it, a Safari button click focusing nothing, and a
     * control inside a menu is stored as its menu's opener, because the menu has hidden the control by the time the modal closes. A modal is rendered when its
     * display is not none and no inactive tab panel or channels subtab panel holds it, read from the structure because a fixed element has no offsetParent. The top
     * rendered modal is the served one, and it alone takes the scroll lock, the first focus and the keys, so a modal open in a hidden tab, as a first visit's wizard
     * on the Overview is, holds nothing until refresh finds it shown. A browser Back that hides a modal's tab lets go of it the same way.
     */
    "  window.modalDialog = {",

    // Each open modal, lowest first, as { modal, opener }.
    "    _open: [],",

    // The modal holding the scroll lock and the keys, and null with none.
    "    _served: null,",

    // The control outside its content that the served modal's first focus went to, because the content held no control when the modal was served, and null
    // otherwise.
    "    _fallback: null,",

    "    _rendered(modal) {",
    "      const tab = document.documentElement.getAttribute('" + MAIN_TAB_GROUP.attribute + "');",
    "      const subtab = document.documentElement.getAttribute('" + CHANNELS_SUBTAB_GROUP.attribute + "');",
    "      return (modal.style.display !== 'none') && !modal.closest('.tab-panel:not(#panel-' + tab + '), .channels-subtab-panel:not(#channels-subtab-' + subtab + ')');",
    "    },",

    // The controls Tab reaches inside a modal, through the one reading the menus share.
    "    _tabStops(modal) {",
    "      return tabStops(modal);",
    "    },",

    // Give a newly served modal the focus, unless it already holds it: the first control in its content, or with none there its first control, which is kept as
    // the modal's fallback so that content drawing after the modal opened can take the focus from it.
    "    _focusFirst(modal) {",
    "      if(modal.contains(document.activeElement)) return;",
    "      const stops = this._tabStops(modal);",
    "      const first = stops.find((stop) => stop.closest('.wizard-content'));",
    "      if(first) {",
    "        first.focus();",
    "        return;",
    "      }",
    "      this._fallback = stops[0] ?? null;",
    "      this._fallback?.focus();",
    "    },",

    /* Place a focus the served modal lost as it drew new content: a pressed marker turned current and disabled, a picked card gone with its grid, a Back or
     * Next its step hides, or a Tag Manager control its change took away. A modal whose focus sits on none of its tab stops, a focus inside it on a control Tab
     * cannot reach counting as on none, gives it to its content's first tab stop, else to its first shown primary button, as a step with no control of its own
     * offers, else moves nothing. A focus still on the modal's fallback counts as lost too, so content that draws after the modal opened takes the focus from the
     * control the open gave it, while a focus a person moved to any other stop meanwhile stays. Only content takes a focus from the fallback, which stands ahead
     * of a shown primary button here as it does at the open. The fallback is forgotten once the focus is placed or found off it. A modal that is not served, as
     * Browse beneath a login box is, leaves the focus alone. The focus scrolls its control into view, because the scroll lock holds the page and the modal's
     * content scrolls on its own.
     */
    "    focusContent(modal) {",
    "      if(!this._served || (modal !== this._served)) return;",
    "      const stops = this._tabStops(modal);",
    "      const onFallback = (this._fallback !== null) && (document.activeElement === this._fallback);",
    "      if(!onFallback) {",
    "        this._fallback = null;",
    "        if(stops.includes(document.activeElement)) return;",
    "      }",
    "      const inContent = stops.find((stop) => stop.closest('.wizard-content'));",
    "      const target = inContent ?? (onFallback ? null : stops.find((stop) => stop.classList.contains('btn-primary')));",
    "      if(!target) return;",
    "      this._fallback = null;",
    "      target.focus();",
    "    },",

    // Show a modal and put it on the stack with the control its close gives the focus back to: the opener given, or for a control inside a menu, the control that
    // menu's opener answers. A repeat open keeps the opener it has.
    "    open(modal, opener) {",
    "      if(this._open.some((entry) => entry.modal === modal)) return;",
    "      modal.style.display = 'flex';",
    "      this._open.push({ modal, opener: window.dropdowns.openerOf(opener) });",
    "      this.refresh();",
    "    },",

    // Hide a modal and take it off the stack. The focus goes back to its opener only when the modal was the served one, because a modal closing beneath or behind the
    // served one has no focus to give back. The opener takes it before refresh reads the next served modal, so a modal beneath holding the opener keeps its scroll rather
    // than first focusing its first control. An opener a rebuild took off the page gets no focus, and the next served modal takes the one refresh gives it.
    "    close(modal) {",
    "      const index = this._open.findIndex((entry) => entry.modal === modal);",
    "      if(index === -1) return;",
    "      const [entry] = this._open.splice(index, 1);",
    "      const served = this._served === modal;",
    "      modal.style.display = 'none';",
    "      if(served && entry.opener?.isConnected) entry.opener.focus();",
    "      this.refresh();",
    "    },",

    // Read which modal is served, on every change to the stack, on tabactivated and after a subtab switch, and move the scroll lock and the first focus with the
    // answer. The fallback belongs to the modal that was served, so a change of the served modal, its close among them, forgets it before the first focus moves.
    "    refresh() {",
    "      const served = this._open.findLast((entry) => this._rendered(entry.modal))?.modal ?? null;",
    "      if(served === this._served) return;",
    "      this._served = served;",
    "      this._fallback = null;",
    "      document.body.style.overflow = served ? 'hidden' : '';",
    "      if(served) this._focusFirst(served);",
    "    },",

    // Whether a modal is served, for a script outside the stack that leaves the focus to a served modal.
    "    isServing() {",
    "      return this._served !== null;",
    "    },",

    // Tab and Shift+Tab wrap at the served modal's ends and bring back a focus that left it, leaving every step between the ends to the browser. Escape is the X: it
    // clicks the modal's close button unless an input method is composing or a control already handled the key, and a modal with no X keeps Escape to itself. A
    // Tab also forgets the modal's fallback, because a person steering the focus by key keeps it wherever they bring it, the fallback control included.
    "    _onKeydown(event) {",
    "      const modal = this._served;",
    "      if(!modal) return;",
    "      if(event.key === 'Tab') {",
    "        this._fallback = null;",
    "        const stops = this._tabStops(modal);",
    "        const [ from, to ] = event.shiftKey ? [ stops[0], stops.at(-1) ] : [ stops.at(-1), stops[0] ];",
    "        if(modal.contains(document.activeElement) && (document.activeElement !== from)) return;",
    "        event.preventDefault();",
    "        to?.focus();",
    "        return;",
    "      }",
    "      if((event.key !== 'Escape') || event.isComposing || event.defaultPrevented) return;",
    "      const closeButton = modal.querySelector('.wizard-close');",
    "      if(closeButton) {",
    "        event.preventDefault();",
    "        closeButton.click();",
    "      }",
    "    }",
    "  };",
    "  document.addEventListener('keydown', (event) => { window.modalDialog._onKeydown(event); });",
    "  document.addEventListener('tabactivated', () => { window.modalDialog.refresh(); });",

    /* The one reorder control, for every surface that ranks rows: the service lists and the channel editor's source rows. Each ranked row holds a grip, a real button,
     * and only what a surface does once a move lands differs, which it passes as onMove, told the row, along with rowsOf, the rows that row moves among. The listeners
     * are delegated on a root that outlives a panel or form the server replaces. A press on a grip moves no node until it lets go: the row lifts and follows the
     * pointer, the rows between its home and its landing slide aside as their numbers follow, and the nearest scrolling ancestor scrolls near its edges once the pointer
     * has travelled, because a row in a modal scrolls inside its content and a row on the Services tab with the page. Pointer events carry mouse and touch down the one
     * path, the grip alone taking touch-action: none so a page still scrolls by its rows.
     *
     * The press measures every row, and the landing reads those homes and the pointer's own height for as long as the hold stands, so nothing the hold draws moves the
     * answer. A release lands. A hold also ends on the pointer's cancel, on Escape, when the tab hides, when no button stays down, and on the next primary press
     * anywhere, the buttonless move and the next press being how a release lost to a menu or another window shows itself, and when the rows or the list's height stop
     * matching the press, which is what a surface replacing the rows, a removal, a closing modal or a rewrap each do. One check on every frame and at the release reads
     * that last case, so a surface need not know a row is held, and one that waits for a hold before it places anything passes onHold, told true at the press and false
     * at the hold's end. Every end goes through one exit, and only the release moves a node, so a Save right after it reads the new order. The glide is drawn afterward
     * from the rows' old screen positions, which leaves no timer, flag or class for a missed event to strand. Each listener a hold adds is on one signal and the frame is
     * cancelled with it, so nothing outlives the hold. This lives in the shared script because the wizard opens before the configuration script runs.
     */
    generateRowLandingDeclaration(),

    // What a list scrolls in: the row's nearest ancestor that scrolls, or with none the page. An ancestor counts by its style, overflowing or not, so a row in a short
    // modal never scrolls the locked page behind it.
    "  function nearestScroller(row) {",
    "    for(let node = row.parentElement; node !== document.body; node = node.parentElement) {",
    "      if([ 'auto', 'scroll' ].includes(window.getComputedStyle(node).overflowY)) return node;",
    "    }",
    "    return document.scrollingElement;",
    "  }",

    // Say where a row went through a list's role=status node, the only thing that tells a screen reader, because the grip names no rank.
    "  window.announceRowMove = (status, name, rows, row) => {",
    "    status.textContent = name + ' moved to ' + String(rows.indexOf(row) + 1) + ' of ' + String(rows.length) + '.';",
    "  };",

    // Write each row's number from its place among the rows given.
    "  function writeRowRanks(rows) {",
    "    for(const [ index, row ] of rows.entries()) row.querySelector('.service-rank').textContent = String(index + 1);",
    "  }",

    "  function cancelRowGlides(rows) {",
    "    for(const row of rows) {",
    "      for(const animation of row.getAnimations()) animation.cancel();",
    "    }",
    "  }",

    "  const readRowTops = (rows) => new Map(rows.map((row) => [ row, row.getBoundingClientRect().top ]));",

    // What the row that moved wears for its glide, read off the stylesheet's lift rule, which stays the one home of the look, so a keyframe holds resolved values.
    "  function readRowLift(row) {",
    "    row.classList.add('service-row-lifted');",
    "    const { backgroundColor, boxShadow, zIndex } = window.getComputedStyle(row);",
    "    row.classList.remove('service-row-lifted');",
    "    return { backgroundColor, boxShadow, zIndex };",
    "  }",

    // Draw each row from the top it stood at to the top it stands at, the row that moved above the others and opaque. The page already holds the final order, and
    // an animation that runs out leaves nothing behind. A row with no old top, or standing where it stood, draws nothing, and neither does any row under a reduced-motion
    // preference. A surface calls this too, for rows a save's panel replaced, so an old top is told by a function rather than kept on the row.
    "  window.glideRows = ({ moved, rows, topOf }) => {",
    "    if(window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;",
    "    for(const row of rows) {",
    "      const { top } = row.getBoundingClientRect();",
    "      const distance = (topOf(row) ?? top) - top;",
    "      if(distance === 0) continue;",
    "      const lift = (row === moved) ? readRowLift(row) : {};",
    "      row.animate([ { ...lift, transform: 'translateY(' + String(distance) + 'px)' }, { ...lift, transform: 'none' } ],",
    "        { duration: " + String(ROW_SLIDE_MS) + ", easing: '" + ROW_SLIDE_EASING + "' });",
    "    }",
    "  };",

    "  window.createRowReorder = (root, { onHold = () => {}, onMove, rowsOf }) => {",
    "    let held = null;",

    // The row a grip moves, and none for a grip whose row is out of the rows that move.
    "    function rowOfGrip(target) {",
    "      const row = target.closest('.service-grip')?.closest('.service-row, .source-row');",
    "      return (row && rowsOf(row).includes(row)) ? row : null;",
    "    }",

    // Whether the held row still stands where it was picked up: on the page, shown, in a list of the height it had, and among the same rows in the same order. A
    // rotation, a resize that rewraps a row, or a row added or opened mid-hold each make the homes the press measured wrong. The row's own form is gone with the row, so
    // this reads the page first.
    "    function isHeldRowInPlace() {",
    "      if(!held.row.checkVisibility() || (held.list.clientHeight !== held.listHeight)) return false;",
    "      const rows = rowsOf(held.row);",
    "      return (rows.length === held.rows.length) && rows.every((row, index) => row === held.rows[index]);",
    "    }",

    // How far the pointer has carried the held row since the press, the list's scroll among it.
    "    const heldTravel = () => (held.y - held.pressY) + (held.scroller.scrollTop - held.pressScroll);",

    "    function readLanding() {",
    "      const edges = (held.scroller === document.scrollingElement) ? { bottom: window.innerHeight, top: 0 } : held.scroller.getBoundingClientRect();",
    "      return readRowLanding({ edges, homes: held.homes, pointerInList: held.pressInList + heldTravel(), pointerInViewport: held.y });",
    "    }",

    // Draw the hold: the held row at the pointer, kept within the list so the list's overflow clips nothing, a clamp on the drawing alone, and with a new landing each
    // row between its home and that landing aside by the held row's height, which the stylesheet slides, and every number at the place its row shows.
    "    function drawHold(gap) {",
    "      const { from, height, homeTop, listHeight, others, row } = held;",
    "      row.style.transform = 'translateY(' + String(Math.min(Math.max(heldTravel(), -homeTop), listHeight - height - homeTop)) + 'px)';",
    "      if(gap === held.gap) return;",
    "      held.gap = gap;",
    "      for(const [ index, other ] of others.entries()) {",
    "        const isAside = (index < from) ? (index >= gap) : (index < gap);",
    "        other.style.transform = isAside ? 'translateY(' + String((index < from) ? height : -height) + 'px)' : '';",
    "      }",
    "      writeRowRanks(others.toSpliced(gap, 0, row));",
    "    }",

    /* The one way out of a hold. It reads where each row stands on screen, which a slide still running counts in, ends the hold, moves the node on a landing and then
     * draws the rows from where they stood. A move runs onMove after the hold has ended, since what a surface does with it can replace the rows, and before the glide,
     * which reads where the rows stand once the surface has finished. Moving the row takes the focus out of its grip, so the grip takes it back. An end that moves no
     * node writes the numbers back from the rows as they read then, and with the held row off the page leaves them to the surface or the server that took it. A row out
     * of place has nothing to draw, because its tops describe a page that has changed. The surface hears the end last, because what it places then replaces the rows this
     * has just finished with.
     */
    "    function endHold(lands = false) {",
    "      const { frame, from, grip, list, listening, others, pointerId, row, rows } = held;",
    "      const inPlace = isHeldRowInPlace();",
    "      const gap = (lands && inPlace) ? readLanding().gap : from;",
    "      const tops = inPlace ? readRowTops(rows) : null;",
    "      held = null;",
    "      cancelAnimationFrame(frame);",
    "      listening.abort();",
    "      if(grip.hasPointerCapture(pointerId)) grip.releasePointerCapture(pointerId);",
    "      list.classList.remove('service-list-sliding');",
    "      row.classList.remove('service-row-lifted');",
    "      for(const each of rows) each.style.transform = '';",
    "      if(gap !== from) {",
    "        if(gap < others.length) { others[gap].before(row); }",
    "        else { others.at(-1).after(row); }",
    "        grip.focus({ preventScroll: true });",
    "        onMove(row);",
    "      } else if(row.isConnected) {",
    "        writeRowRanks(rowsOf(row));",
    "      }",
    "      if(tops) window.glideRows({ moved: row, rows, topOf: (each) => tops.get(each) });",
    "      onHold(false);",
    "    }",

    // The list scrolls only once the pointer has travelled from the press, so a still press or a tap on a grip near an edge never scrolls it.
    "    function onFrame() {",
    "      if(!isHeldRowInPlace()) { endHold(); return; }",
    "      if((held.framesWithoutButton !== null) && (++held.framesWithoutButton > 6)) { endHold(); return; }",
    "      const { gap, scroll } = readLanding();",
    "      if(held.scrolls && (scroll !== 0)) held.scroller.scrollTop += scroll;",
    "      drawHold(gap);",
    "      held.frame = requestAnimationFrame(onFrame);",
    "    }",

    // A release reads its own height, because it can come with no frame between it and the press.
    "    function drop(event) {",
    "      held.y = event.clientY;",
    "      endHold(true);",
    "    }",

    // A press during a glide cancels it first, so the homes it measures are true. A Control-click on a Mac opens a menu that swallows the release, so it holds nothing.
    // The grip takes the focus at the press, which a Safari button click does not give it, so Up and Down work from where a drag ends and a landing's panel keeps it.
    // Escape is held by the capture phase and marked handled, so a modal's Escape, which reads the mark, stays open beneath it. The next primary press is read in the
    // capture phase too, so it ends a hold whose release went missing before it reaches this listener, and it goes on to start a clean hold of its own on a grip,
    // unless what the surface places at that end replaces the grip.
    "    root.addEventListener('pointerdown', (event) => {",
    "      const row = rowOfGrip(event.target);",
    "      if(!row || held || (event.button !== 0) || !event.isPrimary || event.ctrlKey) return;",
    "      const grip = row.querySelector('.service-grip');",
    "      const list = row.parentElement;",
    "      const rows = rowsOf(row);",
    "      cancelRowGlides(rows);",
    "      const listTop = list.getBoundingClientRect().top + list.clientTop;",
    "      const homes = rows.map((each) => {",
    "        const { height, top } = each.getBoundingClientRect();",
    "        return { bottom: (top - listTop) + height, height, top: top - listTop };",
    "      });",
    "      const from = rows.indexOf(row);",
    "      const scroller = nearestScroller(row);",
    "      const listening = new AbortController();",
    "      const { signal } = listening;",
    "      const ofHeldPointer = (handler) => (next) => { if(next.pointerId === held.pointerId) handler(next); };",
    "      held = { frame: 0, framesWithoutButton: null, from, gap: from, grip, height: homes[from].height, homeTop: homes[from].top, homes: homes.toSpliced(from, 1),",
    "        list, listHeight: list.clientHeight, listening, others: rows.toSpliced(from, 1), pointerId: event.pointerId, pressInList: event.clientY - listTop,",
    "        pressScroll: scroller.scrollTop, pressY: event.clientY, row, rows, scroller, scrolls: false, y: event.clientY };",
    "      grip.setPointerCapture(event.pointerId);",
    "      grip.focus({ preventScroll: true });",
    "      row.classList.add('service-row-lifted');",
    "      list.classList.add('service-list-sliding');",

    // A browser sends a move with no button as the button lifts, just before the release, so the release still lands the row. Only when none follows within a few frames,
    // which the frame loop counts, has the release gone missing.
    "      document.addEventListener('pointermove', ofHeldPointer((moved) => {",
    "        held.framesWithoutButton = (moved.buttons === 0) ? (held.framesWithoutButton ?? 0) : null;",
    "        held.y = moved.clientY;",
    "        held.scrolls ||= Math.abs(moved.clientY - held.pressY) >= 10;",
    "      }), { signal });",
    "      document.addEventListener('pointerup', ofHeldPointer(drop), { signal });",
    "      document.addEventListener('pointercancel', ofHeldPointer(() => { endHold(); }), { signal });",
    "      document.addEventListener('pointerdown', (next) => { if(next.isPrimary) endHold(); }, { capture: true, signal });",
    "      document.addEventListener('visibilitychange', () => { if(document.hidden) endHold(); }, { signal });",
    "      document.addEventListener('keydown', (pressed) => {",
    "        if(pressed.key !== 'Escape') return;",
    "        pressed.preventDefault();",
    "        endHold();",
    "      }, { capture: true, signal });",
    "      held.frame = requestAnimationFrame(onFrame);",
    "      onHold(true);",
    "    });",

    // A focused grip moves its row one place with Up and Down. The neighbor is the node that moves, so the grip keeps the focus, and a press at an end moves nothing and
    // leaves the page unscrolled. The tops are read first and a running glide cancelled before anything else reads the page, so a key held down carries each glide on
    // from where the row stands.
    "    root.addEventListener('keydown', (event) => {",
    "      const row = [ 'ArrowDown', 'ArrowUp' ].includes(event.key) ? rowOfGrip(event.target) : null;",
    "      if(!row || held) return;",
    "      event.preventDefault();",
    "      const rows = rowsOf(row);",
    "      const isUp = event.key === 'ArrowUp';",
    "      const neighbor = rows[rows.indexOf(row) + (isUp ? -1 : 1)];",
    "      if(!neighbor) return;",
    "      const tops = readRowTops(rows);",
    "      cancelRowGlides(rows);",
    "      if(isUp) { row.after(neighbor); }",
    "      else { row.before(neighbor); }",
    "      onMove(row);",
    "      window.glideRows({ moved: row, rows, topOf: (each) => tops.get(each) });",
    "    });",
    "  };",

    /* The ranked service list, the one list every surface that ranks services reads. The server composes the rows, and this moves the row nodes between the ranked list
     * and Other Services, where a stylesheet rule hides what only a ranked row shows, so a surface that saves by itself and one that saves on a button differ by the
     * onChange they pass, which is told what changed, 'move' or 'check', and the tags the ranked list reads after it. A surface that waits for a hold passes onHold as
     * well, which goes to the reorder control. Every read goes through the root, which outlives a panel the server replaces.
     */
    "  const serviceLists = [];",
    "  window.createServiceList = (root, { onChange, onHold }) => {",
    "    const ranked = () => root.querySelector('.service-list-ranked');",
    "    const rankedRows = () => Array.from(ranked().children);",
    "    const order = () => rankedRows().map((row) => row.getAttribute('data-tag'));",

    // Number the ranked rows, and hold the grips of the rows out of the list disabled, where the stylesheet hides them.
    "    function renumber() {",
    "      for(const [ index, row ] of rankedRows().entries()) {",
    "        row.querySelector('.service-rank').textContent = String(index + 1);",
    "        row.querySelector('.service-grip').disabled = false;",
    "      }",
    "      for(const grip of root.querySelectorAll('.service-list-other .service-grip')) grip.disabled = true;",
    "    }",

    "    function announce(row) {",
    "      window.announceRowMove(root.querySelector('.service-list-status'), row.getAttribute('data-name'), rankedRows(), row);",
    "    }",

    "    window.createRowReorder(root, {",
    "      onHold,",
    "      onMove: (row) => {",
    "        renumber();",
    "        announce(row);",
    "        onChange('move', order());",
    "      },",
    "      rowsOf: rankedRows",
    "    });",

    // Put a row at its name's place in Other Services.
    "    function placeInOther(row) {",
    "      const other = root.querySelector('.service-list-other');",
    "      const name = row.getAttribute('data-name');",
    "      other.insertBefore(row, Array.from(other.children).find((next) => (next !== row) && (next.getAttribute('data-name').localeCompare(name) > 0)) ?? null);",
    "    }",

    // Move a row across the lists as its box changes: a checked row to the bottom of the list, an unchecked one to its name's place in Other Services. Moving a node
    // takes the focus out of it, so the box takes the focus back.
    "    function toggle(box) {",
    "      const row = box.closest('.service-row');",
    "      if(box.checked) {",
    "        ranked().append(row);",
    "      } else {",
    "        placeInOther(row);",
    "      }",
    "      box.focus();",
    "      renumber();",
    "      if(box.checked) announce(row);",
    "      onChange('check', order());",
    "    }",

    // Show a whole list, for a surface that opens on one the page holds: each tag's row ranked in the tags' order with its box checked, and every other row unchecked in
    // Other Services. Channel Website always ranks, first when the tags leave it out, as the server's render ranks it. Nothing calls onChange, because the user changed
    // nothing.
    "    function show(tags) {",
    "      const shown = tags.includes('" + CHANNEL_WEBSITE_TAG + "') ? tags : [ '" + CHANNEL_WEBSITE_TAG + "', ...tags ];",
    "      const rows = Array.from(root.querySelectorAll('.service-row'));",
    "      for(const row of rows) {",
    "        const listed = shown.includes(row.getAttribute('data-tag'));",
    "        row.querySelector('[data-service-control=\"box\"]').checked = listed;",
    "        if(!listed) placeInOther(row);",
    "      }",
    "      for(const tag of shown) {",
    "        const row = rows.find((candidate) => candidate.getAttribute('data-tag') === tag);",
    "        if(row) ranked().append(row);",
    "      }",
    "      renumber();",
    "    }",

    "    const list = { order, root, show, toggle };",
    "    serviceLists.push(list);",
    "    return list;",
    "  };",
    "  window.registerAction('" + ACTIONS.toggleServiceRow + "', (target) => serviceLists.find((list) => list.root.contains(target))?.toggle(target));",

    /* The anchor toggle's tooltip, on every surface that renders one: the label its box's state shows, read from the toggle's own label spans, so the tooltip reads the
     * name the stylesheet gives the box and its words live in the server's render alone. The server renders each toggle with the tooltip of the state it renders, a
     * press on any toggle reaches this through its change event whatever action the box runs, and a script that sets a box with no event, as the channel editor's
     * Reset does, calls this itself.
     */
    "  window.writeAnchorTooltip = (box) => {",
    "    const toggle = box.closest('.anchor-toggle');",
    "    toggle.title = toggle.querySelector(box.checked ? '.anchor-label-anchored' : '.anchor-label-released').textContent;",
    "  };",
    "  document.addEventListener('change', (event) => { if(event.target.matches('.anchor-box')) window.writeAnchorTooltip(event.target); });",

    // Wizard controller factory. Creates a reusable controller for stepped wizard modals. Handles step state management, step indicator DOM updates, navigation
    // with validation, error display, and open/close lifecycle. Each wizard instance provides its own renderStep and validateStep callbacks. The controller exposes
    // a state object for the caller to store wizard-specific data (e.g., selected providers, form values). State is reset to {} on close.
    //
    // Config shape: { contentId, errorId?, forgetsOnBack?, modalId, onClose?, onRender, onValidate, stepsId?, titleId? }
    //   - contentId:  ID of the wizard-content div. Accepted for shape parity with the server-side wizard shell but not read by this controller.
    //   - errorId:    ID of the wizard-error div (optional, omit for modals without validation).
    //   - forgetsOnBack: Optional. When true, going back to a step forgets every step after it, for a wizard whose later steps depend on what an earlier one
    //                 chose, so a later step's marker is pressable again only once next() reaches that step anew.
    //   - modalId:    ID of the wizard-modal root div.
    //   - onClose:    Optional callback invoked when close() is called, before hiding the modal.
    //   - onRender:   function(step) called to render step content into the content div.
    //   - onValidate: function(step) returns an error string or empty string (sync), or a Promise resolving to one (async). Async validation is supported for
    //                 operations like saving data to the server before advancing. The controller detects thenable returns and waits for resolution.
    //   - stepsId:    ID of the wizard-steps container (optional, defaults to modalId + '-steps').
    //   - titleId:    ID of the title h3 element (optional, for dynamic title updates).
    //
    // The wizard's step count is not configured: the controller reads it, each time it needs one, from the .wizard-step elements generateWizardModal rendered
    // from the wizard's steps list into the steps container, and a modal that renders no steps has none.
    //
    // Returns: { back, close, getStep, goToStep, hide, next, open, setError, setTitle, show, state }
    "  window.createWizardController = (config) => {",
    "    let currentStep = 1;",
    "    let highestStep = 1;",
    "    const stepsContainerId = config.stepsId || (config.modalId + '-steps');",

    // The steps the modal renders, read from the steps container, none when it has no container.
    "    function renderedSteps() {",
    "      const container = document.getElementById(stepsContainerId);",
    "      return container ? container.querySelectorAll('.wizard-step') : [];",
    "    }",

    // Update the step indicator DOM. Iterates the rendered steps, setting active/completed/clickable classes and attaching click handlers for visited steps; a
    // modal that renders no steps has nothing to update. Each marker is a button, disabled unless it is clickable, so the current step and any not yet visited
    // stay out of the tab order and take no press, and the current one alone says it is the current step.
    "    function updateStepIndicator() {",
    "      for(const step of renderedSteps()) {",
    "        const stepNum = parseInt(step.getAttribute('data-step'), 10);",
    "        const clickable = (stepNum !== currentStep) && (stepNum <= highestStep);",
    "        step.classList.remove('active', 'completed', 'clickable');",
    "        if(stepNum < currentStep) step.classList.add('completed');",
    "        if(stepNum === currentStep) step.classList.add('active');",
    "        if(clickable) step.classList.add('clickable');",
    "        step.disabled = !clickable;",
    "        if(stepNum === currentStep) { step.setAttribute('aria-current', 'step'); } else { step.removeAttribute('aria-current'); }",
    "        step.onclick = () => ctrl.goToStep(stepNum);",
    "      }",
    "    }",

    // Clear the error display.
    "    function clearError() {",
    "      if(!config.errorId) return;",
    "      const el = document.getElementById(config.errorId);",
    "      if(el) { el.textContent = ''; el.style.display = 'none'; }",
    "    }",

    // Render the current step. Clears errors, updates the step indicator, and delegates to the caller's onRender callback. The step drawn can take the focus
    // away from the control that held it, a pressed marker turning current or a Back or Next the step hides, so the modal then places a lost focus on the step.
    "    function render() {",
    "      clearError();",
    "      updateStepIndicator();",
    "      config.onRender(currentStep);",
    "      window.modalDialog.focusContent(document.getElementById(config.modalId));",
    "    }",

    // Advance to a target step. Called by both next() and goToStep() after validation succeeds.
    "    function advance(target) {",
    "      currentStep = target;",
    "      if(currentStep > highestStep) highestStep = currentStep;",
    "      render();",
    "    }",

    // Return to an earlier step, for back() and goToStep(). A wizard that forgets on back lowers its highest visited step to the one returned to.
    "    function retreat(target) {",
    "      currentStep = target;",
    "      if(config.forgetsOnBack) highestStep = target;",
    "      render();",
    "    }",

    // Validate the current step and advance to a target step if valid. Supports both sync and async onValidate callbacks. The async wrapper ensures the
    // return is always a Promise, so callers can uniformly await the result regardless of whether onValidate is sync or async.
    "    async function validateAndAdvance(target) {",
    "      try {",
    "        const err = await config.onValidate(currentStep);",
    "        if(err) { ctrl.setError(err); return false; }",
    "        advance(target);",
    "        return true;",
    "      } catch(e) { console.error('Wizard validation threw an unexpected error.', e); ctrl.setError('Validation failed.'); return false; }",
    "    }",

    "    const ctrl = {",

    // Arbitrary state object for the caller to store wizard-specific data. Reset to {} on close.
    "      state: {},",

    // Navigate backward one step.
    "      back() {",
    "        if(currentStep > 1) retreat(currentStep - 1);",
    "      },",

    // Close the modal. Invokes the optional onClose callback before hiding, then resets state.
    "      close() {",
    "        if(config.onClose) config.onClose();",
    "        window.modalDialog.close(document.getElementById(config.modalId));",
    "        ctrl.state = {};",
    "      },",

    // Return the current step number.
    "      getStep() {",
    "        return currentStep;",
    "      },",

    // Navigate to a specific step by clicking the step indicator. Going backward is always allowed for visited steps. Going forward validates the current step
    // and only allows jumps to previously visited steps. Always returns a Promise, since validateAndAdvance is itself async; it resolves to false if validation
    // failed, regardless of whether onValidate is sync or async.
    "      goToStep(n) {",
    "        if(n === currentStep) return;",
    "        if(n > highestStep) return;",
    "        if(n > currentStep) {",
    "          return validateAndAdvance(n);",
    "        }",
    "        retreat(n);",
    "      },",

    // Hide a button by ID.
    "      hide(id) {",
    "        const el = document.getElementById(id);",
    "        if(el) el.style.display = 'none';",
    "      },",

    // Navigate forward one step. Validates the current step first. Always returns a Promise, since validateAndAdvance is itself async; it resolves to false
    // if validation failed, regardless of whether onValidate is sync or async.
    "      next() {",
    "        if(currentStep >= renderedSteps().length) return true;",
    "        return validateAndAdvance(currentStep + 1);",
    "      },",

    // Render and open the modal, in that order, so the first focus lands on rendered content. Options: { highestStep, opener, step, title } - all optional.
    "      open(options) {",
    "        const opts = options || {};",
    "        currentStep = opts.step || 1;",
    "        highestStep = opts.highestStep || currentStep;",
    "        if(opts.title && config.titleId) {",
    "          const titleEl = document.getElementById(config.titleId);",
    "          if(titleEl) titleEl.textContent = opts.title;",
    "        }",
    "        render();",
    "        window.modalDialog.open(document.getElementById(config.modalId), opts.opener);",
    "      },",

    // Show a validation error message.
    "      setError(msg) {",
    "        if(!config.errorId) return;",
    "        const el = document.getElementById(config.errorId);",
    "        if(el) { el.textContent = msg; el.style.display = msg ? '' : 'none'; }",
    "      },",

    // Update the modal title dynamically.
    "      setTitle(html) {",
    "        if(!config.titleId) return;",
    "        const el = document.getElementById(config.titleId);",
    "        if(el) el.innerHTML = html;",
    "      },",

    // Show a button by ID.
    "      show(id) {",
    "        const el = document.getElementById(id);",
    "        if(el) el.style.display = '';",
    "      }",

    "    };",

    // Attach click handlers to controller-managed buttons within the modal. Role-tagged buttons (data-wizard-role) and the X close button (.wizard-close) get
    // handlers attached from inside the IIFE closure, where the controller variable is accessible. This is the same pattern used for step indicator click
    // handlers and avoids the inline-onclick-to-global-scope problem that breaks when controller instances are IIFE-scoped.
    "    const modal = document.getElementById(config.modalId);",
    "    if(modal) {",
    "      const roleButtons = modal.querySelectorAll('[data-wizard-role]');",
    "      for(const btn of roleButtons) {",
    "        const role = btn.getAttribute('data-wizard-role');",
    "        if(role === 'back') { btn.onclick = () => { ctrl.back(); }; }",
    "        else if(role === 'next') { btn.onclick = () => { ctrl.next(); }; }",
    "        else if(role === 'close') { btn.onclick = () => { ctrl.close(); }; }",
    "      }",
    "      const closeBtn = modal.querySelector('.wizard-close');",
    "      if(closeBtn) { closeBtn.onclick = () => { ctrl.close(); }; }",
    "    }",

    "    return ctrl;",
    "  };",

    /* Channel table DOM manipulation namespace. All functions that insert, remove, filter, sort, or update channel table rows live here as methods of a single
     * namespace object. Internal collaborators invoke each other via this.* which keeps the call graph contained inside the namespace. External callers across
     * all client scripts use channelTable.* (e.g., channelTable.applyPatch, channelTable.sort).
     *
     * The page carries display rows only. A channel's edit form is the server's, fetched when the user opens Edit: placeEditForm puts it in the one #channel-editor
     * shell and opens that dialog, the shell's data-channel-key naming the channel it holds, and removeEditForm takes it away as the editor closes, so a shell holding a
     * form is always an open editor. The display row stays shown behind the dialog.
     *
     * A row whose editor holds the user's changes keeps its update until the editor closes. While the edit form differs from the values it opened with, or while
     * the channel number or station ID cell editor is open, applyPatch keeps the server's newest entry for the row whole, and releaseRow applies it when the
     * editor closes. An open edit form that matches the values it opened with takes its row's update at once, the new display row behind the dialog, and
     * showEditForm loads the form again on the new render, so a save from a form the user never edited sends the newest render's values rather than writing back
     * one that changed elsewhere. A remove, every other row and every count a patch carries apply as they arrive, unless the patch stands below the last render
     * the page holds for them, which applyPatch's order reads.
     */
    "  window.channelTable = {",

    /* Cached column index map for _getSortValue. Built lazily on first access by scanning the table header row's data-sort-field attributes, then held for
     * the page lifetime with no invalidation path. Do not introduce dynamic thead mutation without also adding cache invalidation - the column-index cache
     * assumes the header is rendered once by the server and never rebuilt client-side - only CSS visibility classes are toggled by toggleColumn, never DOM
     * structure. If that assumption changes, set _colIndexCache = null after rewriting the header row.
     */
    "    _colIndexCache: null,",

    /* The entries held for rows whose editor holds the user's changes, keyed by channel key. Each record carries the server's newest entry for the row whole, its
     * display row, because the client never composes row markup, beside the newest logo URL stamped while it waited, null when none was, and the render of the
     * patch the entry came in, so the entry stands in the order as an applied one does and only a newer render replaces it. releaseRow applies a record once
     * the row's editors have closed, under the same order, and any entry that applies for the key, a remove among them, drops it.
     */
    "    _heldRows: new Map(),",

    // The focus insertRow noted as it took away the row holding it, as the channel's key, the index of the cell holding the control, the control's action and
    // whether the window showed the control, which applyPatch lands and clears as it ends, null while none waits.
    "    _carry: null,",

    /* The page's record of the server's renders, which applyPatch reads each patch's place against. The runs are the processes whose patches the page has seen,
     * in the order it first saw each, the last being the newest, so a run's place in the list is its age. The row renders hold, by channel key, the render of
     * the last update or remove applied for the key, and the counts render is that of the last patch whose counts applied. The page keeps one record across
     * runs, so a run it has never seen joins the list as the newest and clears nothing: the comparison reads the run before the order, so that run's patches
     * stand above every render kept from a run the page has left, and a late patch of a left run meets, for a row the newest run has not written, the render
     * its own run last applied there, so it never draws a row older than the one the page shows.
     */
    "    _runs: [],",
    "    _rowRenders: new Map(),",
    "    _countsRender: null,",

    // The own-order count of the newest counts the page has applied, which drawOwnOrders writes, null until any apply, so the count the served HTML carries stands.
    "    _ownOrders: null,",

    // Whether a render stands above another, the one comparison the order makes: every render of a run the page saw later stands above every render of a run it saw
    // earlier, and within one run the higher order stands above. Any render stands above none, an empty record or an entry held from a patch that carried none.
    "    _standsAbove(render, other) {",
    "      if(!other) return true;",
    "      const run = this._runs.indexOf(render.run);",
    "      const otherRun = this._runs.indexOf(other.run);",
    "      return (run > otherRun) || ((run === otherRun) && (render.order > other.order));",
    "    },",

    // The control a selector names in a channel's display row, found anew because an update can rebuild the row, or null with no such row or control. Every read of a
    // row's control that a rebuild can replace goes through here, and it is public because the config script's reads do too.
    "    rowControl(key, selector) {",
    "      return document.getElementById('display-row-' + key)?.querySelector(selector) ?? null;",
    "    },",

    /* Give the control a selector names in a channel's display row the focus while the row shows, a row the stylesheet hides handing it to the same control of its
     * nearest shown neighbor. Every carry of a focus through a rebuild of a row goes through _focusInRows, the walk this shares with applyPatch's landing.
     */
    "    focusRowControl(key, selector) {",
    "      this._focusInRows(key, (row) => row.querySelector(selector));",
    "    },",

    /* Give the control controlOf finds in a channel's display row the focus while the row shows, and have the page follow it unless follow is false: the focus
     * asks for no scroll of its own, so a browser that centers a focused control does not, and scrollIntoView at the nearest edge then moves the page only when the
     * control is out of view, as a row a change re-sorted can be. The page follows only while no menu is shown, because a scroll of the page closes a shown menu,
     * so a menu a person has open stays open as the focus lands. A row the stylesheet hides, as Show disabled and the tag filter do, hands the focus to the
     * control controlOf finds in the nearest shown row after it that holds one, else in the nearest shown row before it that holds one, else nothing moves, and a
     * row a patch removed has no place among the rows, so nothing moves. A row shows when its own computed display is not none, which is how the stylesheet hides
     * one.
     */
    "    _focusInRows(key, controlOf, follow = true) {",
    "      const row = document.getElementById('display-row-' + key);",
    "      if(!row) return;",
    "      const shows = (each) => window.getComputedStyle(each).display !== 'none';",
    "      const rows = Array.from(row.parentElement.children);",
    "      const at = rows.indexOf(row);",
    "      const order = shows(row) ? [row] : [ ...rows.slice(at + 1), ...rows.slice(0, at).toReversed() ];",
    "      for(const each of order) {",
    "        const control = shows(each) ? controlOf(each) : null;",
    "        if(control) {",
    "          control.focus({ preventScroll: true });",
    "          if(follow && !shownMenu) control.scrollIntoView({ block: 'nearest' });",
    "          return;",
    "        }",
    "      }",
    "    },",

    // The channel whose form the editor shell holds, null when it holds none. One shell serves every channel, so every read of an open editor compares this key. It is
    // public because the config script's load and close compare it too.
    "    editorKey() {",
    "      return document.getElementById('channel-editor')?.dataset.channelKey ?? null;",
    "    },",

    // The form the shell holds for a channel, null when it holds another channel's or none.
    "    _editorForm(key) {",
    "      return (this.editorKey() === key) ? document.getElementById('edit-channel-form-' + key) : null;",
    "    },",

    // The state of a row's editors, which decides what an update for the row does and whether an edit form that lands for the row is placed: 'changed' while the
    // channel number or station ID cell editor is open, or while the open edit form differs from the serialization recordEditForm took when it opened;
    // 'untouched' while the open edit form equals it; 'none' when no editor is open, the shell holding another channel's form or none. The cell editor counts as
    // changed whenever it is open, because its save sends only the field typed and only when it changed. It is public because the config script's showEditForm reads
    // it as a loaded form lands, and a script reaches this namespace only through its public members.
    "    editorState(key) {",
    "      if(this.rowControl(key, 'input.inline-edit')) return 'changed';",
    "      const form = this._editorForm(key);",
    "      if(!form) return 'none';",
    "      return (this._formState(form) === form._formAtOpen) ? 'untouched' : 'changed';",
    "    },",

    // Serialize an edit form as its controls would submit it. A hidden input's default value follows its value, so the form's own defaults cannot tell a typed change
    // from the render's values, and editorState compares this serialization against the one recorded when the form opened.
    "    _formState(form) {",
    "      return new URLSearchParams(new FormData(form)).toString();",
    "    },",

    // Record a channel's edit form serialization as the form opens, the baseline editorState compares the open form against. showEditForm calls this on every
    // form it places, so a form loaded again on a new render compares against that render. The baseline hangs on the form node, as the missed-update mark does, so a
    // close or a reload takes each with the form and the next channel's form starts with neither.
    "    recordEditForm(key) {",
    "      const form = this._editorForm(key);",
    "      if(form) form._formAtOpen = this._formState(form);",
    "    },",

    // Read the server-stamped sort value from a row's cell for a given field. Private helper used by sort() and insertRow() to compute insertion order.
    "    _getSortValue(row, field) {",
    "      if(!this._colIndexCache) {",
    "        this._colIndexCache = {};",
    "        const ths = document.querySelectorAll('.channel-table th[data-sort-field]');",
    "        for(let i = 0; i < ths.length; i++) { this._colIndexCache[ths[i].getAttribute('data-sort-field')] = i; }",
    "      }",
    "      const idx = this._colIndexCache[field];",
    "      if(idx === undefined) return '';",
    "      const cell = row.children[idx];",
    "      return cell?.getAttribute('data-sort-value') || '';",
    "    },",

    /* Apply a channel table patch from a mutation response or SSE event. Handles whichever fields are present: rows (insert/remove), counts (summary header),
     * scopeCounts (Quick Actions toggles), hdhrCounts, tagCounts, logos. This is the single entry point for all channel table updates, so it is where the order
     * of the server's renders is kept and where an update for a row whose editor holds the user's changes waits.
     *
     * An answer and a status event travel separate connections, so a patch the server rendered earlier can arrive after one it rendered later, and each patch's
     * render names its place: a patch of the page's newest run stands at its order, a patch of a run the page has never seen makes that run the newest and
     * clears nothing, and a patch of a run the page has left stands below every patch of the newest, because a process that has ended renders nothing more, and
     * at its order against that run's own renders, so a late one never draws a row older than the one its run last wrote. An update or a remove for a row
     * applies only when it stands above the last update or remove applied for the row and above the entry held for it, and a remove is recorded as an update
     * is, so an older update never puts a removed row back while a newer one adds it. An arrival standing below the held entry is dropped, and where the row's
     * editor reads untouched or closed the held entry applies in its place. The counts, scope counts, HDHR counts and tag counts apply together, only from a
     * patch standing above the last whose counts applied, each a snapshot of the whole table rather than of one row. A patch with no render, the logos patch the
     * server sends among them, applies as it arrives and moves no record.
     *
     * An update for a row whose editor holds the user's changes is held, a newer render replacing an older one, until releaseRow applies it as the editor
     * closes. An update for a row whose edit form is open and untouched applies its display row behind the open form and has showEditForm load the form again
     * on the new render, the open form staying in place, its advanced section and its focus as the user leaves them, until the new one lands. A remove that
     * applies takes any open editor with the row and drops a held entry, because a save from an editor left open would write the removed channel back.
     *
     * A focus on a control of a row the patch rebuilds goes to the control of the same cell and action in the row that replaces it, which insertRow notes before
     * it removes the row the patch rebuilds. The note lands once the post-update has run, because the tag filter's class reaches a rebuilt row only at the
     * refilter, and a landing ahead of it would focus a row the filter then hides. An apply nested in another, the held entry an older arrival applies in its
     * place, lands the note at its own end, after its own refilter over every row, so the enclosing apply finds none.
     */
    "    applyPatch(patch) {",
    "      if(!patch) return;",
    "      const render = patch.render;",
    "      if(render && !this._runs.includes(render.run)) {",
    "        this._runs.push(render.run);",
    "      }",

    // Apply row updates (insert, replace, or remove), each under the order and holding an update for a row whose editor holds the user's changes.
    "      if(patch.rows) {",
    "        for(const row of patch.rows) this._applyRow(row, render);",
    "      }",

    // The counts apply together, only from a patch standing above the last whose counts applied, and a patch with no render applies whichever it carries.
    "      const countsApply = !render || (Boolean(patch.counts) && this._standsAbove(render, this._countsRender));",
    "      if(countsApply && render) this._countsRender = render;",

    // Apply summary counts directly from server-computed values. The entries array drives a single loop rather than repeating the getElementById + null-check
    // pattern for each counter. Alphabetized by element ID.
    "      if(countsApply && patch.counts) {",
    "        const c = patch.counts;",
    "        for(const [ id, val ] of [",
    "          [ 'disabled-count', String(c.disabled) ],",
    "          [ 'enabled-count', String(c.enabled) ],",
    "          [ 'predefined-count', String(c.predefined) ],",
    "          [ 'total-count', String(c.total) ],",
    "          [ 'user-count', (c.user > 0) ? ', ' + String(c.user) + ' user' : '' ]",
    "        ]) { const el = document.getElementById(id); if(el) el.textContent = val; }",

    // The Services tab's count card and the link's note follow the same count, the newest the page has applied.
    "        this._ownOrders = c.ownOrders;",
    "        this.drawOwnOrders();",
    "      }",

    // Apply scope toggle counts from server-computed values, each count's numbers and text and then its box, drawn from them. Iterates the server payload
    // directly so this block stays symmetric with the tagCounts and logos blocks below, and so the client does not hardcode the set of scope names.
    "      if(countsApply && patch.scopeCounts) {",
    "        for(const [ s, sc ] of Object.entries(patch.scopeCounts)) {",
    "          const cb = document.querySelector('.scope-toggle[data-scope=\"' + s + '\"]');",
    "          const span = document.querySelector('.quick-action-count[data-scope=\"' + s + '\"]');",
    "          if(span) { span.setAttribute('data-enabled', sc.enabled); span.setAttribute('data-total', sc.total); " +
    "span.textContent = sc.enabled + ' of ' + sc.total + ' enabled'; }",
    "          if(cb) this.drawBulkToggle(cb);",
    "        }",
    "      }",

    // Apply HDHR bulk toggle counts from server-computed values, the count and then its box.
    "      if(countsApply && patch.hdhrCounts) {",
    "        const hc = patch.hdhrCounts;",
    "        const htoggle = document.getElementById('hdhr-bulk-toggle');",
    "        const hcount = document.getElementById('hdhr-bulk-count');",
    "        if(hcount) { hcount.setAttribute('data-enabled', hc.enabled); hcount.setAttribute('data-total', hc.total); " +
    "hcount.textContent = hc.enabled + ' of ' + hc.total; }",
    "        if(htoggle) this.drawBulkToggle(htoggle);",
    "      }",

    // Apply tag bulk toggle counts from server-computed values, each count and then its box.
    "      if(countsApply && patch.tagCounts) {",
    "        for(const [ tagName, tc ] of Object.entries(patch.tagCounts)) {",
    "          const ttoggle = document.querySelector('.tag-bulk-toggle[data-tag=\"' + tagName + '\"]');",
    "          const tcount = document.querySelector('[data-tag-count=\"' + tagName + '\"]');",
    "          if(tcount) { tcount.setAttribute('data-enabled', tc.count); tcount.setAttribute('data-total', tc.total); " +
    "tcount.textContent = tc.count + ' of ' + tc.total; }",
    "          if(ttoggle) this.drawBulkToggle(ttoggle);",
    "        }",
    "      }",

    // Apply channel logos from a logo map (key -> URL). Sets data-logo attributes on matching rows so processLogos() can render the images. A row whose entry
    // is held keeps the URL on its record as well, because the held render may predate the logo, and the release stamps it again.
    "      if(patch.logos) {",
    "        for(const [ key, logoUrl ] of Object.entries(patch.logos)) {",
    "          const held = this._heldRows.get(key);",
    "          if(held) held.logo = logoUrl;",
    "          const logoRow = document.getElementById('display-row-' + key);",
    "          const nameCell = logoRow?.querySelector('.channel-name-cell');",
    "          nameCell?.parentElement?.setAttribute('data-logo', logoUrl);",
    "        }",
    "      }",

    // Post-update: re-apply the tag column filter, draw the Sources cells' icons and render any new logos. Row insertions arrive without the tag column filter's class
    // and with their service spans bare, the icon pass running once over whatever landed. Logo rendering handles both logo-only patches and newly-inserted rows.
    "      if(patch.rows && (patch.rows.length > 0)) this.refilter();",
    "      if(patch.rows && (patch.rows.length > 0)) processServiceDisplays();",
    "      if(patch.logos || (patch.rows && (patch.rows.length > 0))) this.processLogos();",

    // Land the focus insertRow noted on the control of the same cell and action, through the walk a hidden row hands the focus to its neighbor by, the page
    // following it only where the window showed the control as its row went.
    "      const carry = this._carry;",
    "      this._carry = null;",
    "      if(!carry) return;",
    "      this._focusInRows(carry.key, (row) => {",
    "        const cell = row.children[carry.cellAt];",
    "        return cell ? (tabStops(cell).find((control) => this._actionOf(control, cell) === carry.action) ?? null) : null;",
    "      }, carry.follow);",
    "    },",

    // Apply one row entry of a patch under the order applyPatch states, the render being its patch's, or undefined for a patch that carries none.
    "    _applyRow(row, render) {",
    "      const held = this._heldRows.get(row.key);",
    "      if(render) {",
    "        const belowHeld = Boolean(held) && !this._standsAbove(render, held.render);",
    "        if(belowHeld || !this._standsAbove(render, this._rowRenders.get(row.key))) {",
    "          if(belowHeld && (this.editorState(row.key) !== 'changed')) this._applyHeld(row.key);",
    "          return;",
    "        }",
    "      }",
    "      if(row.action === 'remove') {",
    "        this._heldRows.delete(row.key);",
    "        if(render) this._rowRenders.set(row.key, render);",
    "        this.removeRow(row.key);",
    "        return;",
    "      }",
    "      if((row.action !== 'update') || !row.displayRow) return;",
    "      const state = this.editorState(row.key);",
    "      if(state === 'changed') { this._heldRows.set(row.key, { logo: null, render, row }); return; }",
    "      this._heldRows.delete(row.key);",
    "      if(render) this._rowRenders.set(row.key, render);",
    "      this.insertRow(row.displayRow, row.key);",
    "      if(state === 'untouched') void showEditForm(row.key);",
    "    },",

    // Apply the entry held for a row, with the logo stamped while it waited, under the same order as an arrival, so the row's record moves to the entry's render.
    // The logo applies as a logos patch does, whatever the row does. The release calls this once the row's editors have closed, and so does an older arrival while
    // the row's editor reads untouched or closed.
    "    _applyHeld(key) {",
    "      const held = this._heldRows.get(key);",
    "      this._heldRows.delete(key);",
    "      this.applyPatch({ ...((held.logo === null) ? {} : { logos: { [key]: held.logo } }), render: held.render, rows: [held.row] });",
    "    },",

    /* Write the Services tab's count card and the link's note from the newest counts the page has applied, each gone at zero, since any write can change how many
     * channels hold an order of their own. The apply calls this as its counts land, and the config script calls it after it places a Services panel or a link,
     * because that HTML carries the count of its own render, which can be older than the counts the page has applied. With no counts applied yet the HTML's
     * own count stands.
     */
    "    drawOwnOrders() {",
    "      const count = this._ownOrders;",
    "      if(count === null) return;",
    "      const card = document.getElementById('own-order-card');",
    "      if(card) {",
    "        card.hidden = (count === 0);",
    "        document.getElementById('own-order-count').textContent = ownOrderLabel(count).sentence;",
    "      }",
    "      const note = document.getElementById('own-order-note');",
    "      if(note) {",
    "        note.hidden = (count === 0);",
    "        note.textContent = ownOrderLabel(count).note;",
    "      }",
    "    },",

    /* Draw a Quick Actions toggle's box from the numbers its row's count carries: checked when every channel of a nonzero total counts, and partial when some do.
     * The apply calls this as its counts land, the config script as the page loads and as a toggle's request settles, because a press leaves the box on the
     * direction it asked for and a refused, failed or declined toggle leaves the count where it stood, so every writer draws a box by this one rule.
     */
    "    drawBulkToggle(box) {",
    "      const count = box.closest('label').querySelector('.quick-action-count');",
    "      const enabled = Number(count.dataset.enabled);",
    "      const total = Number(count.dataset.total);",
    "      box.checked = (total > 0) && (enabled === total);",
    "      box.indeterminate = (enabled > 0) && (enabled < total);",
    "    },",

    // The action a press on a control inside a row's cell dispatches, read as the dispatcher reads a press: the nearest element at or above the control carrying a
    // click or change action, inside the cell, or null with none there.
    "    _actionOf(control, cell) {",
    "      const trigger = control.closest('[data-click-action], [data-change-action]');",
    "      return (trigger && cell.contains(trigger)) ? (trigger.dataset.clickAction ?? trigger.dataset.changeAction) : null;",
    "    },",

    /* Insert or replace a channel's display row in the table, removing the existing display row with the same key first (handles edits and overrides of builtin
     * channels). Uses the current table sort field and direction for correct insertion order.
     *
     * A focus on a control of the row this removes is noted before it goes, for applyPatch to land on the new row's control of the same cell and action. The
     * cell and the action name the control rather than its place among the row's controls, because a row's controls change between renders, Disable giving way
     * to Enable in a cell that holds fewer controls once the channel is disabled. The action is the one a press on the control dispatches, read the dispatcher's
     * way, because the number, station ID and tags cells' buttons carry none of their own and a press on one reaches its cell's. The note keeps whether the window
     * showed the control, so the page follows a focus a person can see and never brings back one a person scrolled away from, as a background redraw of the
     * row would.
     */
    "    insertRow(displayRow, key) {",
    "      const table = document.querySelector('.channel-table');",
    "      const tbody = table?.querySelector('tbody');",
    "      if(!table || !tbody || !displayRow) return;",
    "      const old = document.getElementById('display-row-' + key);",
    "      const cells = old ? Array.from(old.children) : [];",
    "      const held = document.activeElement;",
    "      const cell = cells.find((each) => each.contains(held));",
    "      const action = cell ? this._actionOf(held, cell) : null;",
    "      if(action) {",
    "        const box = held.getBoundingClientRect();",
    "        this._carry = { action, cellAt: cells.indexOf(cell), follow: (box.bottom > 0) && (box.top < window.innerHeight), key };",
    "      }",
    "      old?.remove();",
    "      const temp = document.createElement('tbody');",
    "      temp.innerHTML = displayRow;",
    "      const newDisplayRow = temp.firstElementChild;",
    "      const sortField = table.getAttribute('data-sort-field') || 'name';",
    "      const sortDir = table.getAttribute('data-sort-dir') || 'asc';",
    "      const newVal = this._getSortValue(newDisplayRow, sortField);",
    "      const rows = tbody.querySelectorAll('tr[id^=\"display-row-\"]');",
    "      let next = null;",
    "      for(const row of rows) {",
    "        const rowVal = this._getSortValue(row, sortField);",
    "        const cmp = (sortDir === 'asc') ? (newVal < rowVal) : (newVal > rowVal);",
    "        if(cmp) {",
    "          next = row;",
    "          break;",
    "        }",
    "      }",
    "      tbody.insertBefore(newDisplayRow, next);",
    "      this.processLogos();",
    "    },",

    // Remove a channel's display row from the table. An editor open on the channel closes with it and says why, because a save from it would write the removed channel
    // back.
    "    removeRow(key) {",
    "      document.getElementById('display-row-' + key)?.remove();",
    "      if(this.editorKey() !== key) return;",
    "      this.removeEditForm(key);",
    "      showToast('This channel was removed, so its editor closed.', 'info');",
    "    },",

    // Where the one profile reference panel goes back to, marked as a link in the editor moves it, and null while it stands at home.
    "    _profileReferenceHome: null,",

    // Show the profile reference beside a link in the editor, because the page behind the dialog is out of reach, leaving a mark where it stands.
    "    showProfileReferenceAt(hint) {",
    "      const reference = document.getElementById('profile-reference');",
    "      if(!this._profileReferenceHome) {",
    "        this._profileReferenceHome = document.createComment('profile reference');",
    "        reference.before(this._profileReferenceHome);",
    "      }",
    "      hint.after(reference);",
    "      reference.style.display = 'block';",
    "    },",

    // Send the profile reference back to its place, closed, ahead of the form it sits in going away with it.
    "    _sendProfileReferenceHome() {",
    "      if(!this._profileReferenceHome) return;",
    "      const reference = document.getElementById('profile-reference');",
    "      reference.style.display = 'none';",
    "      this._profileReferenceHome.replaceWith(reference);",
    "      this._profileReferenceHome = null;",
    "    },",

    // Send the reference home when a node about to leave the page holds it, so the page keeps its one panel.
    "    releaseProfileReference(node) {",
    "      if(node.contains(document.getElementById('profile-reference'))) this._sendProfileReferenceHome();",
    "    },",

    // Put the form the server built for a channel in the editor shell, in place of what it holds, take the title the form carries, and open the dialog. A reload's open
    // changes nothing, because the dialog is already open.
    "    placeEditForm(key, html) {",
    "      const shell = document.getElementById('channel-editor');",
    "      if(!shell || !document.getElementById('display-row-' + key) || !html) return;",
    "      this._sendProfileReferenceHome();",
    "      document.getElementById('channel-editor-content').innerHTML = html;",
    "      shell.dataset.channelKey = key;",
    "      document.getElementById('channel-editor-title').textContent = document.getElementById('edit-channel-form-' + key).dataset.editorTitle;",
    "      window.modalDialog.open(shell);",
    "    },",

    // Empty the shell and close the dialog as a channel's editor closes. A close for a channel the shell does not hold leaves an open editor alone.
    "    removeEditForm(key) {",
    "      if(this.editorKey() !== key) return;",
    "      const shell = document.getElementById('channel-editor');",
    "      window.modalDialog.close(document.getElementById('channel-discard'));",
    "      this._sendProfileReferenceHome();",
    "      document.getElementById('channel-editor-content').innerHTML = '';",
    "      delete shell.dataset.channelKey;",
    "      window.modalDialog.close(shell);",
    "    },",

    // Apply the entry held for a row once its editors have closed, with the logo stamped while it waited. Each editor's close calls this, and while any editor
    // of the row is still open it changes nothing, so the entry waits for the last of them to close.
    "    releaseRow(key) {",
    "      if(!this._heldRows.has(key) || (this.editorState(key) !== 'none')) return;",
    "      this._applyHeld(key);",
    "    },",

    // Re-apply the tag column filter, the one filter the page holds, after the server renders a row. The server never renders its class, so a rebuilt row it hides would
    // show, and while every tag checkbox is checked a rebuilt row is already right, so it does not run.
    "    refilter() {",
    "      if(document.querySelector('.tag-filter-checkbox:not(:checked)')) this.applyTagColumnFilter();",
    "    },",

    // Tag Column Filter - client-side view filter that shows/hides rows based on their data-channel-tags attribute. Transient (not persisted, resets on page load).
    // All tag checkboxes start checked (show all). Unchecking a tag hides rows that don't have ANY of the remaining checked tags.
    "    applyTagColumnFilter() {",
    "      const checkboxes = document.querySelectorAll('.tag-filter-checkbox');",
    "      const checkedTags = [];",
    "      let allChecked = true;",
    "      for(const checkbox of checkboxes) {",
    "        if(checkbox.checked) { checkedTags.push(checkbox.getAttribute('data-tag')); }",
    "        else { allChecked = false; }",
    "      }",
    "      const rows = document.querySelectorAll('tr[id^=\"display-row-\"]');",
    "      for(const row of rows) {",
    "        if(allChecked) {",
    "          row.classList.remove('tag-filtered');",
    "          continue;",
    "        }",
    "        const tags = row.getAttribute('data-channel-tags');",
    "        const channelTags = tags ? tags.split(',') : [];",
    "        const visible = channelTags.some((ct) => checkedTags.includes(ct));",
    "        row.classList.toggle('tag-filtered', !visible);",
    "      }",

    // Show or hide the playlist hint icon based on filter state. When the filter is active, users can click the icon to see the corresponding playlist URL.
    "      const hintBtn = document.getElementById('playlist-hint-btn');",
    "      if(hintBtn) { hintBtn.style.display = allChecked ? 'none' : ''; }",

    // Update the toggle label to reflect the current state: "Show All" when some are unchecked, "Show None" when all are checked.
    "      const toggle = document.getElementById('tag-filter-toggle');",
    "      if(toggle) { toggle.textContent = allChecked ? 'Show None' : 'Show All'; }",
    "    },",

    // Sort the channel table by the specified field. Toggles direction if the same field is clicked again. Persists the sort preference to the server.
    "    sort(field) {",
    "      const table = document.querySelector('.channel-table');",
    "      if(!table) return;",
    "      const currentField = table.getAttribute('data-sort-field');",
    "      const currentDir = table.getAttribute('data-sort-dir') || 'asc';",
    "      const dir = (field === currentField) ? ((currentDir === 'asc') ? 'desc' : 'asc') : 'asc';",
    "      table.setAttribute('data-sort-field', field);",
    "      table.setAttribute('data-sort-dir', dir);",
    "      const tbody = table.querySelector('tbody');",
    "      const displayRows = tbody.querySelectorAll('tr[id^=\"display-row-\"]');",
    "      const entries = [];",
    "      for(const dr of displayRows) {",
    "        const name = dr.children[1]?.textContent.trim().toLowerCase() ?? '';",
    "        entries.push({ displayRow: dr, name, val: this._getSortValue(dr, field) });",
    "      }",

    // Secondary sort by channel name stabilizes rows with identical primary values. Always ascending regardless of primary direction so groups maintain
    // consistent alphabetical order within the sort.
    "      entries.sort((a, b) => {",
    "        const cmp = (dir === 'asc') ? a.val.localeCompare(b.val) : b.val.localeCompare(a.val);",
    "        return (cmp !== 0) ? cmp : a.name.localeCompare(b.name);",
    "      });",
    "      for(const entry of entries) {",
    "        tbody.appendChild(entry.displayRow);",
    "      }",

    // Update each header's sort state: the sorted header's arrow and aria-sort, and neither on any other. The label and its button are never written, so a header's
    // focused button keeps its focus through the sort it pressed.
    "      for(const th of table.querySelectorAll('th.sortable')) {",
    "        const sorted = th.getAttribute('data-sort-field') === field;",
    "        th.querySelector('.sort-arrow').textContent = sorted ? ((dir === 'asc') ? ' \\u25B2' : ' \\u25BC') : '';",
    "        if(sorted) { th.setAttribute('aria-sort', (dir === 'asc') ? 'ascending' : 'descending'); }",
    "        else { th.removeAttribute('aria-sort'); }",
    "      }",
    "      void persistDisplayPrefs({ sortDirection: dir, sortField: field });",
    "    },",

    // Process channel logo data attributes. Finds all td[data-logo] elements and renders their channel-name-cell spans via channelDisplayHtml in 'both' mode.
    // Called on page load and after any DOM mutation that inserts server-rendered channel rows (add, edit, delete-with-replacement).
    "    processLogos() {",
    "      for(const cell of document.querySelectorAll('td[data-logo]')) {",
    "        if(cell.getAttribute('data-logo-processed')) continue;",
    "        const url = cell.getAttribute('data-logo');",
    "        const nameSpan = cell.querySelector('.channel-name-cell');",
    "        if(url && nameSpan) {",
    "          nameSpan.innerHTML = channelDisplayHtml(url, nameSpan.textContent || '', 'channel-table-logo', 'channel-table-text', 'both');",
    "          cell.setAttribute('data-logo-processed', '1');",
    "        }",
    "      }",
    "    }",
    "  };",

    /* Action registrations. The cross-cutting actions bound to functions defined in this same script, such as toggleDropdown and the channelTable methods. Each
     * subsystem registers its own actions in its corresponding script file; this block keeps shared-utility actions colocated with their definitions. Event
     * mechanics (data-<event>-prevent-default and data-<event>-close-dropdown) live declaratively on the trigger element, not in these handler bodies.
     */
    "  window.registerAction('" + ACTIONS.applyTagColumnFilter + "', () => channelTable.applyTagColumnFilter());",
    "  window.registerAction('" + ACTIONS.channelTableSort + "', (target) => channelTable.sort(target.dataset.field));",
    "  window.registerAction('" + ACTIONS.cycleTheme + "', cycleTheme);",
    "  window.registerAction('" + ACTIONS.toggleDropdown + "', (target, event) => toggleDropdown(target, { event }));",

    "})();",
    "</script>"
  ].join("\n");
}
