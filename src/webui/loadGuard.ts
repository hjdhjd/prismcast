/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loadGuard.ts: The landing page's load guard, which reloads the page once when its entry did not run before the page shows its load notice.
 */

/* The page names this module in its head on a tag of its own, ahead of the entry's, and it starts no feature. It imports nothing, so it runs whichever file of
 * the entry's graph failed to load, and for that reason it guards its own storage calls rather than reading the kit's, and its one listener ends itself rather
 * than taking a page signal. The server names on its tag the root element attributes it reads and writes, each from the one declaration the stylesheet's
 * notice rule reads too: the main tab selection, which the entry's tab selection records and which is the one definition of a page that loaded, and the
 * pending attribute. The guard finds its tag by the first of those attributes.
 *
 * As it evaluates the guard sets the pending attribute, so the notice's rule matches nothing while a load's outcome is being decided, and its tag holds the
 * first paint as the entry's does, so the attribute stands before any frame. At the window's load it decides once:
 *
 *   - The root carries the main tab selection: the load succeeded, so the guard clears the mark and the pending attribute.
 *   - The mark stands, or storage cannot read it: a second failure, or no way to remember a first, so the guard clears the mark and the pending attribute,
 *     and the rule shows the notice.
 *   - Otherwise it sets the mark and reloads the page. A mark that cannot be set means no retry: it clears the pending attribute and the rule shows the notice.
 *
 * The mark is one session storage entry, kept a tab and cleared by a load that succeeds and by the notice showing, so a tab reloads by itself at most once a
 * failure and a reload by hand after the notice gets its own attempt. It carries no time, because a time would add a threshold and a branch to save one retry
 * in a case a reload rarely fixes. A page the browser restores from its back-forward cache fires no load and reads nothing.
 */

// The session storage key of the mark set before the guard's one reload, which no other module names.
const RETRY_MARK = "prismcast-load-retry";

/**
 * Reads an attribute the server always writes on the guard's tag.
 * @param tag - The guard's tag.
 * @param name - The attribute's name.
 * @returns The attribute's value.
 * @throws An Error naming the attribute when the tag carries none.
 */
function tagAttribute(tag: Element, name: string): string {

  const value = tag.getAttribute(name);

  if(value === null) {

    throw new Error("The load guard's tag carries no " + name + " attribute.");
  }

  return value;
}

const tag = document.querySelector("script[data-ready-attribute]");

if(!tag) {

  throw new Error("The landing page holds no load guard tag.");
}

const readyAttribute = tagAttribute(tag, "data-ready-attribute");
const pendingAttribute = tagAttribute(tag, "data-pending-attribute");
const root = document.documentElement;

/**
 * Reads whether the mark stands.
 * @returns True when the mark stands or storage cannot read it.
 */
function markStands(): boolean {

  try {

    return sessionStorage.getItem(RETRY_MARK) !== null;
  } catch {

    return true;
  }
}

/**
 * Sets the mark.
 * @returns True when storage kept it.
 */
function setMark(): boolean {

  try {

    sessionStorage.setItem(RETRY_MARK, "1");

    return true;
  } catch {

    return false;
  }
}

/**
 * Clears the mark. Storage that throws holds no mark this tab can clear, so the throw is the end of it.
 */
function clearMark(): void {

  try {

    sessionStorage.removeItem(RETRY_MARK);
  } catch {

    // Storage that cannot be written holds nothing to clear.
  }
}

/**
 * Decides the load's outcome once the window has loaded: a success clears the mark, a first failure reloads under the mark, and a second failure, or one storage
 * cannot remember, leaves the notice to show.
 */
function settleLoad(): void {

  if(root.hasAttribute(readyAttribute) || markStands()) {

    clearMark();
    root.removeAttribute(pendingAttribute);

    return;
  }

  if(!setMark()) {

    root.removeAttribute(pendingAttribute);

    return;
  }

  window.location.reload();
}

root.setAttribute(pendingAttribute, "");
window.addEventListener("load", settleLoad, { once: true });
