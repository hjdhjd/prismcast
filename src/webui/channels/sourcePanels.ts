/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sourcePanels.ts: A channel row's Log in and Channel health panels, one shared panel a row's icon opens.
 */
import { attributeOf, elementIn } from "../kit/dom.ts";
import { dropdowns, toggleDropdown } from "../kit/dropdowns.ts";
import { extractErrorMessage, readAnswer, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { LoginPanel } from "../../routes/config/channels/endpoints/service.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { channelTable } from "../kit/channelTable.ts";
import { positionPortal } from "../kit/portal.ts";
import { processServiceDisplays } from "../kit/render.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/* The panel sits on the body rather than in the row, so a patch rebuilding the row while it is open leaves it open with what it holds. The record of what it shows
 * names the channel and the view rather than resting on the icon, which that rebuild replaces, and a landing compares the record it opened under, so every close
 * path, through the before-close hook, drops an answer still out, and so does the next open.
 */

/**
 * A view of the panel: the row's health or its sources' logins.
 */
type SourcePanelView = "health" | "login";

/**
 * What the shown panel shows: the box its icon had as it opened, the channel and the view.
 */
interface ShownSourcePanel {

  readonly box: DOMRect;
  readonly key: string;
  readonly view: SourcePanelView;
}

// What the panel shows, null while it is closed.
let shownSourcePanel: Nullable<ShownSourcePanel> = null;

/**
 * Opens the panel beside a row's icon in a view, or closes it when that view of that channel shows. The panel takes no press, because each view places its own
 * focus on every open, and its opener finds the row's icon anew, because a rebuild can put a new icon in the place of the one that opened it.
 * @param button - The row's icon.
 * @param view - The view.
 * @param fill - What fills the panel as it opens.
 */
function toggleSourcePanel(button: HTMLElement, view: SourcePanelView, fill: (panel: HTMLElement, shown: ShownSourcePanel) => void): void {

  const panel = document.getElementById("channel-source-panel");

  if(!panel) {

    return;
  }

  const key = attributeOf(button, "data-channel-key");
  const isOpen = (shownSourcePanel?.key === key) && (shownSourcePanel.view === view);

  dropdowns.close();

  if(isOpen) {

    return;
  }

  toggleDropdown(button, { menu: panel, onOpen: () => {

    const shown = { box: button.getBoundingClientRect(), key, view };

    shownSourcePanel = shown;
    panel.setAttribute("aria-label", attributeOf(button, "aria-label"));
    fill(panel, shown);
  }, opener: () => channelTable.rowControl(key, ".btn-icon-" + view) });
}

/**
 * Opens a row's health panel, the row's own sentence and the way to the channel's sources, or closes it when it shows.
 * @param button - The row's health icon.
 */
export function toggleChannelHealthPanel(button: HTMLElement): void {

  toggleSourcePanel(button, "health", (panel) => {

    const health = elementIn(panel, ".source-panel-health", HTMLElement);
    const open = elementIn(health, "button", HTMLButtonElement);

    elementIn(panel, ".source-panel-login", HTMLElement).innerHTML = "";
    health.hidden = false;
    elementIn(panel, ".source-panel-sentence", HTMLElement).textContent = button.getAttribute("title");
    open.setAttribute("data-channel-key", attributeOf(button, "data-channel-key"));
    open.focus({ preventScroll: true });
  });
}

/**
 * Opens a row's login panel, which asks the server each time it opens, so it shows each source's login as it stands, or closes it when it shows.
 * @param button - The row's login icon.
 */
export function toggleChannelLoginPanel(button: HTMLElement): void {

  toggleSourcePanel(button, "login", (panel, shown) => {

    elementIn(panel, ".source-panel-health", HTMLElement).hidden = true;
    elementIn(panel, ".source-panel-login", HTMLElement).innerHTML = "";
    void loadLoginPanel(panel, shown);
  });
}

/* Fill the login view with the server's panel for the channel. The panel was positioned while empty, so every landing positions it again against the box its icon
 * had as the panel opened, which the record keeps, and the panel grows where it was drawn whatever a rebuild has done to the row or its icon while the answer was
 * out. A scroll of the page or a resize closes the panel, so while it is open that box still marks the place in the window it was drawn against. positionPortal
 * reads its anchor only through getBoundingClientRect, so an object answering the kept box stands in for the icon. The focus goes into the panel so a keyboard
 * reaches its buttons, which sit at the end of the body rather than beside the icon.
 */
async function loadLoginPanel(panel: HTMLElement, shown: ShownSourcePanel): Promise<void> {

  try {

    const answer = await readAnswer<LoginPanel>(await fetch("/config/channels/" + encodeURIComponent(shown.key) + "/login-panel"));

    if(shownSourcePanel !== shown) {

      return;
    }

    if(!answer.success) {

      dropdowns.close();
      showToast("Failed to load the login panel: " + extractErrorMessage(answer, "Unknown error."), { type: "error" });

      return;
    }

    elementIn(panel, ".source-panel-login", HTMLElement).innerHTML = answer.panelHtml;
    processServiceDisplays();
    positionPortal(panel, { getBoundingClientRect: () => shown.box });
    panel.querySelector<HTMLElement>(".source-panel-login button")?.focus({ preventScroll: true });
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the panel did not load, so the console alone carries what failed.
    console.error("The login panel failed to load.", error);

    if(shownSourcePanel !== shown) {

      return;
    }

    dropdowns.close();
    showToast("Failed to load the login panel: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Starts the source panels: the before-close hook that drops the record of what the panel shows, so an answer still out lands nowhere once it closes, and the
 * actions of each view's icon.
 */
export function startSourcePanels(): void {

  dropdowns.addHook(() => {

    shownSourcePanel = null;
  });

  registerAction(ACTIONS.toggleChannelHealthPanel, (target) => {

    toggleChannelHealthPanel(target);
  });

  registerAction(ACTIONS.toggleChannelLoginPanel, (target) => {

    toggleChannelLoginPanel(target);
  });
}
