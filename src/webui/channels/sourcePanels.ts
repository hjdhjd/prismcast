/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sourcePanels.ts: A channel row's Log in and Channel health panels, one panel every row shares, which a row's icon opens.
 */
import { attributeOf, elementIn, placeMarkup } from "../kit/dom.ts";
import { failureSentence, readAnswer, refusalSentence, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CHANNEL_MENU_IDS } from "../../routes/config/channels/menus.shared.ts";
import type { LoginPanel } from "../../routes/config/channels/endpoints/service.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { channelTable } from "../kit/channelTable.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { processServiceDisplays } from "../kit/render.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/* The panel is one menu every row shares, rendered after the table rather than in a row, so a patch rebuilding the row while it is open leaves it open with what
 * it holds, standing beside the rebuilt row's icon. The record of what it shows names the channel and the view rather than resting on the icon, which that rebuild
 * replaces, and a landing compares the record it opened under, so every close, through the hook that runs before the panel hides, drops an answer still out, and
 * so does the next open.
 */

/**
 * A view of the panel: the row's health or its sources' logins.
 */
type SourcePanelView = "health" | "login";

/**
 * What the shown panel shows: the channel and the view.
 */
interface ShownSourcePanel {

  readonly key: string;
  readonly view: SourcePanelView;
}

// What the panel shows, null while it is closed.
let shownSourcePanel: Nullable<ShownSourcePanel> = null;

/**
 * Opens the panel beside a row's icon in a view, or closes it when that view of that channel shows, so the row's other icon switches the view. Its opener finds
 * the row's icon anew, because a rebuild can put a new icon in the place of the one that opened it.
 * @param button - The row's icon.
 * @param event - The press.
 * @param view - The view.
 * @param fill - What fills the panel as it opens.
 */
function toggleSourcePanel(button: HTMLElement, event: Event, view: SourcePanelView, fill: (panel: HTMLElement, shown: ShownSourcePanel) => void): void {

  const panel = document.getElementById(CHANNEL_MENU_IDS.sourcePanel);

  if(!panel) {

    return;
  }

  const key = attributeOf(button, "data-channel-key");

  dropdowns.press(button, event, {

    draw: () => {

      const shown = { key, view };

      shownSourcePanel = shown;
      panel.setAttribute("aria-label", attributeOf(button, "aria-label"));
      fill(panel, shown);
    },
    here: (shownSourcePanel?.key === key) && (shownSourcePanel.view === view),
    menu: panel,
    opener: () => channelTable.shownRowControl(key, ".btn-icon-" + view)
  });
}

/**
 * Opens a row's health panel, the row's own sentence and the way to the channel's sources, or closes it when it shows.
 * @param button - The row's health icon.
 * @param event - The press.
 */
export function toggleChannelHealthPanel(button: HTMLElement, event: Event): void {

  toggleSourcePanel(button, event, "health", (panel) => {

    const health = elementIn(panel, ".source-panel-health", HTMLElement);

    elementIn(panel, ".source-panel-login", HTMLElement).replaceChildren();
    health.hidden = false;
    elementIn(panel, ".source-panel-sentence", HTMLElement).textContent = button.getAttribute("title");
    elementIn(health, "button", HTMLButtonElement).setAttribute("data-channel-key", attributeOf(button, "data-channel-key"));
  });
}

/**
 * Opens a row's login panel, which asks the server each time it opens, so it shows each source's login as it stands, or closes it when it shows.
 * @param button - The row's login icon.
 * @param event - The press.
 */
export function toggleChannelLoginPanel(button: HTMLElement, event: Event): void {

  toggleSourcePanel(button, event, "login", (panel, shown) => {

    elementIn(panel, ".source-panel-health", HTMLElement).hidden = true;
    elementIn(panel, ".source-panel-login", HTMLElement).replaceChildren();
    void loadLoginPanel(panel, shown);
  });
}

/* Fill the login view with the server's panel for the channel. The stylesheet places the panel against its row's icon, so a landing grows it there and a rebuild
 * of the row moves it with the icon. The focus goes into the panel so a keyboard reaches its buttons, which sit after the table rather than beside the icon.
 */
async function loadLoginPanel(panel: HTMLElement, shown: ShownSourcePanel): Promise<void> {

  const failure = "Failed to load the login panel";

  try {

    const answer = await readAnswer<LoginPanel>(await fetch("/config/channels/" + encodeURIComponent(shown.key) + "/login-panel"));

    if(shownSourcePanel !== shown) {

      return;
    }

    if(!answer.success) {

      panel.hidePopover();
      showToast(refusalSentence(failure, answer), { type: "error" });

      return;
    }

    placeMarkup(elementIn(panel, ".source-panel-login", HTMLElement), answer.panelHtml);
    processServiceDisplays();
    focusSourcePanel(panel);
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the panel did not load, so the console alone carries what failed.
    console.error("The login panel failed to load.", error);

    if(shownSourcePanel !== shown) {

      return;
    }

    panel.hidePopover();
    showToast(failureSentence(failure, thrownMessage(error)), { type: "error" });
  }
}

// Place the panel's own focus, each view's on every open: the health view's way to the channel's sources, and the login view's first Log in once its rows have
// landed, which their landing places for itself when they land after the panel shows.
function focusSourcePanel(panel: HTMLElement): void {

  const view = (shownSourcePanel?.view === "health") ? ".source-panel-health" : ".source-panel-login";

  panel.querySelector<HTMLElement>(view + " button")?.focus({ preventScroll: true });
}

/**
 * Starts the source panels: the hook that drops the record of what the panel shows before it hides, so an answer still out lands nowhere once it closes, the
 * panel's own focus, and the actions of each view's icon.
 */
export function startSourcePanels(): void {

  dropdowns.register(CHANNEL_MENU_IDS.sourcePanel, {

    beforeHide: () => {

      shownSourcePanel = null;
    },
    focus: focusSourcePanel
  });

  registerAction(ACTIONS.toggleChannelHealthPanel, (target, event) => {

    toggleChannelHealthPanel(target, event);
  });

  registerAction(ACTIONS.toggleChannelLoginPanel, (target, event) => {

    toggleChannelLoginPanel(target, event);
  });
}
