/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * topLayer.helpers.ts: The DOM tier's top layer stand-in held to Chrome: one table of scenarios, each a setup, its steps and the outcome it records, and the
 * in-page runner that plays a scenario in a page and records it. The DOM tier runs each scenario through the stand-in and the browser tier through the
 * harness's Chrome, and each must record the same outcome, so the stand-in answers as Chrome does rather than as its author read the platform.
 *
 * Each tier presses by script, since a real press in Chrome dismisses an open menu the stand-in would leave open, and waits a task through setTimeout, which
 * each tier has. Where the stand-in differs from Chrome on purpose, the scenario carries what the stand-in records in Chrome's place and the reason it differs.
 */

/**
 * One scenario: the markup its page holds, the steps it takes, and what it records.
 */
export interface TopLayerScenario {

  // Where the stand-in differs from Chrome on purpose: what the stand-in records in place of the outcome, and why.
  readonly difference?: { readonly reason: string; readonly standIn: readonly string[] };

  // The body's markup. Defaults to the scenario page's own.
  readonly markup?: string;

  // The scenario, as the title of each tier's row.
  readonly name: string;

  // What Chrome records, and the stand-in with it unless the scenario names a difference.
  readonly outcome: readonly string[];

  // The steps, each a verb and its element's id, as the runner reads them.
  readonly steps: readonly string[];
}

/**
 * The scenario page's body: auto popovers and a manual one, an element that is no popover, a button naming a popover for each action, a closed dialog and an
 * open one. Each popover holds a child, so a read reaches the popover through closest.
 */
export const SCENARIO_MARKUP = [

  "<div id=\"a\" popover><span>a</span></div>",
  "<div id=\"b\" popover=\"auto\"><span>b</span></div>",
  "<div id=\"m\" popover=\"manual\"><span>m</span></div>",
  "<div id=\"plain\"><span>plain</span></div>",
  "<button id=\"toggle-a\" type=\"button\" popovertarget=\"a\"><span id=\"inside\">a</span></button>",
  "<button id=\"show-a\" type=\"button\" popovertarget=\"a\" popovertargetaction=\"show\">a</button>",
  "<button id=\"hide-a\" type=\"button\" popovertarget=\"a\" popovertargetaction=\"hide\">a</button>",
  "<dialog id=\"d\"><button id=\"in-d\" type=\"button\">d</button></dialog>",
  "<dialog id=\"shown\" open>shown</dialog>"
].join("");

/**
 * The line a popover's beforetoggle records.
 * @param id - The popover.
 * @param oldState - The state it leaves.
 * @param newState - The state it enters.
 * @param source - The id of the element that caused the change, none by default.
 * @returns The line.
 */
function before(id: string, oldState: string, newState: string, source = "-"): string {

  return "beforetoggle " + id + " " + oldState + ">" + newState + " " + source;
}

/**
 * The line a popover's toggle records.
 * @param id - The popover.
 * @param oldState - The state it left.
 * @param newState - The state it entered.
 * @param source - The id of the element that caused the change, none by default.
 * @returns The line.
 */
function toggled(id: string, oldState: string, newState: string, source = "-"): string {

  return "toggle " + id + " " + oldState + ">" + newState + " " + source;
}

/**
 * The line a read records, from the open popovers, the modal dialogs and the open dialogs, each in document order. Every query the read makes answers the open
 * popovers, so one list states them all, and the fragment, which holds no element of the page, answers none.
 * @param state - The page's state.
 * @param state.dialogs - The open dialogs. Defaults to the scenario page's open one.
 * @param state.modal - The modal dialogs. Defaults to none.
 * @param state.open - The open popovers. Defaults to none.
 * @returns The line.
 */
function reading({ dialogs = ["shown"], modal = [], open = [] }: { readonly dialogs?: readonly string[]; readonly modal?: readonly string[];
  readonly open?: readonly string[]; } = {}): string {

  const list = (ids: readonly string[]): string => (ids.length > 0) ? ids.join(",") : "-";

  return "read open=" + list(open) + " body=" + list(open) + " first=" + (open[0] ?? "-") + " matches=" + list(open) + " closest=" + list(open) + " modal=" +
    list(modal) + " fragment=- shown=" + list([ ...open, ...dialogs ]) + " dialogs=" + list(dialogs);
}

/**
 * The scenarios, which together cover every member the stand-in models: showPopover and hidePopover with their events, states and source, a refused call, an
 * auto popover's show and a manual one's, a popover leaving the page, a press on a button naming a popover and a canceled one, showModal and close, each
 * selector through every query and the style rule, and ariaNotify, which Chrome keeps no record of, by its presence alone.
 */
export const TOP_LAYER_SCENARIOS: readonly TopLayerScenario[] = [

  {

    name: "showPopover fires beforetoggle at once and toggle a task later, and every query reads the popover open and displayed",
    outcome: [ before("a", "closed", "open"), reading({ open: ["a"] }), toggled("a", "closed", "open"), reading({ open: ["a"] }) ],
    steps: [ "show a", "read", "task", "read" ]
  },
  {

    name: "hidePopover fires beforetoggle at once and toggle a task later, and every query reads the popover closed and undisplayed",
    outcome: [ before("a", "closed", "open"), toggled("a", "closed", "open"), before("a", "open", "closed"), reading(), toggled("a", "open", "closed") ],
    steps: [ "show a", "task", "hide a", "read", "task" ]
  },
  {

    name: "a show and a hide in one task make one toggle from the state before the first to the state after the last",
    outcome: [ before("a", "closed", "open"), before("a", "open", "closed"), toggled("a", "closed", "closed"), before("a", "closed", "open"),
      toggled("a", "closed", "open"), before("a", "open", "closed"), before("a", "closed", "open"), toggled("a", "open", "open"), reading({ open: ["a"] }) ],
    steps: [ "show a", "hide a", "task", "show a", "task", "hide a", "show a", "task", "read" ]
  },
  {

    name: "a show given a source names it on its beforetoggle and on its toggle",
    outcome: [ before("a", "closed", "open", "plain"), toggled("a", "closed", "open", "plain") ],
    steps: [ "show a from plain", "task" ]
  },
  {

    name: "a show of an open popover and a hide of a closed one change nothing and fire nothing",
    outcome: [ before("a", "closed", "open"), toggled("a", "closed", "open"), reading({ open: ["a"] }) ],
    steps: [ "hide a", "show a", "task", "show a", "task", "read" ]
  },
  {

    name: "a call on an element with no popover attribute throws NotSupportedError, and a show of a popover off the page throws InvalidStateError",
    outcome: [ "threw NotSupportedError", "threw NotSupportedError", "threw InvalidStateError", reading() ],
    steps: [ "show plain", "hide plain", "remove b", "show b", "read" ]
  },
  {

    name: "a canceled beforetoggle keeps a show from happening and fires no toggle",
    outcome: [ before("a", "closed", "open"), reading() ],
    steps: [ "cancel-next-show", "show a", "task", "read" ]
  },
  {

    name: "an auto popover's show hides the open auto popover, and a manual popover's show leaves it open",
    outcome: [ before("a", "closed", "open"), toggled("a", "closed", "open"), before("m", "closed", "open"), toggled("m", "closed", "open"),
      reading({ open: [ "a", "m" ] }), before("b", "closed", "open"), before("a", "open", "closed"), reading({ open: [ "b", "m" ] }), toggled("a", "open", "closed"),
      toggled("b", "closed", "open"), reading({ open: [ "b", "m" ] }) ],
    steps: [ "show a", "task", "show m", "task", "read", "show b", "read", "task", "read" ]
  },
  {

    name: "an open popover removed from the page leaves the top layer with no event",
    outcome: [ before("a", "closed", "open"), toggled("a", "closed", "open"), "check a false", reading() ],
    steps: [ "show a", "task", "remove a", "task", "check a", "read" ]
  },
  {

    difference: {

      reason: "The stand-in finds an element off the page through an observer, which runs a microtask after the removal, so a read in the same task still finds " +
        "the element's mark.",
      standIn: [ before("a", "closed", "open"), toggled("a", "closed", "open"), "check a true", "check a false" ]
    },
    name: "a popover removed from the page reads as closed at once",
    outcome: [ before("a", "closed", "open"), toggled("a", "closed", "open"), "check a false", "check a false" ],
    steps: [ "show a", "task", "remove a", "check a", "task", "check a" ]
  },
  {

    difference: {

      reason: "The stand-in sees a removal only when its observer runs, a microtask later, so a popover put back and shown in the same task is one it never saw " +
        "hidden, and the show changes nothing.",
      standIn: [ before("a", "closed", "open"), toggled("a", "closed", "open"), reading({ open: ["a"] }) ]
    },
    name: "a popover removed from the page and shown again in one task opens again with its events",
    outcome: [ before("a", "closed", "open"), toggled("a", "closed", "open"), before("a", "closed", "open"), toggled("a", "closed", "open"),
      reading({ open: ["a"] }) ],
    steps: [ "show a", "task", "remove a", "append a", "show a", "task", "read" ]
  },
  {

    name: "a press on a button naming a popover toggles it with the button as the source, and a press inside the button is a press on it",
    outcome: [ before("a", "closed", "open", "toggle-a"), toggled("a", "closed", "open", "toggle-a"), reading({ open: ["a"] }),
      before("a", "open", "closed", "toggle-a"), toggled("a", "open", "closed", "toggle-a"), reading() ],
    steps: [ "click toggle-a", "task", "read", "click inside", "task", "read" ]
  },
  {

    name: "a press on a button whose action is show only shows, and one whose action is hide only hides",
    outcome: [ before("a", "closed", "open", "show-a"), toggled("a", "closed", "open", "show-a"), before("a", "open", "closed", "hide-a"),
      toggled("a", "open", "closed", "hide-a"), reading() ],
    steps: [ "click hide-a", "task", "click show-a", "task", "click show-a", "task", "click hide-a", "task", "read" ]
  },
  {

    name: "a canceled press on a button naming a popover changes nothing",
    outcome: [reading()],
    steps: [ "click-canceled toggle-a", "task", "read" ]
  },
  {

    name: "showModal marks the dialog modal and displayed until its close",
    outcome: [ reading({ dialogs: [ "d", "shown" ], modal: ["d"] }), reading() ],
    steps: [ "modal d", "read", "close d", "read" ]
  },
  {

    name: "showModal throws InvalidStateError on a dialog open and not modal and on one off the page, and returns on one already modal",
    outcome: [ "threw InvalidStateError", "threw InvalidStateError", reading({ dialogs: [ "shown", "d" ], modal: ["d"] }) ],
    steps: [ "modal shown", "remove d", "modal d", "append d", "modal d", "modal d", "read" ]
  },
  {

    difference: {

      reason: "Safari closes the open auto popovers with no event as a modal dialog shows, where Chrome fires them (reading 26), and the stand-in takes Safari's " +
        "way, so a page that leaves a menu for the browser to close fails a row.",
      standIn: [ before("a", "closed", "open"), before("m", "closed", "open"), toggled("a", "closed", "open"), toggled("m", "closed", "open"),
        reading({ dialogs: [ "d", "shown" ], modal: ["d"], open: ["m"] }) ]
    },
    name: "showModal hides every open auto popover and leaves a manual one open",
    outcome: [ before("a", "closed", "open"), before("m", "closed", "open"), toggled("a", "closed", "open"), toggled("m", "closed", "open"),
      before("a", "open", "closed"), reading({ dialogs: [ "d", "shown" ], modal: ["d"], open: ["m"] }), toggled("a", "open", "closed") ],
    steps: [ "show a", "show m", "task", "modal d", "read", "task" ]
  },
  {

    difference: {

      reason: "happy-dom fires a dialog's close event inside close(), where the browser queues it for a later task.",
      standIn: [ "close d", "note closed" ]
    },
    name: "a dialog's close event fires a task after its close",
    outcome: [ "note closed", "close d" ],
    steps: [ "listen-close d", "modal d", "close d", "note closed", "await-close d" ]
  },
  {

    markup: "<style>#styled { display: flex; }</style><div id=\"styled\" popover><span>styled</span></div>",
    name: "a display the page gives a popover wins over the rule that hides a closed one",
    outcome: [ "display styled flex", before("styled", "closed", "open"), toggled("styled", "closed", "open"), "display styled flex" ],
    steps: [ "display styled", "show styled", "task", "display styled" ]
  },
  {

    name: "ariaNotify stands on the document and on an element and takes a priority",
    outcome: ["notify document element"],
    steps: ["notify"]
  }
];

/**
 * Plays a scenario in a page and records it: the markup written into the body, then each step in turn. The function runs in the page, in Chrome through the
 * page's evaluate and in the DOM tier through the window's own eval, so it closes over nothing and reaches its page through the page's globals.
 *
 * A step is a verb and the id of the element it names: show, hide, remove, append, click, modal, close, check, display, listen-close, await-close and note,
 * with show taking "from" and a source's id, and task, read, notify and cancel-next-show taking none. A popover's beforetoggle and toggle each record a line as
 * they reach the document, a dialog's own toggle events, which Chrome fires and the stand-in does not model, left out. A step that throws records the
 * exception's name.
 *
 * await-close waits on the close event a listen-close hears, resolving at once where the listener has already heard it. A task's wait would race the task the
 * browser queues the close event on, so a scenario reading where a close event lands waits on the event itself.
 * @param scenario - The scenario.
 * @param scenario.markup - The body's markup.
 * @param scenario.steps - The steps.
 * @returns The record.
 */
export async function runTopLayerScenario({ markup, steps }: { readonly markup: string; readonly steps: readonly string[] }): Promise<string[]> {

  const log: string[] = [];
  const nameOf = (node: unknown): string => ((node instanceof Element) && (node.id !== "")) ? node.id : "-";
  const list = (nodes: Iterable<Element>): string => {

    const names = Array.from(nodes, nameOf);

    return (names.length > 0) ? names.join(",") : "-";
  };

  document.body.innerHTML = markup;

  // Every element the markup names, kept by its id, so a step still reaches one the page has removed.
  const elements = new Map(Array.from(document.body.querySelectorAll("[id]"), (element) => [ element.id, element ]));
  const element = (id: string | undefined): HTMLElement => {

    const found = elements.get(id ?? "");

    if(!(found instanceof HTMLElement)) {

      throw new Error("The scenario names no element " + String(id) + ".");
    }

    return found;
  };

  const record = (event: Event): void => {

    const target = event.target;

    if(!(target instanceof Element) || !target.hasAttribute("popover")) {

      return;
    }

    const { newState, oldState, source } = event as ToggleEvent & { readonly source?: unknown };

    log.push(event.type + " " + target.id + " " + oldState + ">" + newState + " " + nameOf(source) + ((event instanceof ToggleEvent) ? "" : " plain"));
  };

  // The close each listen-close hears, by the dialog's id, settled by its listener's first hearing.
  const closes = new Map<string, PromiseWithResolvers<undefined>>();

  document.addEventListener("beforetoggle", record, true);
  document.addEventListener("toggle", record, true);

  for(const step of steps) {

    const [ verb, id, preposition, sourceId ] = step.split(" ");

    try {

      switch(verb) {

        case "append": {

          document.body.append(element(id));

          break;
        }

        case "await-close": {

          const heard = closes.get(String(id));

          if(!heard) {

            throw new Error("The scenario waits on a close it does not listen for.");
          }

          // eslint-disable-next-line no-await-in-loop -- The close's wait is a step of the scenario, so it waits before the next step runs.
          await heard.promise;

          break;
        }

        case "cancel-next-show": {

          document.addEventListener("beforetoggle", (event) => { event.preventDefault(); }, { capture: true, once: true });

          break;
        }

        case "check": {

          log.push("check " + String(id) + " " + String(element(id).matches(":popover-open")));

          break;
        }

        case "click": {

          element(id).click();

          break;
        }

        case "click-canceled": {

          document.addEventListener("click", (event) => { event.preventDefault(); }, { capture: true, once: true });
          element(id).click();

          break;
        }

        case "close": {

          (element(id) as HTMLDialogElement).close();

          break;
        }

        case "display": {

          log.push("display " + String(id) + " " + getComputedStyle(element(id)).display);

          break;
        }

        case "hide": {

          element(id).hidePopover();

          break;
        }

        case "listen-close": {

          const heard = Promise.withResolvers<undefined>();

          closes.set(String(id), heard);
          element(id).addEventListener("close", () => {

            log.push("close " + String(id));
            heard.resolve(undefined);
          });

          break;
        }

        case "modal": {

          (element(id) as HTMLDialogElement).showModal();

          break;
        }

        case "note": {

          log.push("note " + String(id));

          break;
        }

        case "notify": {

          // Neither the platform's types nor happy-dom's name ariaNotify, so the step reads it through a view of its own.
          const notifiable = (target: unknown): target is { ariaNotify: (message: string, options?: { readonly priority: string }) => void } => {

            return typeof (target as { readonly ariaNotify?: unknown }).ariaNotify === "function";
          };

          if(notifiable(document) && notifiable(document.body)) {

            document.ariaNotify("The scenario's words.", { priority: "high" });
            document.body.ariaNotify("The scenario's words.");
            log.push("notify document element");

            break;
          }

          log.push("notify missing");

          break;
        }

        case "read": {

          const popovers = Array.from(document.querySelectorAll("[popover]"));
          const dialogs = Array.from(document.querySelectorAll("dialog"));
          const fragment = document.createDocumentFragment();

          fragment.append(document.createElement("div"));

          log.push("read open=" + list(document.querySelectorAll(":popover-open")) + " body=" + list(document.body.querySelectorAll(":popover-open")) +
            " first=" + nameOf(document.querySelector(":popover-open")) + " matches=" + list(popovers.filter((popover) => popover.matches(":popover-open"))) +
            " closest=" + list(popovers.flatMap((popover) => popover.firstElementChild?.closest(":popover-open") ?? [])) + " modal=" +
            list(document.querySelectorAll(":modal")) + " fragment=" + nameOf(fragment.querySelector(":popover-open, :modal")) + " shown=" +
            list([ ...popovers, ...dialogs ].filter((shown) => getComputedStyle(shown).display !== "none")) + " dialogs=" +
            list(dialogs.filter((dialog) => dialog.open)));

          break;
        }

        case "remove": {

          element(id).remove();

          break;
        }

        case "show": {

          // The platform's types name no options for showPopover, which takes the change's source.
          (element(id) as HTMLElement & { showPopover: (options?: { readonly source: HTMLElement }) => void })
            .showPopover(...((preposition === "from") ? [{ source: element(sourceId) }] : []));

          break;
        }

        case "task": {

          const { promise, resolve } = Promise.withResolvers<undefined>();

          setTimeout(resolve, 0);

          // eslint-disable-next-line no-await-in-loop -- A task's wait is a step of the scenario, so each waits before the next step runs.
          await promise;

          break;
        }

        default: {

          throw new Error("The scenario's step " + step + " names no verb the runner knows.");
        }
      }
    } catch(error) {

      log.push("threw " + (((error instanceof Error) || (error instanceof DOMException)) ? error.name : "something"));
    }
  }

  return log;
}
