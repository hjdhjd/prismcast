/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * savedLogin.ts: The automatic login's ask of Chrome for the login it saved for a page.
 */

import type { Nullable } from "../../../types/index.ts";
import type { Page } from "puppeteer-core";

/* This module asks Chrome for the login it saved for a page and puts that login in the page's login fields. The automatic login calls it on a login page whose
 * fields Chrome did not fill on its own: it hands over the attempt's page and the tag selector of each login field its page read found there, and it reads one
 * answer back.
 *
 * The ask. The page asks through the Credential Management API, navigator.credentials.get for a password credential with silent mediation, which Chrome answers
 * with no person present and no input on the page, where Chrome's saved-login dropdown takes a real click and keys on the field. Chrome resolves the ask with the
 * login it saved for the page's origin, or with null when it holds no login it will hand over without a person picking one in its account chooser. The login goes
 * into the fields inside the page as well, so the username and password never leave the page and only the answer crosses back to PrismCast.
 *
 * The inputs. The page is the attempt's own background page, open on the login page the read was taken on. The fields name, for the username field and for the
 * password field, the selector of the tag the page read set on that field, which matches that field alone in the document or the open shadow root holding it,
 * or null when the read found no such field on the page. The signal is the attempt's combined deadline-and-shutdown signal, for any wait the ask makes of its own.
 *
 * The answers, and what each means to the automatic login. "filled": the fields it was handed hold the saved login once it answers, so the attempt takes its
 * one click on the page's submit control. "noSavedLogin": Chrome holds no saved login for the page that it hands over without a person. "unavailable": PrismCast
 * cannot ask Chrome. "noSavedLogin" and "unavailable" each stop the attempt as one that needs a person, with no submit. The automatic login awaits the answer under
 * the attempt's deadline and its stop, so an answer that never comes ends the attempt there, and a rejection ends the attempt as any rejection on its page does,
 * the rejection of a page that no longer holds a field its read tagged among them.
 */

/**
 * What an ask of Chrome for a page's saved login answers. "filled": the fields the ask was handed hold the saved login once it answers, and the automatic login
 * takes its one submit click. "noSavedLogin": Chrome holds no saved login for the page that it hands over without a person, and the automatic login stops as
 * needing a person. "unavailable": PrismCast cannot ask Chrome, and the automatic login stops the same way.
 */
export type SavedLoginAnswer = "filled" | "noSavedLogin" | "unavailable";

/**
 * The login fields an ask is handed, each by the tag selector the automatic login's page read set on it.
 */
export interface SavedLoginFields {

  // The tag selector of the password field the page read found, or null when it found none.
  readonly password: Nullable<string>;

  // The tag selector of the username field the page read found, or null when it found none.
  readonly username: Nullable<string>;
}

/* The ask as it runs inside the page. Puppeteer sends this function's source text to the page, so it reaches nothing outside its own body, declares every helper
 * it uses within it, and walks the roots itself as the page read and the pointer click's piercing twins each do. It finds the fields it was handed before it asks,
 * so a page that has dropped a tagged field rejects before Chrome hands over a login with nowhere to go.
 */
async function askAndFill(fields: SavedLoginFields): Promise<SavedLoginAnswer> {

  // The walk visits each root it appends, so every open shadow root at any depth joins the list after the root that hosts it.
  const roots: (Document | ShadowRoot)[] = [document];

  for(const root of roots) {

    for(const element of Array.from(root.querySelectorAll("*"))) {

      if(element.shadowRoot) {

        roots.push(element.shadowRoot);
      }
    }
  }

  // A tag selector matches its field in the document or in the open shadow root holding it, so each field is the first match across the roots.
  const find = (selector: string): HTMLInputElement => {

    const input = roots.map((root) => root.querySelector<HTMLInputElement>(selector)).find((match) => match !== null);

    if(!input) {

      throw new Error("A login field the page read tagged is no longer on the page.");
    }

    return input;
  };

  // The login goes in through HTMLInputElement's own value setter rather than the field's value property, because a framework-controlled field such as React's
  // wraps that property to record each value set through it and ignores an input event carrying a value it has recorded. The events are the ones typing raises,
  // the input event composed as the native one is, so a listener outside the shadow root holding the field still hears it.
  const fill = (input: Nullable<HTMLInputElement>, value: unknown): void => {

    if(!input) {

      return;
    }

    input.focus();
    Reflect.set(HTMLInputElement.prototype, "value", value, input);
    input.dispatchEvent(new Event("input", { bubbles: true, composed: true }));
    input.dispatchEvent(new Event("change", { bubbles: true }));
  };

  const username = (fields.username === null) ? null : find(fields.username);
  const password = (fields.password === null) ? null : find(fields.password);

  // Chrome's password credentials extend the request with a password member the DOM library leaves undeclared, because Chrome alone ships them.
  const request: CredentialRequestOptions & { readonly password: boolean } = { mediation: "silent", password: true };
  let credential: Nullable<Credential>;

  // A page Chrome will not answer is one PrismCast cannot ask Chrome from: an insecure page has no navigator.credentials, and Chrome rejects an ask it will not
  // serve, such as one made while an earlier ask on the page is still pending.
  try {

    credential = await navigator.credentials.get(request);
  } catch {

    return "unavailable";
  }

  // A request for password credentials alone resolves with one or with null, so a credential without a password is never Chrome's answer and the check only
  // narrows the type.
  if((credential === null) || !("password" in credential)) {

    return "noSavedLogin";
  }

  fill(username, credential.id);
  fill(password, credential.password);

  return "filled";
}

/**
 * Asks Chrome for the login it saved for a page and puts it in the page's login fields, answering how the ask went by the contract this module's comment states.
 * @param page - The attempt's page, open on the login page.
 * @param fields - The tag selectors of the login fields the page read found.
 * @param _signal - The attempt's combined deadline-and-shutdown signal. The ask makes no wait it can pass the signal to: its one await is the page's answer, and
 *   Puppeteer's evaluate takes no signal.
 * @returns The ask's answer.
 */
export async function askChromeForSavedLogin(page: Page, fields: SavedLoginFields, _signal: AbortSignal): Promise<SavedLoginAnswer> {

  return page.evaluate(askAndFill, fields);
}
