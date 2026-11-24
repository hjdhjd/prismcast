/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dom.ts: The page's typed reads of what the server always renders: an element on the page by its selector or its id, or inside an element it drew, the element a
 * control stands in, and an element's attribute.
 */

/* Each read here throws by name when what it reads is absent, because the server renders it every time, so its absence is a fault in the page the server built
 * rather than a case a caller goes on through. A read of something the page may lack keeps its own branch for the absent case, outside these readers.
 */

/**
 * Reads an element the server always renders inside another, as a ranked row's number is inside its row.
 * @param parent - The node it stands in, the document for an element anywhere on the page.
 * @param selector - The element's selector.
 * @param type - The element's class.
 * @returns The element.
 * @throws An Error naming the selector when the parent holds no such element.
 */
export function elementIn<T extends Element>(parent: ParentNode, selector: string, type: new () => T): T {

  const element = parent.querySelector(selector);

  if(!(element instanceof type)) {

    throw new Error("The page holds no " + selector + " element where it reads one.");
  }

  return element;
}

/**
 * Reads an element the server always renders on the page.
 * @param selector - The element's selector.
 * @param type - The element's class.
 * @returns The element.
 * @throws An Error naming the selector when the page holds no such element.
 */
export function pageElement<T extends Element>(selector: string, type: new () => T): T {

  return elementIn(document, selector, type);
}

/**
 * Reads an element the server always renders on the page by its id, which a selector cannot carry whole when the id holds a character a selector reads as syntax,
 * as a source key's + and : are.
 * @param id - The element's id.
 * @param type - The element's class.
 * @returns The element.
 * @throws An Error naming the id when the page holds no such element.
 */
export function elementById<T extends Element>(id: string, type: new () => T): T {

  const element = document.getElementById(id);

  if(!(element instanceof type)) {

    throw new Error("The page holds no #" + id + " element where it reads one.");
  }

  return element;
}

/**
 * Reads the element the server always renders around another, as a service's box stands in its row.
 * @param element - The element inside it.
 * @param selector - The surrounding element's selector, the element itself counting as it does for closest.
 * @param type - The surrounding element's class.
 * @returns The surrounding element.
 * @throws An Error naming the selector when no element around it matches.
 */
export function ancestorOf<T extends Element>(element: Element, selector: string, type: new () => T): T {

  const ancestor = element.closest(selector);

  if(!(ancestor instanceof type)) {

    throw new Error("The page holds no " + selector + " element around the element it reads.");
  }

  return ancestor;
}

/**
 * Reads an attribute the server always renders on an element.
 * @param element - The element.
 * @param name - The attribute's name.
 * @returns The attribute's value.
 * @throws An Error naming the attribute when the element carries none.
 */
export function attributeOf(element: Element, name: string): string {

  const value = element.getAttribute(name);

  if(value === null) {

    throw new Error("The page holds an element with no " + name + " attribute where it reads one.");
  }

  return value;
}
