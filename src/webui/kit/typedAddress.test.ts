/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * typedAddress.test.ts: Unit tests for the scheme a typed address is read with, which the channel suggestions and the profile test read. The rule runs in Node as
 * it runs in the browser, since it reads nothing but the shared reading of the scheme an address names.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { withScheme } from "./typedAddress.ts";

describe("withScheme", () => {

  /* A typed address keeps a scheme it names, whatever the scheme and its case, so the server refuses one other than the web's with its own sentence, and gains
   * https otherwise, so a bare host, a scheme behind a leading space and a scheme deep in the query all read as https addresses. A scheme is named only where ://
   * follows it, so a host with a port and a mailto: address read as https addresses too. An empty address stays empty, so a blank field parses as nothing.
   */
  test("keeps an address naming a scheme in any case, leaves an empty address empty and gives any other https", () => {

    const cases: readonly (readonly [ string, string ])[] = [

      [ "", "" ],
      [ "hulu.com/live", "https://hulu.com/live" ],
      [ "Https://www.hulu.com/live", "Https://www.hulu.com/live" ],
      [ "HTTP://NBC.com", "HTTP://NBC.com" ],
      [ "http://x.com", "http://x.com" ],
      [ "ftp://x", "ftp://x" ],
      [ "file:///etc/hosts", "file:///etc/hosts" ],
      [ " https://x.com", "https:// https://x.com" ],
      [ "x.com/?u=a://b", "https://x.com/?u=a://b" ],
      [ "example.com:8080/path", "https://example.com:8080/path" ],
      [ "localhost:8080/x", "https://localhost:8080/x" ],
      [ "mailto:a@example.com", "https://mailto:a@example.com" ]
    ];

    for(const [ address, read ] of cases) {

      assert.equal(withScheme(address), read, JSON.stringify(address) + " reads as " + JSON.stringify(read));
    }
  });
});
