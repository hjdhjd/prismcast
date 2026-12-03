/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * safeUrl.test.ts: Unit tests for the page's check of a URL's scheme, which gates every URL the page writes into an attribute that loads or follows it. The suite
 * holds the scheme allowlist (http, https and relative URLs pass, everything else collapses to the empty string) and the defenses the platform's URL parser gives
 * against a hidden scheme (mixed case, an embedded tab or newline, leading whitespace). The check runs in Node as it runs in the browser, since it reads nothing but
 * the platform's URL parser. Beside it, the suite holds the scheme a typed address is read with, which the channel suggestions and the profile test read.
 */
import { describe, test } from "node:test";
import { safeUrl, withScheme } from "./safeUrl.ts";
import assert from "node:assert/strict";

describe("safeUrl", () => {

  test("passes through http, https, relative, and protocol-relative URLs unchanged", () => {

    /* These are the legitimate shapes a logo or icon URL takes: an absolute http(s) URL from operator config or the Channels DVR logo API, a relative path, or a
     * protocol-relative reference. None carries a dangerous scheme, so each returns verbatim (the caller still HTML-escapes it for the attribute).
     */
    assert.equal(safeUrl("https://logo.example/x.png"), "https://logo.example/x.png");
    assert.equal(safeUrl("http://logo.example/x.png"), "http://logo.example/x.png");
    assert.equal(safeUrl("/assets/logo.png"), "/assets/logo.png");
    assert.equal(safeUrl("logo.png"), "logo.png");
    assert.equal(safeUrl("//cdn.example/x.png"), "//cdn.example/x.png");
    assert.equal(safeUrl(""), "");
  });

  test("collapses dangerous schemes to the empty string so the attribute renders inert", () => {

    /* The vectors that matter when a URL lands in an attribute: javascript: (script execution in href/some src contexts), data: (inline document/script payloads),
     * vbscript:/file:/blob: (legacy and local-resource schemes). Each must return "" so the rendered src/href is empty and loads nothing.
     */
    assert.equal(safeUrl("javascript:alert(1)"), "");
    assert.equal(safeUrl("data:text/html,<script>alert(1)</script>"), "");
    assert.equal(safeUrl("vbscript:msgbox(1)"), "");
    assert.equal(safeUrl("file:///etc/passwd"), "");
  });

  test("defeats scheme-obfuscation tricks via the platform URL parser", () => {

    /* A hand-rolled scheme regex is fragile against the normalizations the WHATWG URL parser performs: the scheme is case-insensitive, leading whitespace and
     * control characters are stripped, and tabs/newlines embedded anywhere in the URL are removed before parsing. All of these resolve to the javascript: scheme
     * and must be rejected. This is the reason safeUrl delegates to the platform's URL parser rather than matching a prefix.
     */
    assert.equal(safeUrl("JaVaScRiPt:alert(1)"), "");
    assert.equal(safeUrl("  javascript:alert(1)"), "");
    assert.equal(safeUrl("java\tscript:alert(1)"), "");
    assert.equal(safeUrl("java\nscript:alert(1)"), "");
  });
});

describe("withScheme", () => {

  /* A typed address keeps a scheme it names, whatever the scheme and its case, so the server refuses one other than the web's with its own sentence, and gains
   * https otherwise, so a bare host, a scheme behind a leading space and a scheme deep in the query all read as https addresses. An empty address stays empty,
   * so a blank field parses as nothing.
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
      [ "x.com/?u=a://b", "https://x.com/?u=a://b" ]
    ];

    for(const [ address, read ] of cases) {

      assert.equal(withScheme(address), read, JSON.stringify(address) + " reads as " + JSON.stringify(read));
    }
  });
});
