/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * webUrl.shared.test.ts: Unit tests for the check of a URL's scheme, which gates every URL the server's channel rows and the page's renderers write into an
 * attribute that loads or follows it. The suite holds the scheme allowlist (http, https and relative URLs pass, everything else collapses to the empty string)
 * and the defenses the platform's URL parser gives against a hidden scheme (mixed case, an embedded tab or newline, leading whitespace). The check runs in Node
 * as it runs in the browser, since it reads nothing but the platform's URL parser.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { safeUrl } from "./webUrl.shared.ts";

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
