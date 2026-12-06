/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * domain.shared.test.ts: Unit tests for the concise domain rule in domain.shared.ts, which the server's lookups, labels and health records and the page's status
 * display and add form read: an address's last two hostname portions, an IP-literal host whole, and the address as given when it does not parse. The status
 * display's site label is the rule's answer, so its rows sit here beside the server's, and the dotted-quad rows hold the test to an address's canonical form.
 */

import { describe, test } from "node:test";
import { domainOfHostname, extractDomain } from "./domain.shared.ts";
import assert from "node:assert/strict";

describe("extractDomain", () => {

  test("returns the last two hostname segments for a multi-part hostname", () => {

    assert.equal(extractDomain("https://watch.foodnetwork.com/live"), "foodnetwork.com");
    assert.equal(extractDomain("https://www.hulu.com/dashboard"), "hulu.com");
  });

  test("returns the hostname unchanged when it has exactly two parts", () => {

    assert.equal(extractDomain("https://hulu.com/live"), "hulu.com");
  });

  test("returns the hostname unchanged for a single-part hostname like localhost", () => {

    assert.equal(extractDomain("http://localhost:5589"), "localhost");
  });

  test("returns the original URL when parsing fails", () => {

    // Boundary: malformed URL falls into the catch and returns the input verbatim.
    assert.equal(extractDomain("not a url"), "not a url");
  });

  test("returns the original URL for an empty string (also unparseable)", () => {

    assert.equal(extractDomain(""), "");
  });

  test("strips arbitrarily deep subdomains down to the last two segments", () => {

    assert.equal(extractDomain("https://a.b.c.d.example.com/path"), "example.com", "deep subdomains collapse to last two");
  });

  test("returns an IPv4 host whole, port and path notwithstanding", () => {

    /* Detector: without the IP-literal check the last-two-parts rule renders "10.0.1.50" as "1.50", which names nothing. The URL carries a port and a path because
     * URL.hostname strips both, and this row is what proves the check reads the bare hostname rather than the authority.
     */
    assert.equal(extractDomain("http://10.0.1.50:5589/hls/nbc/stream.m3u8"), "10.0.1.50");
    assert.equal(extractDomain("http://192.168.1.1/"), "192.168.1.1", "a four-part private address is not shortened either");
  });

  test("returns a bracketed IPv6 host whole", () => {

    // Parity: URL.hostname returns an IPv6 literal bracketed and with no dots, so the part-count rule already returned it unchanged. This row asserts the
    // IP-literal check did not disturb that.
    assert.equal(extractDomain("http://[2001:db8::1]:5589/hls/nbc/stream.m3u8"), "[2001:db8::1]");
  });
});

describe("domainOfHostname", () => {

  /* A caller that has parsed an address reads its domain from the hostname, so each case hands the rule a hostname as URL.hostname reads one and holds its answer
   * to the domain written out: a deep host its last two portions, a host of two portions or one as it stands, and an IP literal whole, the dotted-quad form and
   * the bracketed IPv6 form alike.
   */
  test("answers a hostname's last two portions, a host of two portions or fewer as it stands, and an IP literal whole", () => {

    const cases: readonly (readonly [ string, string ])[] = [

      [ "watch.foodnetwork.com", "foodnetwork.com" ],
      [ "a.b.c.d.example.com", "example.com" ],
      [ "hulu.com", "hulu.com" ],
      [ "localhost", "localhost" ],
      [ "10.0.1.50", "10.0.1.50" ],
      [ "192.168.1.1", "192.168.1.1" ],
      [ "[2001:db8::1]", "[2001:db8::1]" ]
    ];

    for(const [ hostname, domain ] of cases) {

      assert.equal(domainOfHostname(hostname), domain, hostname + " answers " + domain);
    }
  });
});

describe("extractDomain, as the status display labels a stream's site", () => {

  test("returns the last two hostname parts for multi-segment hostnames", () => {

    /* The display label collapses watch.example.com to example.com so the popover stays scannable. We assert the multi-segment, two-segment, and 5+-segment cases
     * so a regression that switched the slice direction (which would render 'watch.example' for watch.example.com) surfaces here.
     */
    assert.equal(extractDomain("https://watch.example.com/path"), "example.com");
    assert.equal(extractDomain("https://example.com/path"), "example.com", "two-segment hostname returns as-is");
    assert.equal(extractDomain("https://a.b.c.d.e.com/path"), "e.com", "5+ segments take the last two");
  });

  test("returns the original URL string when URL.parse cannot parse it", () => {

    /* The guard for unparseable URLs returns the input verbatim. Asserting this branch ensures we don't crash on malformed strings the server might emit during
     * identification races.
     */
    assert.equal(extractDomain("not a url at all"), "not a url at all");
  });

  test("handles localhost as a single-segment hostname (no slice past start)", () => {

    /* Localhost has only one hostname segment, so the part count leaves it as it stands and it renders as the literal 'localhost'. Asserting this case ensures
     * local-development URLs don't render as 'localhost.localhost' or similar nonsense.
     */
    assert.equal(extractDomain("http://localhost:5589/stream"), "localhost");
  });

  test("returns an IPv4 host whole, so a stream tuned by address is labeled with its whole address", () => {

    /* Detector for the dotted-quad check: without it the last-two-parts rule renders "10.0.1.50" as "1.50" in the popover, which names nothing. The bracketed IPv6
     * row is parity - URL.hostname yields it with no dots, so the part-count branch already returns it whole.
     */
    assert.equal(extractDomain("http://10.0.1.50:5589/hls/nbc/stream.m3u8"), "10.0.1.50");
    assert.equal(extractDomain("http://192.168.1.1/"), "192.168.1.1", "a four-part private address is not shortened either");
    assert.equal(extractDomain("http://[2001:db8::1]:5589/stream"), "[2001:db8::1]", "a bracketed IPv6 literal stays whole");
  });
});

describe("the dotted-quad test", () => {

  /* A dotted quad names an address only in its canonical form, each of its four octets 0 to 255 with no leading zero, which is the form the URL parser gives a
   * special scheme's host. A non-special scheme's address keeps its host as written, so "rtsp://999.1.1.1/" reads the hostname "999.1.1.1", which names no
   * address and is shortened as any other hostname is. The answers are keys the server files health records under, so a looser test that kept such a host whole
   * would file a source's record under another key.
   */
  test("a host with an octet past 255 or a leading zero is shortened, and a canonical dotted quad and a bracketed IPv6 literal stay whole", () => {

    const hostnames: readonly (readonly [ string, string ])[] = [

      [ "010.1.1.1", "1.1" ],
      [ "999.1.1.1", "1.1" ],
      [ "10.0.1.50", "10.0.1.50" ],
      [ "[2001:db8::1]", "[2001:db8::1]" ]
    ];
    const addresses: readonly (readonly [ string, string ])[] = [

      [ "rtsp://999.1.1.1/", "1.1" ],
      [ "foo://010.1.1.1/", "1.1" ]
    ];

    for(const [ hostname, domain ] of hostnames) {

      assert.equal(domainOfHostname(hostname), domain, hostname + " answers " + domain);
    }

    for(const [ address, domain ] of addresses) {

      assert.equal(extractDomain(address), domain, address + " answers " + domain);
    }
  });
});
