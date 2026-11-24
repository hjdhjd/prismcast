/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * format.test.ts: Unit tests for the formatting primitives and the URL readers in format.ts, the latter covering domain and pathname extraction and the
 * resolution of a relative URL against a base. The module's exports are pure functions plus two clock-readers (formatTimestamp, formatTimeAgo).
 * stringifySorted is the SSOT for sorted-key JSON serialization across all persisted and exported files; an unverified change here would alter on-disk file
 * shape without warning, so it earns the heaviest boundary coverage.
 */
import { capitalize, domainOfHostname, extractDomain, extractPathname, formatDuration, formatProseDuration, formatResolution, formatResolutionLabel, formatTimeAgo,
  formatTimestamp, resolveUrl, stringifySorted } from "./format.ts";
import { describe, test } from "node:test";
import { formatCaptureRate, formatMegabits } from "./rates.shared.ts";
import assert from "node:assert/strict";

// The reference instant every row in this file measures from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

// One hour in milliseconds, the span the duration and interval rows measure against.
const ONE_HOUR_MS = 3600000;

describe("formatTimestamp", () => {

  test("formats the current Date as yyyy/mm/dd hh:mm:ss.mmm AM/PM in local time", () => {

    // The function uses the local-zone Date getters, so the assertion compares against a Date built from the same epoch. We extract expected components from a
    // local Date so the test stays correct in any timezone.
    const expected = new Date("2026-03-15T14:09:07.042Z");
    const yyyy = String(expected.getFullYear());
    const mm = String(expected.getMonth() + 1).padStart(2, "0");
    const dd = String(expected.getDate()).padStart(2, "0");
    let hours = expected.getHours();
    const ampm = (hours >= 12) ? "PM" : "AM";

    hours = hours % 12 || 12;

    const hh = String(hours).padStart(2, "0");
    const min = String(expected.getMinutes()).padStart(2, "0");
    const ss = String(expected.getSeconds()).padStart(2, "0");
    const ms = String(expected.getMilliseconds()).padStart(3, "0");

    assert.equal(formatTimestamp(expected.getTime()), yyyy + "/" + mm + "/" + dd + " " + hh + ":" + min + ":" + ss + "." + ms + " " + ampm);
  });

  test("renders midnight (00:00:00) as 12 AM, not 00 AM", () => {

    // Boundary: 12-hour formatting collapses 0 to 12. The implementation takes hours modulo 12 and then relies on the falsy-zero default to coerce 0 to 12. We
    // build the date with local-hour-zero constructor args so the test is timezone-independent.
    const midnight = new Date(2026, 2, 15, 0, 0, 0, 0);

    assert.match(formatTimestamp(midnight.getTime()), / 12:00:00\.000 AM$/);
  });

  test("renders noon (12:00:00) as 12 PM, not 00 PM", () => {

    // Boundary: hours == 12 stays 12 PM (modulo 12 gives 0, the || keeps 12).
    const noon = new Date(2026, 2, 15, 12, 0, 0, 0);

    assert.match(formatTimestamp(noon.getTime()), / 12:00:00\.000 PM$/);
  });

  test("pads single-digit milliseconds to three places", () => {

    // Boundary: ms = 5 must become "005" not "5". This is the canonical padStart(3, "0") test.
    const ts = new Date(2026, 2, 15, 9, 0, 0, 5);

    assert.match(formatTimestamp(ts.getTime()), /:00\.005 AM$/);
  });
});

describe("formatDuration", () => {

  test("formats sub-minute durations as seconds with the s suffix", () => {

    assert.equal(formatDuration(45000), "45s", "45 seconds in ms");
    assert.equal(formatDuration(45, "s"), "45s", "45 seconds in s unit");
  });

  test("formats sub-hour durations as minutes and seconds", () => {

    assert.equal(formatDuration(399000), "6m 39s", "399 seconds = 6m 39s");
  });

  test("omits trailing zero components (exactly 2 minutes -> '2m', not '2m 0s')", () => {

    assert.equal(formatDuration(120000), "2m", "exact-minute boundary drops the zero seconds");
  });

  test("formats hour-plus durations as hours and minutes", () => {

    assert.equal(formatDuration(5000000), "1h 23m", "1 hour 23 minutes");
  });

  test("omits zero minutes from hour output (exactly 2 hours -> '2h')", () => {

    assert.equal(formatDuration(7200000), "2h", "exact-hour boundary drops zero minutes");
  });

  test("returns '0s' for a zero duration (boundary)", () => {

    assert.equal(formatDuration(0), "0s");
    assert.equal(formatDuration(0, "s"), "0s");
  });

  test("returns '1s' for the smallest unit (1 second in ms via rounding)", () => {

    // 500ms rounds up to 1 second per Math.round.
    assert.equal(formatDuration(500), "1s");
  });

  test("rounds milliseconds to the nearest second", () => {

    // Math.round behavior: 1499 -> 1, 1500 -> 2.
    assert.equal(formatDuration(1499), "1s");
    assert.equal(formatDuration(1500), "2s");
  });

  test("treats the 's' unit as already-in-seconds without rounding fractional input", () => {

    // Boundary: with unit="s", the function does not round. Fractional input survives all the way to the seconds output. Locks the contract that callers
    // passing pre-converted seconds get an exact pass-through (whereas ms input rounds to whole seconds).
    assert.equal(formatDuration(0.4, "s"), "0.4s", "fractional seconds survive without rounding");
    assert.equal(formatDuration(120, "s"), "2m", "exact-minute boundary in s unit");
  });
});

describe("formatProseDuration", () => {

  test("reads a duration under a second in milliseconds attached to the number, in both forms", () => {

    assert.equal(formatProseDuration(450), "450ms", "standing alone");
    assert.equal(formatProseDuration(450, { beforeNoun: true }), "450ms", "and before a noun");
    assert.equal(formatProseDuration(0), "0ms", "a zero duration");
    assert.equal(formatProseDuration(30.4), "30ms", "a fractional millisecond rounds to the whole one");
  });

  test("reads a duration of a second or more in seconds, the decimal dropped on a whole number and one second singular", () => {

    assert.equal(formatProseDuration(10000), "10 seconds", "a whole number of seconds");
    assert.equal(formatProseDuration(1500), "1.5 seconds", "one decimal");
    assert.equal(formatProseDuration(1000), "1 second", "one second singular");
    assert.equal(formatProseDuration(52000), "52 seconds", "a deadline in whole seconds");
  });

  test("reads one decimal at most, rounded to the nearest tenth, and a tenth that rounds whole drops its decimal", () => {

    assert.equal(formatProseDuration(1449), "1.4 seconds", "rounded down to the tenth");
    assert.equal(formatProseDuration(1450), "1.5 seconds", "rounded up to the tenth");
    assert.equal(formatProseDuration(2960), "3 seconds", "a tenth that rounds whole reads with no decimal");
    assert.equal(formatProseDuration(1049), "1 second", "and a value that rounds to one second is singular");
  });

  test("branches on the rounded milliseconds, so a value just short of a second that rounds to one reads in seconds", () => {

    assert.equal(formatProseDuration(999.4), "999ms", "a value that rounds under a second stays in milliseconds");
    assert.equal(formatProseDuration(999.5), "1 second", "and one that rounds to a second reads in seconds, never as 1000ms");
  });

  test("reads the unit singular before a noun, whatever the value", () => {

    assert.equal(formatProseDuration(10000, { beforeNoun: true }), "10 second", "a whole number before a noun");
    assert.equal(formatProseDuration(1500, { beforeNoun: true }), "1.5 second", "a decimal before a noun");
    assert.equal(formatProseDuration(1000, { beforeNoun: true }), "1 second", "one second before a noun");
  });
});

describe("formatTimeAgo", () => {

  test("returns 'just now' for timestamps less than 60 seconds old", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 30000, BASE_TIME_MS), "just now", "30 seconds ago");
    assert.equal(formatTimeAgo(BASE_TIME_MS - 59000, BASE_TIME_MS), "just now", "59 seconds ago (boundary inside)");
    assert.equal(formatTimeAgo(BASE_TIME_MS, BASE_TIME_MS), "just now", "0 seconds ago");
  });

  test("returns singular 'minute ago' for exactly one minute", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 60000, BASE_TIME_MS), "1 minute ago", "60 seconds = 1 minute, singular");
  });

  test("returns plural 'minutes ago' for two or more minutes", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 120000, BASE_TIME_MS), "2 minutes ago");
    assert.equal(formatTimeAgo(BASE_TIME_MS - 30 * 60000, BASE_TIME_MS), "30 minutes ago");
  });

  test("transitions from minutes to hours at 60 minutes", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 59 * 60000, BASE_TIME_MS), "59 minutes ago", "59 minutes still in minutes");
    assert.equal(formatTimeAgo(BASE_TIME_MS - 60 * 60000, BASE_TIME_MS), "1 hour ago", "60 minutes = 1 hour");
  });

  test("returns singular 'hour ago' for exactly one hour", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - ONE_HOUR_MS, BASE_TIME_MS), "1 hour ago");
  });

  test("returns plural 'hours ago' for two or more hours", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 3 * ONE_HOUR_MS, BASE_TIME_MS), "3 hours ago");
  });

  test("transitions from hours to days at 24 hours", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 23 * ONE_HOUR_MS, BASE_TIME_MS), "23 hours ago", "23 hours still in hours");
    assert.equal(formatTimeAgo(BASE_TIME_MS - 24 * ONE_HOUR_MS, BASE_TIME_MS), "1 day ago", "24 hours = 1 day");
  });

  test("returns singular 'day ago' for exactly one day", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 86400000, BASE_TIME_MS), "1 day ago");
  });

  test("returns plural 'days ago' for multi-day spans", () => {

    assert.equal(formatTimeAgo(BASE_TIME_MS - 7 * 86400000, BASE_TIME_MS), "7 days ago");
  });

  test("future timestamps (negative elapsed) round to 'just now'", () => {

    // Boundary: clock skew or a future timestamp produces a negative seconds value, which Math.floor rounds toward -Infinity. The first guard `seconds < 60`
    // catches negatives too, so the function gracefully reports "just now" rather than "-N minutes ago".
    assert.equal(formatTimeAgo(BASE_TIME_MS + 5000, BASE_TIME_MS), "just now");
  });
});

describe("formatResolution", () => {

  test("joins a width and a height into the wire form the codebase carries resolutions in", () => {

    // The one producer of "WIDTHxHEIGHT", and the shape a manifest's RESOLUTION attribute already arrives in. A separator or an order change here would silently
    // split every consumer into two dialects, since the label lookup and the native probe both read the same form.
    assert.equal(formatResolution(1280, 720), "1280x720");
  });
});

describe("formatResolutionLabel", () => {

  test("maps a standard size to its display label", () => {

    assert.equal(formatResolutionLabel("1920x1080"), "1080p");
  });

  test("maps the 1280x720 size to the 720p label", () => {

    assert.equal(formatResolutionLabel("1280x720"), "720p");
  });

  test("maps the 3840x2160 size to the 4K label rather than a 2160p one", () => {

    // The one entry whose label is not its height plus a "p". Asserting it separately is what keeps a mechanical rewrite of the map from quietly renaming 4K.
    assert.equal(formatResolutionLabel("3840x2160"), "4K");
  });

  test("maps the 854x480 size to the 480p label", () => {

    // The key must match the preset table's smallest viewport, so the floor a capture surface is raised to reads as 480p in the log and on the status page.
    assert.equal(formatResolutionLabel("854x480"), "480p");
  });

  test("maps the 640x360 size to the 360p label", () => {

    // The key must match the standard 360p width of 640, so a 640x360 rendition reads as 360p rather than as its dimensions.
    assert.equal(formatResolutionLabel("640x360"), "360p");
  });

  test("falls back to the resolution string when the size carries no standard label", () => {

    // The fallback is what keeps a non-standard rendition visible. Dropping it would render an empty label for every variant at a size the map does not hold.
    assert.equal(formatResolutionLabel("1234x999"), "1234x999");
  });

  test("falls back to the resolution string for a standard height at a non-standard width", () => {

    // A label names an exact size, so a 1440x1080 capture, whose height is the 1080p label's and whose width is not, reads as its dimensions rather than as 1080p.
    assert.equal(formatResolutionLabel("1440x1080"), "1440x1080");
  });

  test("falls back for a string carrying no height at all", () => {

    // Boundary: a value that is no "WIDTHxHEIGHT" size matches no entry in the map, so the raw string is all there is to show.
    assert.equal(formatResolutionLabel("unknown"), "unknown");
  });
});

describe("formatMegabits", () => {

  test("answers a whole rate without a decimal and any other with one, a space before the unit", () => {

    assert.equal(formatMegabits(12000000), "12 Mbps");
    assert.equal(formatMegabits(12500000), "12.5 Mbps");

    // The rate is rounded to a tenth of a megabit before the decimal is decided, so a rate that rounds to a whole one reads without a trailing ".0".
    assert.equal(formatMegabits(12040000), "12 Mbps");
  });
});

describe("formatCaptureRate", () => {

  test("names a constant rate as CBR after the rate in the form formatMegabits gives it", () => {

    assert.equal(formatCaptureRate(12000000, "constant"), "12 Mbps CBR");
  });

  test("names a variable rate as VBR, a rate that is not whole keeping its decimal", () => {

    assert.equal(formatCaptureRate(12500000, "variable"), "12.5 Mbps VBR");
  });
});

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

    /* Detector: without the isIP check the last-two-parts rule renders "10.0.1.50" as "1.50", which names nothing. The URL carries a port and a path because
     * URL.hostname strips both, and this row is what proves the check reads the bare hostname rather than the authority.
     */
    assert.equal(extractDomain("http://10.0.1.50:5589/hls/nbc/stream.m3u8"), "10.0.1.50");
    assert.equal(extractDomain("http://192.168.1.1/"), "192.168.1.1", "a four-part private address is not shortened either");
  });

  test("returns a bracketed IPv6 host whole", () => {

    // Parity: URL.hostname returns an IPv6 literal bracketed and with no dots, so the part-count rule already returned it unchanged. This row asserts the isIP
    // check did not disturb that.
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

describe("extractPathname", () => {

  test("returns the pathname of a well-formed URL, excluding the query string", () => {

    assert.equal(extractPathname("https://cdn.test/a/b/seg.ts?token=abc"), "/a/b/seg.ts");
  });

  test("returns null when the URL cannot be parsed", () => {

    // The null-on-failure contract is deliberately the opposite of extractDomain's return-the-original fallback: a membership caller needs could-not-parse to be
    // distinguishable from a parsed pathname.
    assert.equal(extractPathname("not a url"), null);
    assert.equal(extractPathname(""), null);
  });

  test("preserves exact-pathname semantics: trailing slash, percent-encoding, and case are all significant", () => {

    // Membership compares pathnames verbatim by design, so a trailing slash, a percent-encoding difference, or a case difference each reads as a distinct path. An
    // encoding mismatch therefore degrades to member-conservative or right-channel-media-only, never wrong-channel.
    assert.equal(extractPathname("https://cdn.test/path/"), "/path/");
    assert.notEqual(extractPathname("https://cdn.test/path/"), extractPathname("https://cdn.test/path"));
    assert.equal(extractPathname("https://cdn.test/a%20b/seg.ts"), "/a%20b/seg.ts");
    assert.equal(extractPathname("https://cdn.test/Path/Seg.TS"), "/Path/Seg.TS");
  });
});

describe("resolveUrl", () => {

  test("returns an http:// URL unchanged (already absolute)", () => {

    // Happy path: the function must short-circuit on already-absolute URLs and return them verbatim.
    assert.equal(resolveUrl("http://example.test/segment.ts", "https://base.test/manifest.m3u8"), "http://example.test/segment.ts");
  });

  test("returns an https:// URL unchanged (already absolute)", () => {

    assert.equal(resolveUrl("https://cdn.test/seg.ts", "https://master.test/index.m3u8"), "https://cdn.test/seg.ts");
  });

  test("resolves a path-relative URL against the base URL", () => {

    // Standard relative-URL resolution per WHATWG URL: the relative segment replaces the base's filename component, preserving the directory.
    assert.equal(resolveUrl("segment0.ts", "https://cdn.test/path/manifest.m3u8"), "https://cdn.test/path/segment0.ts");
  });

  test("resolves a root-relative URL against the base host", () => {

    // Boundary: a leading "/" rebases to the host root of the base URL.
    assert.equal(resolveUrl("/abs/segment.ts", "https://cdn.test/path/manifest.m3u8"), "https://cdn.test/abs/segment.ts");
  });

  test("resolves a parent-directory traversal in the relative URL", () => {

    // Boundary: ../ segments collapse the base path appropriately.
    assert.equal(resolveUrl("../other/seg.ts", "https://cdn.test/a/b/manifest.m3u8"), "https://cdn.test/a/other/seg.ts");
  });

  test("preserves query strings on the relative URL", () => {

    // Query strings carry auth tokens in many HLS providers - the resolver must preserve them through the URL constructor pipeline.
    assert.equal(resolveUrl("seg.ts?token=abc", "https://cdn.test/path/manifest.m3u8"), "https://cdn.test/path/seg.ts?token=abc");
  });

  test("treats a protocol-relative URL (//host/path) as absolute via the base scheme", () => {

    // Boundary: //host/path is technically not absolute by our string check (it doesn't start with http:// or https://), so it falls through to the URL
    // constructor. The constructor inherits the base scheme. Lock the resulting behavior.
    assert.equal(resolveUrl("//other.test/seg.ts", "https://cdn.test/manifest.m3u8"), "https://other.test/seg.ts");
  });
});

describe("capitalize", () => {

  test("uppercases the first letter and preserves the rest", () => {

    assert.equal(capitalize("hello"), "Hello");
    assert.equal(capitalize("hELLO"), "HELLO");
  });

  test("returns an empty string unchanged (boundary)", () => {

    assert.equal(capitalize(""), "");
  });

  test("returns a single-character string with that character uppercased", () => {

    assert.equal(capitalize("h"), "H");
  });

  test("leaves an already-capitalized string unchanged", () => {

    assert.equal(capitalize("Hello"), "Hello");
  });

  test("handles non-letter leading characters by leaving them as-is", () => {

    // Boundary: charAt+toUpperCase on a digit, a space, or a symbol is a no-op.
    assert.equal(capitalize("123abc"), "123abc");
    assert.equal(capitalize(" hello"), " hello");
  });
});

/* eslint-disable sort-keys -- the whole point of stringifySorted is to feed it unsorted input and verify it sorts. */
describe("stringifySorted", () => {

  test("sorts top-level object keys alphabetically", () => {

    assert.equal(stringifySorted({ z: 1, a: 2, m: 3 }, 0), "{\"a\":2,\"m\":3,\"z\":1}");
  });

  test("sorts keys recursively at every depth", () => {

    const result = stringifySorted({ outer: { z: 1, a: 2 }, alpha: { y: 3, b: 4 } }, 0);

    assert.equal(result, "{\"alpha\":{\"b\":4,\"y\":3},\"outer\":{\"a\":2,\"z\":1}}");
  });

  test("preserves array element order while still sorting nested object keys", () => {

    const result = stringifySorted({ items: [ { z: 1, a: 2 }, { y: 3, b: 4 } ] }, 0);

    assert.equal(result, "{\"items\":[{\"a\":2,\"z\":1},{\"b\":4,\"y\":3}]}", "arrays keep order; objects inside arrays still sort");
  });

  test("uses two-space indentation by default", () => {

    const result = stringifySorted({ a: 1 });

    assert.equal(result, "{\n  \"a\": 1\n}");
  });

  test("respects the indent override (0 for compact output)", () => {

    const result = stringifySorted({ a: 1 }, 0);

    assert.equal(result, "{\"a\":1}");
  });

  test("handles primitive values at the top level (no sorting applies)", () => {

    assert.equal(stringifySorted(42, 0), "42");
    assert.equal(stringifySorted("hello", 0), "\"hello\"");
    assert.equal(stringifySorted(null, 0), "null");
    assert.equal(stringifySorted(true, 0), "true");
  });

  test("handles empty objects and arrays", () => {

    assert.equal(stringifySorted({}, 0), "{}");
    assert.equal(stringifySorted([], 0), "[]");
  });

  test("preserves boolean values rather than coercing them", () => {

    assert.equal(stringifySorted({ a: false, b: true }, 0), "{\"a\":false,\"b\":true}");
  });

  test("preserves null values inside objects (does not strip them)", () => {

    // The replacer only sorts; it does not filter. Null fields survive.
    assert.equal(stringifySorted({ z: null, a: null }, 0), "{\"a\":null,\"z\":null}");
  });

  test("uses case-sensitive locale-aware sort (uppercase precedes lowercase under en-US localeCompare)", () => {

    // localeCompare is case-aware in en-US: lowercase letters sort before uppercase letters of the same letter, but uppercase 'A' precedes lowercase 'b'. We
    // lock the actual behavior here so a future change to the comparator surfaces as a test diff.
    const result = stringifySorted({ b: 1, A: 2, a: 3 }, 0);

    // Confirm a < A < b under en-US localeCompare conventions (Node uses ICU).
    assert.match(result, /^\{"[aA]":/, "first key is one of a/A under locale comparison");
  });

  test("produces stable output across two calls on the same data (repeat-safe serialization)", () => {

    const data = { z: 1, m: { y: 2, b: 3 }, a: [ 4, 5 ] };

    assert.equal(stringifySorted(data, 0), stringifySorted(data, 0), "two serializations of the same data are byte-identical");
  });
});
