/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * lint.log-format-arguments.test.ts: The reference rows for the log-format-arguments rule, run through ESLint's RuleTester under the TypeScript parser the
 * server sources are linted with, so each fixture is a log call as those sources write it.
 */
import { describe, test } from "node:test";
import { RuleTester } from "eslint";
// @ts-expect-error - eslint.config.mjs has no .d.ts companion, so TS can't infer a type for the named export. RuleTester validates the rule shape at runtime.
import { rules as eslintRules } from "../eslint.config.mjs";
import tseslint from "typescript-eslint";

const rules = eslintRules as Record<string, Parameters<RuleTester["run"]>[1]>;

// The options mirror the clock-port suite's: the TypeScript parser in module form, with ecmaVersion fixed at 2024.
const ruleTester = new RuleTester({

  languageOptions: {

    ecmaVersion: 2024,
    parser: tseslint.parser,
    sourceType: "module"
  }
});

const rule = rules["log-format-arguments"]!;

// The message every report carries, written out so an invalid row reads the text a developer sees rather than the rule's message id.
const REPORTED = "A non-debug log call's arguments are each consumed by a specifier in its message; values belong in the sentence.";

describe("prismcast/log-format-arguments", () => {

  test("does NOT fire on a call whose specifiers consume its arguments, under every name the rule reads a logger by", () => {

    ruleTester.run("log-format-arguments", rule, {

      invalid: [],
      valid: [
        { code: "LOG.info(\"Fetched the profile.\");" },
        { code: "LOG.info(\"Fetched the profile for %s.\", userId);" },
        { code: "LOG.warn(\"Chrome refused to start the tab capture after %dms, with the active tab %s.\", elapsed, tab);" },
        { code: "LOG.error(\"A configuration handler refused %s \" + \"in the debug filter save (%s).\", path, reason);" },
        { code: "streamLog.warn(\"Terminating the stream for %s.\", reason);" },
        { code: "log.info(\"Removed the stale PID file %s.\", file);" },
        { code: "logger.error(\"Lost %d segments of %s.\", count, channel);" }
      ]
    });
  });

  test("counts %c as a specifier, because util.format() consumes an argument for it", () => {

    ruleTester.run("log-format-arguments", rule, {

      invalid: [],
      valid: [{ code: "LOG.info(\"%cStyled.\", css);" }]
    });
  });

  test("does NOT count an escaped percent, which consumes no argument", () => {

    // An escaped percent renders as one percent sign, and "%%s" is a percent sign and an "s" rather than a specifier.
    ruleTester.run("log-format-arguments", rule, {

      invalid: [],
      valid: [
        { code: "LOG.info(\"The encoder runs at 95%% of its budget.\");" },
        { code: "LOG.warn(\"Encoder %s runs at %d%% of its budget.\", name, load);" },
        { code: "LOG.info(\"A literal %%s marker stays in the sentence.\");" }
      ]
    });
  });

  test("does NOT fire on a message it cannot read, a debug call, or a receiver that is no logger", () => {

    // A message of any shape but a literal or a concatenation of literals has specifiers the call does not show, and debug lines are fragments by convention,
    // so a debug call's trailing object is formatted in place and never read.
    ruleTester.run("log-format-arguments", rule, {

      invalid: [],
      valid: [
        { code: "LOG.info(describeConfigurationOutcome(outcome));" },
        { code: "LOG.warn(message, { detail });" },
        { code: "LOG.debug(\"recovery:tab\", \"Raw fragment.\", { a: 1 });" },
        { code: "streamLog.debug(\"hdhr\", \"UDP responder dispatched packet.\", { from, kind });" },
        { code: "audit.warn(\"Fetched the profile.\", { userId });" }
      ]
    });
  });

  test("fires on an argument no specifier consumes, an object or an identifier alike", () => {

    ruleTester.run("log-format-arguments", rule, {

      invalid: [
        { code: "LOG.warn(\"The configured capture mode is unavailable.\", { configured });", errors: [{ message: REPORTED }] },
        { code: "LOG.error(\"A request failed: %s.\", error, { url });", errors: [{ message: REPORTED }] },
        { code: "LOG.info(\"Learned the size this channel delivers.\", size);", errors: [{ message: REPORTED }] },
        { code: "streamLog.warn(\"Terminating the stream.\", reason);", errors: [{ message: REPORTED }] },
        { code: "logger.warn(\"Fetched the profile.\", { userId });", errors: [{ message: REPORTED }] },
        { code: "LOG.warn(\"The file refused a write, \" + \"so the value applies to the running configuration.\", paths);", errors: [{ message: REPORTED }] }
      ],
      valid: []
    });
  });

  test("fires on a message with more specifiers than arguments", () => {

    ruleTester.run("log-format-arguments", rule, {

      invalid: [
        { code: "LOG.warn(\"Rejecting segment %d for %s.\", sequence);", errors: [{ message: REPORTED }] },
        { code: "log.info(\"Removed the stale PID file %s.\");", errors: [{ message: REPORTED }] }
      ],
      valid: []
    });
  });
});
