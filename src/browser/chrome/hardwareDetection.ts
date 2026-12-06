/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hardwareDetection.ts: The GPU and hardware-encoding detection a launch runs, and the pure decisions it reads.
 */

import type { Browser, Page } from "puppeteer-core";
import type { CaptureCodec, Nullable, PixelSize } from "../../types/index.ts";
import type { HardwareSupport, HardwareSupportQuery, VideoBitrateMode } from "../../capture/index.ts";
import { LOG, evaluateWithAbort, formatError, formatProseDuration, getPlatform, timeoutSignal, withDisposingBound, withEvaluateBound } from "../../utils/index.ts";
import { getCaptureCodecAllowlist, getCustomCaptureCodecAllowlist, getVideoBitrateMode } from "../../config/settings/configuration.ts";
import { getCaptureCodecString, getEffectiveCaptureCodec, resolveVideoBitrateMode } from "../../streaming/codec.ts";
import { getCaptureExtension, readHardwareSupport } from "../../capture/index.ts";
import { CAPTURE_BASELINE_CODEC } from "../../types/index.ts";
import type { GpuCapabilities } from "./gpuCapabilities.ts";
import type { Platform } from "../../utils/index.ts";
import { createPlainPage } from "../window/sharedWindow.ts";
import { setGpuCapabilities } from "./gpuCapabilities.ts";

/**
 * Formats the GPU capabilities into a human-readable suffix for the "Chrome ready" log line. The renderer string is already cleaned (ANGLE wrapper and Metal
 * prefix stripped) at detection time, so this function uses it directly and appends hardware-accelerated codec names in brackets when available.
 * @param gpu - The detected GPU capabilities.
 * @returns A formatted string like " (GPU: Apple M1 [H264, HEVC])" or " (software rendering)".
 */
export function formatGpuSuffix(gpu: GpuCapabilities): string {

  const codecs = [

    gpu.av1HardwareEncoding && "AV1",
    gpu.h264HardwareEncoding && "H264",
    gpu.hevcHardwareEncoding && "HEVC"
  ].filter(Boolean);

  if(codecs.length > 0) {

    return " (GPU: " + gpu.renderer + " [" + codecs.join(", ") + "])";
  }

  // No hardware encoding available. A GPU may be present for rendering but lack hardware encoding - show the GPU name without codecs if we have a non-trivial
  // renderer string, otherwise label as software rendering.
  if(gpu.renderer && (gpu.renderer !== "unknown")) {

    return " (GPU: " + gpu.renderer + ")";
  }

  return " (software rendering)";
}

// The codecs the hardware-encoding question is asked about: the capture codecs, and AV1, which the GPU may encode though no capture codec table carries it yet.
export type HardwareCodec = "av1" | "h264" | "hevc";

/* The capture the hardware-encoding question is asked at: one fixed reference capture, 1080p at 60 frames a second and 15 Mb/s, so the answer cached under the
 * Chrome version holds across preset changes. The AV1 codec string beside it is Main profile, level 4.0, Main tier, 8-bit, because AV1 is not a capture codec
 * and no codec table states one.
 */
const HARDWARE_REFERENCE_CAPTURE = { bitrate: 15000000, frameRate: 60, height: 1080, width: 1920 } as const;

const AV1_REFERENCE_CODEC = "av01.0.08M.08";

/**
 * What CDP SystemInfo reports about the GPU's video encoding: the platform's hardware encoding feature flag, and which codecs the hardware encoding profile list
 * names. The list is populated through VA-API on Linux and DXVA on Windows and is empty on macOS, where VideoToolbox does not enumerate through it.
 */
export interface EncoderFacts {

  readonly av1FromProfiles: boolean;
  readonly h264FromProfiles: boolean;
  readonly hevcFromProfiles: boolean;
  readonly profilesReported: boolean;
  readonly videoEncodeEnabled: boolean;
}

/**
 * The capture extension's answers to the hardware-encoding question, by codec: absent for a codec it was not asked about, and null for one whose relay call
 * failed, which reads as not reported.
 */
export type HardwareAnswers = Partial<Record<HardwareCodec, HardwareSupport | null>>;

/**
 * Returns the hardware-encoding questions the capture extension is asked at a launch, each at the reference capture. The HEVC and AV1 questions are asked when
 * the platform's hardware encoding is enabled and the profile list does not already name both, and the H.264 question only when the profile list is empty and
 * the feature flag is not enabled, the one case where CDP says nothing about H.264.
 * @param facts - What CDP SystemInfo reported.
 * @returns Each question, its codec beside the query asked of the extension.
 */
export function hardwareSupportQueries(facts: EncoderFacts): { codec: HardwareCodec; query: HardwareSupportQuery }[] {

  const queries: { codec: HardwareCodec; query: HardwareSupportQuery }[] = [];

  if(!facts.videoEncodeEnabled && !facts.profilesReported) {

    queries.push({ codec: "h264", query: { ...HARDWARE_REFERENCE_CAPTURE, codec: getCaptureCodecString("h264", HARDWARE_REFERENCE_CAPTURE) } });
  }

  if(facts.videoEncodeEnabled && (!facts.hevcFromProfiles || !facts.av1FromProfiles)) {

    queries.push({ codec: "hevc", query: { ...HARDWARE_REFERENCE_CAPTURE, codec: getCaptureCodecString("hevc", HARDWARE_REFERENCE_CAPTURE) } },
      { codec: "av1", query: { ...HARDWARE_REFERENCE_CAPTURE, codec: AV1_REFERENCE_CODEC } });
  }

  return queries;
}

/**
 * Decides which codecs the GPU encodes in hardware from what CDP reported and what the capture extension answered. A codec the profile list names is hardware
 * whatever the extension says, so the extension's answer can add a codec and never remove one; H.264 is hardware wherever the platform's feature flag is enabled.
 * @param facts - What CDP SystemInfo reported.
 * @param answers - The capture extension's answers.
 * @returns Each codec's hardware-encoding answer.
 */
export function decideHardwareEncoding(facts: EncoderFacts, answers: HardwareAnswers): Readonly<Record<HardwareCodec, boolean>> {

  return {

    av1: facts.av1FromProfiles || (answers.av1?.hardware === true),
    h264: facts.videoEncodeEnabled || facts.h264FromProfiles || (answers.h264?.hardware === true),
    hevc: facts.hevcFromProfiles || (answers.hevc?.hardware === true)
  };
}

/**
 * Returns each codec a user's own capture codec allowlist names that this Chrome does not encode in hardware, with the reason, so the launch can say why streams capture
 * in the baseline codec instead. The baseline itself is never named, because every capture can fall back to it. The reason is the capture extension's answer where it was
 * asked - Chrome can encode the codec only in software, or cannot encode it at all - and otherwise that Chrome's encoder profiles do not report it.
 * @param options - The allowlist, the extension's answers and the hardware decision.
 * @param options.allowlist - The user's own capture codec allowlist, as getCustomCaptureCodecAllowlist() answers it.
 * @param options.answers - The capture extension's answers.
 * @param options.hardware - Each codec's hardware-encoding answer.
 * @returns Each named codec with its reason, such as "HEVC (Chrome can encode it only in software)", or none.
 */
export function describeAllowlistWithoutHardware({ allowlist, answers, hardware }: { allowlist: readonly string[]; answers: HardwareAnswers;
  hardware: Readonly<Record<HardwareCodec, boolean>>; }): string[] {

  const isHardwareCodec = (codec: string): codec is HardwareCodec => Object.hasOwn(hardware, codec);

  return allowlist.filter((codec): codec is HardwareCodec => isHardwareCodec(codec) && (codec !== CAPTURE_BASELINE_CODEC) && !hardware[codec]).map((codec) => {

    const answer = answers[codec];
    const reason = !answer ? "Chrome's encoder profiles do not report it" :
      (answer.supported ? "Chrome can encode it only in software" : "Chrome cannot encode it at all");

    return codec.toUpperCase() + " (" + reason + ")";
  });
}

// The startup warning for a saved constant video bitrate mode this machine cannot hold.
const CONSTANT_MODE_WITHOUT_HOLD_WARNING = "The configured constant video bitrate mode cannot be held on this machine, because Chrome holds a constant rate only " +
  "with a hardware encoder on Linux or Windows, so captures encode at a variable bitrate.";

/**
 * Returns the warning a launch logs when the saved video bitrate mode is constant and this machine cannot hold it, so an operator who chose a constant rate learns,
 * once per launch, that captures encode at a variable one. The answer follows resolveVideoBitrateMode(), the one decision of the mode a capture asks for.
 * @param options - The saved mode, the capture codec and the platform.
 * @param options.codec - The capture codec a stream registers with under the saved allowlist.
 * @param options.mode - The saved video bitrate mode.
 * @param options.platform - The platform the captures run on, this process's unless a caller states one.
 * @returns The warning, or null when the saved mode is variable or this machine holds a constant rate.
 */
export function describeConstantModeWithoutHold({ codec, mode, platform = getPlatform() }: { codec: CaptureCodec; mode: VideoBitrateMode;
  platform?: Platform; }): Nullable<string> {

  return ((mode === "constant") && (resolveVideoBitrateMode(mode, codec, platform) !== "constant")) ? CONSTANT_MODE_WITHOUT_HOLD_WARNING : null;
}

/**
 * Probes the browser's GPU hardware-encoding capabilities. It queries CDP SystemInfo.getInfo for renderer identity and H.264/HEVC/AV1 hardware encoding support,
 * asks the capture extension's WebCodecs encoder for the hardware answer where the CDP data is incomplete, caches the result for codec selection to read, and
 * warns once when a user's own allowlist names a codec the GPU does not encode and once when a saved constant bitrate mode cannot be held. The decisions live in
 * hardwareSupportQueries(), decideHardwareEncoding(), describeAllowlistWithoutHardware() and describeConstantModeWithoutHold(), which the unit suite drives
 * without Chrome.
 *
 * The probe runs against an existing page where one is open, and a temporary page otherwise, and leaves the window as it finds it: on macOS the GPU, renderer and
 * encoder answers read the same with the window minimized as restored, and a capture starts and runs in a minimized window (measured 2026-11-03). Every call it
 * makes into Chrome is bounded, so a stalled call ends the detection rather than holding the launch, which goes on without this launch's answer.
 * @param browser - The browser instance to use for detection.
 */
export async function detectBrowserCapabilities(browser: Browser): Promise<void> {

  let tempPage: Nullable<Page> = null;

  try {

    // Try to use an existing page first to avoid window activation issues on macOS. The first page still open is taken, so the WebGL read below runs in a page
    // that can answer it.
    let targetPage: Nullable<Page> = (await withEvaluateBound(() => browser.pages())).find((page) => !page.isClosed()) ?? null;

    if(!targetPage) {

      // A probe page holds no capture and is closed once detection ends, so it is created the plain way, in the background, wherever Chrome puts it.
      tempPage = await createPlainPage(browser);
      targetPage = tempPage;
    }

    // Detect GPU capabilities via CDP SystemInfo.getInfo. This is the authoritative source for GPU identity and hardware encoding capabilities - it runs at the
    // browser level (no page context or secure context required) and returns the actual list of hardware-accelerated video encoding profiles.
    try {

      // A session that attaches after its bound gave up is detached as it arrives.
      const cdpSession = await withDisposingBound(() => browser.target().createCDPSession(), async (late) => late?.detach());

      try {

        const sysInfo = await withEvaluateBound(() => cdpSession.send("SystemInfo.getInfo")) as {
          gpu: {
            devices: { deviceString: string; driverVendor: string; driverVersion: string; vendorString: string }[];
            featureStatus?: Record<string, string>;
            videoEncoding: { maxFramerateDenominator: number; maxFramerateNumerator: number; maxResolution: PixelSize; profile: string }[];
          };
          modelName: string;
        };

        // Extract the GPU renderer from the primary device. The WebGL unmasked renderer provides a richer string (includes ANGLE backend info), so we query
        // that as well and prefer it when available.
        const deviceName = sysInfo.gpu.devices[0]?.deviceString ?? "unknown";

        // Get the unmasked WebGL renderer for a more descriptive GPU identity string.
        const webglRenderer = await evaluateWithAbort(targetPage, (): string => {

          const canvas = document.createElement("canvas");
          const gl = canvas.getContext("webgl");

          if(!gl) {

            return "unknown";
          }

          const ext = gl.getExtension("WEBGL_debug_renderer_info");

          return ext ? String(gl.getParameter(ext.UNMASKED_RENDERER_WEBGL)) : String(gl.getParameter(gl.RENDERER));
        });

        // Extract the meaningful GPU name. ANGLE wraps the actual GPU identity: "ANGLE (Vendor, GPU Name, API Version)". The GPU name is the second
        // comma-separated field. A non-ANGLE renderer string is used as is, and the device string from CDP is used only when WebGL reports the masked
        // "WebKit WebGL" or nothing at all.
        let renderer = webglRenderer;
        const anglePart = /^ANGLE \([^,]+, ([^,]+)/.exec(webglRenderer)?.[1];

        if(anglePart) {

          renderer = anglePart.trim();

          // Strip the "ANGLE Metal Renderer: " prefix that macOS adds.
          const metalPrefix = "ANGLE Metal Renderer: ";

          if(renderer.startsWith(metalPrefix)) {

            renderer = renderer.slice(metalPrefix.length);
          }
        } else if((webglRenderer === "WebKit WebGL") || (webglRenderer === "unknown")) {

          renderer = deviceName;
        }

        /* Determine hardware encoding capability from what CDP reports: featureStatus.video_encode === "enabled" is the authoritative Chrome-level flag that the
         * platform's hardware encoding framework is active (VideoToolbox on macOS, VA-API on Linux, DXVA on Windows), and the videoEncoding profile array lists
         * the hardware-accelerated codec profiles (e.g., "H264 Main", "HEVC Main") where the platform enumerates them. Where that leaves a codec unanswered, the
         * capture extension's recording worker answers for its own WebCodecs encoder, the encoder the capture will run, which a page cannot ask because WebCodecs
         * needs a secure context.
         */
        const facts: EncoderFacts = {

          av1FromProfiles: sysInfo.gpu.videoEncoding.some((e) => e.profile.startsWith("AV1")),
          h264FromProfiles: sysInfo.gpu.videoEncoding.some((e) => e.profile.startsWith("H264")),
          hevcFromProfiles: sysInfo.gpu.videoEncoding.some((e) => e.profile.startsWith("HEVC")),
          profilesReported: sysInfo.gpu.videoEncoding.length > 0,
          videoEncodeEnabled: sysInfo.gpu.featureStatus?.["video_encode"] === "enabled"
        };
        const answers: HardwareAnswers = {};

        // The ceiling on each hardware question. The extension answers in a few milliseconds, so the ceiling only ends a question a wedged extension never
        // answers, which leaves that codec to the CDP facts alone rather than holding the launch on it.
        const HARDWARE_ANSWER_CEILING_MS = 5000;

        for(const { codec, query } of hardwareSupportQueries(facts)) {

          const ceiling = timeoutSignal(HARDWARE_ANSWER_CEILING_MS,
            { reason: new Error("The hardware encoding question ran past " + formatProseDuration(HARDWARE_ANSWER_CEILING_MS) + ".") });

          try {

            // Sequential by definition: the questions share one offscreen document, which creates a recording worker for each, and each answer is a few milliseconds.
            // eslint-disable-next-line no-await-in-loop
            answers[codec] = await readHardwareSupport({ ...query, extension: getCaptureExtension(browser).extension, signal: ceiling.signal });
          } catch(error) {

            LOG.debug("browser:lifecycle", "The capture extension did not answer the hardware encoding question for %s: %s.", query.codec, formatError(error));
            answers[codec] = null;
          } finally {

            ceiling.cancel();
          }
        }

        const hardware = decideHardwareEncoding(facts, answers);

        setGpuCapabilities({ av1HardwareEncoding: hardware.av1, h264HardwareEncoding: hardware.h264, hevcHardwareEncoding: hardware.hevc, renderer });

        LOG.debug("browser:lifecycle",
          "GPU detection: device=%s, renderer=%s, H.264=%s, HEVC=%s, AV1=%s, video_encode=%s, encoding profiles=%s, encoder answers=%s.",
          deviceName, renderer, hardware.h264, hardware.hevc, hardware.av1, sysInfo.gpu.featureStatus?.["video_encode"] ?? "unknown",
          sysInfo.gpu.videoEncoding.map((e) => e.profile).join(", ") || "none", JSON.stringify(answers));

        // Only a user's own allowlist draws the warning, so the log tracks the user's customization rather than restating the default.
        const allowlist = getCustomCaptureCodecAllowlist();
        const withoutHardware = allowlist ? describeAllowlistWithoutHardware({ allowlist, answers, hardware }) : [];

        if(withoutHardware.length > 0) {

          LOG.warn("The capture codec allowlist names codecs this Chrome does not encode in hardware, so streams capture in %s in their place: %s.",
            CAPTURE_BASELINE_CODEC.toUpperCase(), withoutHardware.join(", "));
        }

        // A saved constant bitrate mode this machine cannot hold draws its warning once per launch, read against the hardware answer just recorded, so the log
        // says why captures encode at a variable bitrate without any capture repeating it.
        const constantModeWarning = describeConstantModeWithoutHold({ codec: getEffectiveCaptureCodec(getCaptureCodecAllowlist()), mode: getVideoBitrateMode() });

        if(constantModeWarning) {

          LOG.warn(constantModeWarning);
        }

      } finally {

        void cdpSession.detach().catch(() => { /* Session may already be detached. */ });
      }
    } catch(gpuError) {

      LOG.debug("browser:lifecycle", "GPU detection failed: %s.", String(gpuError));
    }

  } catch(error) {

    LOG.warn("Chrome capability detection failed: %s. PrismCast keeps the hardware encoding result saved from an earlier launch of this Chrome version, or " +
      "treats hardware encoding as unknown when none was saved.", formatError(error));
  } finally {

    // Clean up temporary page if we created one, held in a const because the compiler does not carry the check's narrowing into the bounded call's closure.
    if(tempPage) {

      const page = tempPage;

      try {

        await withEvaluateBound(() => page.close());
      } catch(_closeError) {

        // Ignore close errors.
      }
    }
  }
}
