/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * global.d.ts: Global type declarations for PrismCast.
 */

declare global {

  /* These are the helpers PrismCast installs into the browser context. The video selector is injected via page.evaluateOnNewDocument and used by browser/video.ts to
   * avoid duplicating the video element selection pattern in every evaluateWithAbort call. The surface re-affirmation is a binding exposed by browser/index.ts on
   * every capture page, called by the focus listener that heals a capture the user has selected; it is optional because the listener can outlive an exposed binding
   * across a page's teardown. The fullscreen change report is a binding exposed by browser/video.ts on every capture page whose profile requests the video's
   * fullscreen, called by the fullscreenchange listener in the main frame and the frames Puppeteer knows at attach; it is optional for the same reason. The Redux
   * store finder is injected via page.evaluateOnNewDocument by browser/tuning/shared.ts on the pages of the providers that read a page's react-redux store; it is
   * optional because only those pages carry it. The channel name normalizer is installed by browser/tuning/shared.ts on the pages of the providers that match a
   * channel by name in the page, and it is optional for the same reason.
   */
  interface Window {

    __prismcastFindReduxStore?: (preferred: Element | null) => {
      mount: Element;
      prefix: string;
      store: { dispatch: (action: unknown) => unknown; getState: () => Record<string, unknown> } | null;
      visited: number;
    } | null;
    __prismcastFullscreenChange?: () => Promise<void>;
    __prismcastNormalizeChannelName?: (name: string) => string;
    __prismcastReaffirmSurface?: () => Promise<void>;
    __prismcastSelectVideo?: (type: string) => HTMLVideoElement | null;
  }
}

export {};
