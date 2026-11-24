/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * clipboard.ts: The page's copy of text to the clipboard, with a toast saying how it went.
 */
import { showToast } from "./toast.ts";

/**
 * Copies text to the clipboard and shows a toast. The Clipboard API, available on a secure address, moves no focus. A plain address, as reaching the server by its
 * IP address is, has no Clipboard API, so the copy selects a hidden textarea, which a browser focuses, and the element that held the focus takes it back once the
 * textarea is gone, so a copy by key from a menu or the playlist hint keeps its place.
 * @param text - The text.
 * @param successMessage - The toast a copy that lands shows.
 */
export async function copyToClipboard(text: string, successMessage: string): Promise<void> {

  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- navigator.clipboard is undefined outside a secure context, which its type does not say.
  if(navigator.clipboard?.writeText) {

    try {

      await navigator.clipboard.writeText(text);
      showToast(successMessage, { type: "success" });
    } catch {

      showToast("Failed to copy to clipboard.", { type: "error" });
    }

    return;
  }

  const focused = document.activeElement;
  const textarea = document.createElement("textarea");

  textarea.value = text;
  textarea.style.position = "fixed";
  textarea.style.opacity = "0";
  document.body.appendChild(textarea);
  textarea.select();

  try {

    // The fallback for a plain address, where the Clipboard API is absent, is the copy command the platform marks deprecated and every browser still runs.
    // eslint-disable-next-line @typescript-eslint/no-deprecated -- execCommand is the one copy a plain address offers.
    document.execCommand("copy");
    showToast(successMessage, { type: "success" });
  } catch {

    showToast("Failed to copy to clipboard.", { type: "error" });
  }

  textarea.remove();

  if((focused instanceof HTMLElement) && focused.isConnected) {

    focused.focus({ preventScroll: true });
  }
}
