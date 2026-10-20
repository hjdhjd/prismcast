#!/bin/bash
# Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
#
# chrome-no-sandbox.sh: Chrome wrapper for the container image - runs Chrome without its sandbox and with Intel VA-API hardware video encoding enabled.
#
# Chrome honors only the last --enable-features switch on its command line, and Puppeteer appends one of its own after the wrapper's, so the wrapper folds every
# --enable-features value it is handed into the container's VA-API feature list and passes Chrome a single switch. Every other argument passes through unchanged.

features="VaapiVideoDecoder,VaapiVideoEncoder,AcceleratedVideoEncoder,VaapiIgnoreDriverChecks"
args=()

for arg in "$@"; do
  case "$arg" in
    --enable-features=*)
      extra="${arg#--enable-features=}"
      if [ -n "$extra" ]; then
        features="${features},${extra}"
      fi
      ;;
    *)
      args+=("$arg")
      ;;
  esac
done

# The container's Xvfb display has no window manager, so nothing moves, resizes or maximizes the Chrome window, and without a size Chrome falls back to its default
# or to a stale placement saved in the profile. When the entrypoint hands the wrapper the display size, the window is placed at the display's origin and sized to
# fill it, so it fits noVNC and VNC clients. Window arguments passed after these still take precedence.
window=()

if [ -n "$SCREEN_WIDTH" ] && [ -n "$SCREEN_HEIGHT" ]; then
  window=("--window-position=0,0" "--window-size=${SCREEN_WIDTH},${SCREEN_HEIGHT}")
fi

exec /usr/bin/google-chrome-stable --no-sandbox --disable-setuid-sandbox --disable-gpu-sandbox --ignore-gpu-blocklist "--enable-features=${features}" "${window[@]}" \
  "${args[@]}"
