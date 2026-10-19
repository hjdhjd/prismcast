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

exec /usr/bin/google-chrome-stable --no-sandbox --disable-setuid-sandbox --disable-gpu-sandbox --ignore-gpu-blocklist "--enable-features=${features}" "${args[@]}"
