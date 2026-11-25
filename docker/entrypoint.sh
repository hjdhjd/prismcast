#!/bin/bash
# Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
#
# entrypoint.sh: Container startup script for PrismCast - launches Xvfb, x11vnc, noVNC, and PrismCast with shared signal handling and log forwarding.

set -e

# Set configuration defaults for the virtual display, VNC, and noVNC.
DISPLAY_NUM=${DISPLAY_NUM:-99}
SCREEN_WIDTH=${SCREEN_WIDTH:-1920}
SCREEN_HEIGHT=${SCREEN_HEIGHT:-1080}
SCREEN_DEPTH=${SCREEN_DEPTH:-24}
VNC_PORT=${VNC_PORT:-5900}
NOVNC_PORT=${NOVNC_PORT:-6080}

# Export the screen dimensions so the Chrome wrapper can size the browser window to fill the virtual display.
export SCREEN_WIDTH SCREEN_HEIGHT

# Set up XDG_RUNTIME_DIR (required by libva to avoid "XDG_RUNTIME_DIR not set" errors).
XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/tmp/runtime-root}
mkdir -p "$XDG_RUNTIME_DIR"
chmod 700 "$XDG_RUNTIME_DIR"
export XDG_RUNTIME_DIR

# Fallback Intel VA-API driver selection. The image already pins LIBVA_DRIVER_NAME=iHD via the Dockerfile ENV, so this block only takes effect if that ENV is
# dropped or the runtime unsets LIBVA_DRIVER_NAME. iHD is the driver for Intel Gen 9+ (Skylake and newer); override with LIBVA_DRIVER_NAME=i965 for older hardware.
if [ -z "$LIBVA_DRIVER_NAME" ] && [ -e /dev/dri/renderD128 ]; then
  export LIBVA_DRIVER_NAME=iHD
fi

# Resolve PrismCast directories from environment variables, falling back to the same defaults PrismCast uses internally.
DATA_DIR="${PRISMCAST_DATA_DIR:-/root/.prismcast}"
LOGFILE="${PRISMCAST_LOG_FILE:-${DATA_DIR}/prismcast.log}"

export DISPLAY=:${DISPLAY_NUM}

echo "Starting PrismCast with noVNC support..."
echo "  Display: ${DISPLAY}"
echo "  Screen: ${SCREEN_WIDTH}x${SCREEN_HEIGHT}x${SCREEN_DEPTH}"
echo "  VNC Port: ${VNC_PORT}"
echo "  noVNC Port: ${NOVNC_PORT}"
echo "  PrismCast Port: ${PORT:-5589}"
echo "  Data Directory: ${DATA_DIR}"
if [ -e /dev/dri/renderD128 ]; then
  echo "  Intel GPU: /dev/dri/renderD128 present (LIBVA_DRIVER_NAME=${LIBVA_DRIVER_NAME:-not set})"
else
  echo "  Intel GPU: no DRI device found, using software rendering"
fi

# Graceful shutdown handler. We terminate PrismCast first because it has its own shutdown handler that closes the browser and active streams cleanly. After
# PrismCast exits, we kill the remaining background services (Xvfb, x11vnc, noVNC, tail).
cleanup() {
  echo "Shutting down..."
  if [ -n "$PRISMCAST_PID" ]; then
    kill -TERM $PRISMCAST_PID 2>/dev/null || true
    wait $PRISMCAST_PID 2>/dev/null || true
  fi
  kill $(jobs -p) 2>/dev/null || true
  exit 0
}
trap cleanup SIGTERM SIGINT

# Remove stale X11 lock files from previous container runs. Without this, Xvfb refuses to start after an unclean shutdown.
rm -f /tmp/.X${DISPLAY_NUM}-lock /tmp/.X11-unix/X${DISPLAY_NUM}

# Build the DRI3 device flag for Xvfb, mirroring the Selkies svc-xorg logic.
# The custom LinuxServer Xvfb binary (overlaid in the Docker build) supports -vfbdevice,
# which connects the virtual framebuffer to the GPU's DRM device and enables DRI3
# hardware-accelerated rendering. Without this, Chrome sees software GL only and
# disables VAAPI. DISABLE_DRI3 must be exactly "false" (string) for DRI3 to stay active.
VFBCOMMAND=""
# Skip auto-selection on NVIDIA hosts: the LinuxServer -vfbdevice path targets Intel/AMD DRM render nodes, and binding it to an NVIDIA render node is unsupported,
# so we leave it off here (DRINODE below can still force it explicitly when an operator knows their setup needs it).
if [ -e /dev/dri/renderD128 ] && ! which nvidia-smi > /dev/null 2>&1; then
  VFBCOMMAND="-vfbdevice /dev/dri/renderD128"
fi
if [ -n "${DRINODE}" ]; then
  VFBCOMMAND="-vfbdevice ${DRINODE}"
fi
if [ "${DISABLE_DRI3}" != "false" ]; then
  VFBCOMMAND=""
fi

# Ensure the DRI render node is accessible.
if [ -e /dev/dri/renderD128 ]; then
  chmod g+rw /dev/dri/renderD128 2>/dev/null || true
fi

# Start Xvfb with GLX extensions and optional DRI3 GPU device backing.
echo "Starting Xvfb..."
Xvfb ${DISPLAY} \
  -screen 0 ${SCREEN_WIDTH}x${SCREEN_HEIGHT}x${SCREEN_DEPTH} \
  -dpi 96 \
  +extension COMPOSITE \
  +extension DAMAGE \
  +extension GLX \
  +extension RANDR \
  +extension RENDER \
  +extension MIT-SHM \
  +extension XFIXES \
  +extension XTEST \
  +iglx \
  +render \
  -nolisten tcp \
  -ac \
  -noreset \
  -shmem \
  ${VFBCOMMAND} &
XVFB_PID=$!
sleep 2

# Verify that Xvfb started successfully.
if ! kill -0 $XVFB_PID 2>/dev/null; then
  echo "ERROR: Xvfb failed to start."
  exit 1
fi
echo "Xvfb started successfully (DRI3: ${VFBCOMMAND:-disabled})."

# Start x11vnc (VNC server for the virtual display).
echo "Starting x11vnc..."
if [ -f /root/.vnc/passwd ]; then
  # Use an existing VNC password file if one has been configured.
  x11vnc -display ${DISPLAY} -forever -shared -rfbauth /root/.vnc/passwd -rfbport ${VNC_PORT} -quiet &
else
  # No existing password file. If NOVNC_PASSWORD is set, create one from the environment variable. Otherwise, run without authentication.
  if [ -n "$NOVNC_PASSWORD" ]; then
    x11vnc -storepasswd "$NOVNC_PASSWORD" /root/.vnc/passwd
    x11vnc -display ${DISPLAY} -forever -shared -rfbauth /root/.vnc/passwd -rfbport ${VNC_PORT} -quiet &
  else
    echo "WARNING: Screen sharing through VNC and noVNC is running with no password. Set NOVNC_PASSWORD to require one."
    x11vnc -display ${DISPLAY} -forever -shared -nopw -rfbport ${VNC_PORT} -quiet &
  fi
fi
X11VNC_PID=$!
sleep 1

# Verify that x11vnc started successfully.
if ! kill -0 $X11VNC_PID 2>/dev/null; then
  echo "ERROR: x11vnc failed to start."
  exit 1
fi
echo "x11vnc started successfully."

# Start noVNC (web-based VNC client).
echo "Starting noVNC..."
/usr/share/novnc/utils/novnc_proxy --vnc localhost:${VNC_PORT} --listen ${NOVNC_PORT} &
NOVNC_PID=$!
sleep 1

# Verify that noVNC started successfully.
if ! kill -0 $NOVNC_PID 2>/dev/null; then
  echo "ERROR: noVNC failed to start."
  exit 1
fi
echo "noVNC started successfully."

echo ""
echo "=============================================="
echo "  noVNC available at: http://localhost:${NOVNC_PORT}/vnc.html"
echo "  PrismCast UI at:    http://localhost:${PORT:-5589}"
echo "=============================================="
echo ""

# Start PrismCast in the background. PrismCast logs to a file by default.
echo "Starting PrismCast..."

# Ensure the data directory exists before PrismCast starts writing to it.
mkdir -p "$DATA_DIR"

# Create a custom Chrome data directory if specified. PrismCast creates this internally, but the parent path must exist for Docker volume mounts to work.
if [ -n "$PRISMCAST_CHROME_DATA_DIR" ]; then
  mkdir -p "$PRISMCAST_CHROME_DATA_DIR"
fi

# Launch PrismCast, forwarding any command-line arguments from docker run.
prismcast "$@" &
PRISMCAST_PID=$!

# Wait for PrismCast to create its log file (up to 10 seconds).
for i in {1..20}; do
  if [ -f "$LOGFILE" ]; then
    break
  fi
  sleep 0.5
done

# Tail the log file to stdout so that Portainer and docker logs can display PrismCast output. We use -n 0 to skip existing log entries and only show new ones.
if [ -f "$LOGFILE" ]; then
  tail -n 0 -f "$LOGFILE" &
  TAIL_PID=$!
fi

# Wait for PrismCast to exit.
wait $PRISMCAST_PID
EXIT_CODE=$?

# Clean up the tail process if it was started.
if [ -n "$TAIL_PID" ]; then
  kill $TAIL_PID 2>/dev/null || true
fi

exit $EXIT_CODE
