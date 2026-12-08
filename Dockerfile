# PrismCast Docker image. Published to ghcr.io/hjdhjd/prismcast on each release.
# docker pull ghcr.io/hjdhjd/prismcast:latest
FROM lscr.io/linuxserver/xvfb:debiantrixie AS xvfb

FROM debian:trixie-slim

# Prevent interactive prompts during package installation.
ENV DEBIAN_FRONTEND=noninteractive

# Install system dependencies, Chrome dependencies, x11vnc, and noVNC.
RUN apt-get update && apt-get install -y \
    # Basic utilities.
    curl \
    wget \
    gnupg \
    ca-certificates \
    # Xvfb and X11 utilities (standard Xvfb installed here for deps; overridden below by custom build).
    xvfb \
    x11vnc \
    x11-xkb-utils \
    xfonts-100dpi \
    xfonts-75dpi \
    xfonts-scalable \
    x11-apps \
    xauth \
    # noVNC for web-based VNC access.
    novnc \
    # Chrome dependencies.
    libasound2t64 \
    libatk1.0-0 \
    libatk-bridge2.0-0 \
    libc6 \
    libcairo2 \
    libcups2 \
    libdbus-1-3 \
    libdrm2 \
    libexpat1 \
    libfontconfig1 \
    libgbm1 \
    libgdk-pixbuf-2.0-0 \
    libglib2.0-0 \
    libgtk-3-0 \
    libnspr4 \
    libnss3 \
    libpango-1.0-0 \
    libpangocairo-1.0-0 \
    libstdc++6 \
    libx11-6 \
    libx11-xcb1 \
    libxcb1 \
    libxcomposite1 \
    libxcursor1 \
    libxdamage1 \
    libxext6 \
    libxfixes3 \
    libxi6 \
    libxkbcommon0 \
    libxrandr2 \
    libxrender1 \
    libxss1 \
    libxtst6 \
    lsb-release \
    xdg-utils \
    # Fonts for proper rendering.
    fonts-liberation \
    fonts-ipafont-gothic \
    fonts-wqy-zenhei \
    fonts-thai-tlwg \
    fonts-freefont-ttf \
    # Process management.
    procps \
    && rm -rf /var/lib/apt/lists/*

# Install Node.js 22.x via nodesource.
RUN curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y nodejs \
    && rm -rf /var/lib/apt/lists/*

# Install Google Chrome. Chromium is not supported - PrismCast requires Google Chrome for its capture extension.
RUN wget -q -O /tmp/google-chrome.deb https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb \
    && apt-get update \
    && apt-get install -y /tmp/google-chrome.deb \
    && rm /tmp/google-chrome.deb \
    && rm -rf /var/lib/apt/lists/*

# Install Intel VA-API libraries for hardware-accelerated video decoding.
RUN sed -i 's/^Components: main$/Components: main contrib non-free non-free-firmware/' /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y \
    libva2 \
    libva-drm2 \
    libva-glx2 \
    libgl1-mesa-dri \
    libxshmfence1 \
    mesa-va-drivers \
    mesa-vulkan-drivers \
    libvulkan1 \
    i965-va-driver \
    intel-media-va-driver \
    vainfo \
    && rm -rf /var/lib/apt/lists/*

# Install PrismCast globally from npm. A release build passes the version its tag names, so the image always holds the version it is tagged with, and a version the
# registry does not serve fails the build rather than packaging the release before it. A build that passes none installs the latest release.
ARG PRISMCAST_VERSION=latest
RUN npm install -g prismcast@${PRISMCAST_VERSION}

# Install the Chrome wrapper that passes --no-sandbox for container environments and enables Intel VA-API hardware video encoding.
COPY docker/chrome-no-sandbox.sh /usr/local/bin/chrome-no-sandbox
RUN chmod +x /usr/local/bin/chrome-no-sandbox

# Copy the startup script into the container.
COPY docker/entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

# Create the VNC password directory. Users can mount a password file here for authenticated VNC access.
RUN mkdir -p /root/.vnc

# Overlay the LinuxServer custom Xvfb (with DRI3/DRM -vfbdevice support) over the standard Debian binary.
COPY --from=xvfb / /

# Set environment variables for the virtual display, Chrome binary, and Puppeteer.
ENV DISPLAY=:99
ENV CHROME_BIN=/usr/local/bin/chrome-no-sandbox
ENV PRISMCAST_CONTAINER=1
ENV PUPPETEER_SKIP_CHROMIUM_DOWNLOAD=true
ENV XDG_RUNTIME_DIR=/tmp/runtime-root
ENV LIBVA_DRIVER_NAME=iHD
ENV DISABLE_ZINK=false
ENV DISABLE_DRI3=false

# Data persistence. Mount a volume at the data directory to preserve configuration, Chrome profile, and logs across container recreations:
#   docker run -v prismcast-data:/root/.prismcast ...
# Custom directories are supported via PRISMCAST_DATA_DIR, PRISMCAST_CHROME_DATA_DIR, and PRISMCAST_LOG_FILE environment variables.

# Expose the TCP ports the container serves.
# 5589 - PrismCast web UI and streaming.
# 5900 - VNC server for direct VNC client access.
# 6080 - noVNC web interface for browser-based Chrome access.
# 5004 - HDHomeRun emulation.
# HDHomeRun LAN discovery additionally binds UDP 65001. It is intentionally not EXPOSEd because the broadcast-based discovery does not traverse Docker's bridge
# NAT... clients that rely on auto-discovery (Plex, Channels DVR) need host networking for that path to work.
EXPOSE 5589 5900 6080 5004

# Health check verifies that the PrismCast web server is responding.
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s \
    CMD wget -q --spider http://localhost:5589/health || exit 1

# Use the entrypoint script to start Xvfb, x11vnc, noVNC, and PrismCast.
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
