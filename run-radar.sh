#!/bin/sh
cd "$HOME/radar-sentinel" || exit 1
BOX_UPLOAD_URL=http://sprite.internal/v1/gateway/box/YOUR_CONNECTION_ID/upload/files/content \
BOX_FOLDER_ID=0 \
RADAR_FEED_URL=https://fly.io/changelog.xml \
python3 agent.py run
