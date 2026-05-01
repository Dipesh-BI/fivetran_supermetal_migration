#!/bin/bash
curl -v \
  -H "CF-Access-Client-Id: 3dcfc2f84bc31c5c8aafb8a81f5b2c3c.access" \
  -H "CF-Access-Client-Secret: e16705a43f641cb3266f7f782b67192ea030c0217d1137c798d5d657ccdae0f5" \
  -H "Authorization: Bearer CARS242026-DP_TEAM" \
  "https://supermetal-mongo.cars24.team/api/v1/connectors"
