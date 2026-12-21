#!/bin/bash
# Sign the PyInstaller onedir build and submit the exact ZIP we will publish.
set -euo pipefail

archive="dist/parallel-cli-${1:?expected platform}.zip"
: "${MACOS_CERTIFICATE_BASE64:?missing Developer ID Application certificate}"
: "${MACOS_CERTIFICATE_PASSWORD:?missing certificate password}"
: "${APPLE_TEAM_ID:?missing Apple team ID}"
: "${APPLE_API_KEY_BASE64:?missing App Store Connect private key}"
: "${APPLE_API_KEY_ID:?missing key ID}"
: "${APPLE_API_ISSUER_ID:?missing issuer ID}"

work=$(mktemp -d)
keychain="$work/signing.keychain-db"
cleanup() {
  security delete-keychain "$keychain" || true
  rm -rf "$work"
}
trap cleanup EXIT

password=$(openssl rand -hex 32)
security create-keychain -p "$password" "$keychain"
security unlock-keychain -p "$password" "$keychain"
printf '%s' "$MACOS_CERTIFICATE_BASE64" | base64 -D > "$work/cert.p12"
security import "$work/cert.p12" -k "$keychain" -P "$MACOS_CERTIFICATE_PASSWORD" -T /usr/bin/codesign
security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$password" "$keychain"
identity=$(security find-identity -v -p codesigning "$keychain" |
  awk -v team="($APPLE_TEAM_ID)" '/"Developer ID Application: / && index($0, team) {print $2}')
if [[ ! "$identity" =~ ^[[:xdigit:]]{40}$ ]]; then
  echo "Expected one valid Developer ID Application identity for $APPLE_TEAM_ID" >&2
  exit 1
fi

sign() {
  codesign --force --keychain "$keychain" --sign "$identity" --options runtime --timestamp "$1"
}

# Sign native extensions and libraries before their enclosing frameworks.
find dist/parallel-cli/_internal -depth \( -type f -o -name '*.framework' \) -print0 |
  while IFS= read -r -d '' path; do
    if [[ "$path" == *.framework || $(file -b "$path") == *Mach-O* ]]; then
      sign "$path"
    fi
  done
sign dist/parallel-cli/parallel-cli

# Preserve framework symlinks when packaging the signed bundle.
ditto -c -k --norsrc --keepParent dist/parallel-cli "$archive"
printf '%s' "$APPLE_API_KEY_BASE64" | base64 -D > "$work/key.p8"
xcrun notarytool submit "$archive" --wait --timeout 30m --output-format json \
  --key "$work/key.p8" --key-id "$APPLE_API_KEY_ID" --issuer "$APPLE_API_ISSUER_ID" |
  tee "$work/result.json"
jq -e '.status == "Accepted"' "$work/result.json"
shasum -a 256 "$archive" | awk '{printf "%s", $1}' > "$archive.sha256"
