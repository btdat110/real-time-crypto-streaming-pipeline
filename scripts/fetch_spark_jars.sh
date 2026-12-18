#!/bin/bash
# Downloads the jars listed in spark/jars.sha256 into spark/jar-cache/ and
# verifies their SHA-256. The Spark image build takes jars from that directory
# when they match, so rebuilds (locally and in CI, where the directory is
# restored from the Actions cache) do not hit Maven Central, which rate-limits
# shared CI runner IPs with HTTP 429.
#
# Jars already present with the right checksum are skipped. Safe to re-run.
set -euo pipefail

cd "$(dirname "$0")/.."
CACHE_DIR=spark/jar-cache
MAVEN=https://repo1.maven.org/maven2
mkdir -p "$CACHE_DIR"

if command -v sha256sum >/dev/null; then
    sha256() { sha256sum "$1" | cut -d' ' -f1; }
else
    sha256() { shasum -a 256 "$1" | cut -d' ' -f1; }
fi

# Retries with exponential backoff (10s, 20s, ... 160s, about 5 minutes in
# total): a 429 from Maven Central usually clears within a few minutes.
download() {
    local url="$1" out="$2" delay=10 attempt
    for attempt in 1 2 3 4 5 6; do
        if curl -fsSL --retry 2 --retry-connrefused "$url" -o "$out.part"; then
            mv "$out.part" "$out"
            return 0
        fi
        rm -f "$out.part"
        if [ "$attempt" -lt 6 ]; then
            echo "  download failed (attempt $attempt), retrying in ${delay}s" >&2
            sleep "$delay"
            delay=$((delay * 2))
        fi
    done
    return 1
}

grep -v '^#' spark/jars.sha256 | grep . | while read -r sha path; do
    file="$CACHE_DIR/$(basename "$path")"
    if [ -f "$file" ] && [ "$(sha256 "$file")" = "$sha" ]; then
        echo "cached     $(basename "$path")"
        continue
    fi
    echo "fetching   $(basename "$path")"
    download "$MAVEN/$path" "$file"
    actual="$(sha256 "$file")"
    if [ "$actual" != "$sha" ]; then
        echo "checksum mismatch for $file: expected $sha, got $actual" >&2
        rm -f "$file"
        exit 1
    fi
done
