#!/bin/bash
# Downloads the (public) release files of a GitHub release with curl, verifies their checksums and uploads them to S3.
# The jar and zip (with their .sha256 files) go to the bucket root; the CycloneDX JSON SBOM and its .sha256 go to the SBOM prefix.
#
# Usage: upload-release-to-s3.sh <version>
#
# Environment overrides (useful for testing):
#   S3_BUCKET       destination, default s3://dist.neo4j.org
#   S3_SBOM_PREFIX  SBOM destination inside the bucket, default sbom/neo4j-kafka-connector/cyclonedx/
#   S3_ACL          default public-read
#   AWS_EXTRA_ARGS  extra flags for `aws s3 cp`, e.g. --dryrun
set -euo pipefail

VERSION="${1:?usage: $0 <version>}"
BUCKET="${S3_BUCKET:-s3://dist.neo4j.org}"
BUCKET="${BUCKET%/}"
SBOM_PREFIX="${S3_SBOM_PREFIX:-sbom/neo4j-kafka-connector/cyclonedx/}"
SBOM_PREFIX="${SBOM_PREFIX#/}"
SBOM_PREFIX="${SBOM_PREFIX%/}/"
ACL="${S3_ACL:-public-read}"
AWS_EXTRA_ARGS="${AWS_EXTRA_ARGS:-}"
NAME="neo4j-kafka-connect-neo4j-${VERSION}"
SBOM="${NAME}-sbom-cyclonedx.json"

WORKDIR=$(mktemp -d)
trap 'rm -rf "$WORKDIR"' EXIT

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

BASE_URL="https://github.com/neo4j/neo4j-kafka-connector/releases/download/${VERSION}"

# Files uploaded to the bucket root
DIST_FILES=(
  "${NAME}.jar" "${NAME}.jar.sha256"
  "${NAME}.zip" "${NAME}.zip.sha256"
)
# Files uploaded to the SBOM prefix
SBOM_FILES=("${SBOM}" "${SBOM}.sha256")
FILES=("${DIST_FILES[@]}" "${SBOM_FILES[@]}")

echo "Downloading release files from GitHub release ${VERSION}"
for f in "${FILES[@]}"; do
  curl --fail --silent --show-error --location --retry 3 \
    --output "$WORKDIR/$f" "${BASE_URL}/$f"
done

for f in "${FILES[@]}"; do
  [[ "$f" == *.sha256 ]] && continue
  expected=$(cut -d' ' -f1 "$WORKDIR/$f.sha256")
  actual=$(sha256 "$WORKDIR/$f")
  if [ "$expected" != "$actual" ]; then
    echo "CHECKSUM MISMATCH: $f (expected $expected, got $actual)" >&2
    exit 1
  fi
  echo "checksum ok: $f"
done

for f in "${DIST_FILES[@]}"; do
  echo "Uploading ${f} to ${BUCKET}/ (acl: ${ACL})"
  aws s3 cp "$WORKDIR/$f" "${BUCKET}/" --acl "$ACL" $AWS_EXTRA_ARGS
done

for f in "${SBOM_FILES[@]}"; do
  echo "Uploading ${f} to ${BUCKET}/${SBOM_PREFIX} (acl: ${ACL})"
  aws s3 cp "$WORKDIR/$f" "${BUCKET}/${SBOM_PREFIX}" --acl "$ACL" $AWS_EXTRA_ARGS
done
