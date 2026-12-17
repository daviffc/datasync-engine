#!/bin/sh
# Maven Wrapper launcher (POSIX shell).
#
# Downloads the Maven distribution declared in .mvn/wrapper/maven-wrapper.properties
# into ${MAVEN_USER_HOME:-$HOME/.m2}/wrapper/dists on first use, then runs it.
# Optional property distributionSha256Sum enables checksum verification.
set -eu

BASE_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd -P)
PROPS="$BASE_DIR/.mvn/wrapper/maven-wrapper.properties"

if [ ! -f "$PROPS" ]; then
  echo "mvnw: missing $PROPS" >&2
  exit 1
fi

prop() {
  sed -n "s/^[[:space:]]*$1[[:space:]]*=[[:space:]]*//p" "$PROPS" | tr -d '\r' | tail -n 1
}

DIST_URL=$(prop distributionUrl)
DIST_SHA=$(prop distributionSha256Sum)
if [ -z "$DIST_URL" ]; then
  echo "mvnw: distributionUrl is not set in $PROPS" >&2
  exit 1
fi

DIST_FILE=${DIST_URL##*/}
DIST_NAME=${DIST_FILE%-bin.*}
WRAPPER_HOME=${MAVEN_USER_HOME:-$HOME/.m2}/wrapper/dists/$DIST_NAME
MAVEN_HOME_DIR=$WRAPPER_HOME/$DIST_NAME

if [ ! -x "$MAVEN_HOME_DIR/bin/mvn" ]; then
  mkdir -p "$WRAPPER_HOME"
  TMP_DIR=$(mktemp -d "$WRAPPER_HOME/tmp.XXXXXX")
  echo "mvnw: downloading $DIST_URL" >&2
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL -o "$TMP_DIR/$DIST_FILE" "$DIST_URL"
  elif command -v wget >/dev/null 2>&1; then
    wget -q -O "$TMP_DIR/$DIST_FILE" "$DIST_URL"
  else
    echo "mvnw: curl or wget is required to download Maven" >&2
    rm -rf "$TMP_DIR"
    exit 1
  fi

  if [ -n "$DIST_SHA" ]; then
    if command -v sha256sum >/dev/null 2>&1; then
      ACTUAL_SHA=$(sha256sum "$TMP_DIR/$DIST_FILE" | cut -d' ' -f1)
    else
      ACTUAL_SHA=$(shasum -a 256 "$TMP_DIR/$DIST_FILE" | cut -d' ' -f1)
    fi
    if [ "$ACTUAL_SHA" != "$DIST_SHA" ]; then
      echo "mvnw: SHA-256 mismatch for $DIST_FILE" >&2
      rm -rf "$TMP_DIR"
      exit 1
    fi
  fi

  case "$DIST_FILE" in
    *.zip) unzip -q "$TMP_DIR/$DIST_FILE" -d "$TMP_DIR" ;;
    *) tar -xzf "$TMP_DIR/$DIST_FILE" -C "$TMP_DIR" ;;
  esac
  rm -rf "$MAVEN_HOME_DIR"
  mv "$TMP_DIR/$DIST_NAME" "$MAVEN_HOME_DIR"
  rm -rf "$TMP_DIR"
fi

exec "$MAVEN_HOME_DIR/bin/mvn" "$@"
