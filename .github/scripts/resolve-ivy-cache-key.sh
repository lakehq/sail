#!/usr/bin/env bash
set -euo pipefail

: "${CACHE_PREFIX:?CACHE_PREFIX must be set}"
MATCHED_KEY="${MATCHED_KEY:-}"

has_delta=false
has_hms=false

if compgen -G "$HOME/.ivy2/jars/*delta-spark*.jar" >/dev/null || compgen -G "$HOME/.ivy2.5.2/jars/*delta-spark*.jar" >/dev/null; then
  has_delta=true
fi

if compgen -G "$HOME/.ivy2/jars/*iceberg-spark-runtime*.jar" >/dev/null || compgen -G "$HOME/.ivy2.5.2/jars/*iceberg-spark-runtime*.jar" >/dev/null; then
  has_hms=true
fi

profile=""
if [ "$has_delta" = true ] && [ "$has_hms" = true ]; then
  profile="delta-hms"
elif [ "$has_delta" = true ]; then
  profile="delta"
elif [ "$has_hms" = true ]; then
  profile="hms"
fi

if [ -n "$profile" ] && [ "$MATCHED_KEY" != "${CACHE_PREFIX}-delta-hms" ] && [ "$MATCHED_KEY" != "${CACHE_PREFIX}-${profile}" ]; then
  echo "save=true"
  echo "key=${CACHE_PREFIX}-${profile}"
else
  echo "save=false"
fi
