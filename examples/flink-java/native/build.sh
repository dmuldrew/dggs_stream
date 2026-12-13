#!/usr/bin/env bash
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
OUT_PATH="${1:-}"

if [[ -z "${JAVA_HOME:-}" ]]; then
    if [[ "$(uname -s)" == "Darwin" ]]; then
        # /usr/bin/javac is Apple's launcher stub; java_home finds the installed JDK.
        JAVA_HOME="$(/usr/libexec/java_home)"
    else
        JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
    fi
fi

OS="$(uname -s)"
if [[ "$OS" == "Darwin" ]]; then
    EXT="dylib"
    PLAT_INC="$JAVA_HOME/include/darwin"
    SHARED_FLAGS=(-dynamiclib)
else
    EXT="so"
    PLAT_INC="$JAVA_HOME/include/linux"
    SHARED_FLAGS=(-shared -fPIC)
fi

if [[ -z "$OUT_PATH" ]]; then
    OUT_PATH="$HERE/libdggs_flink_jni.$EXT"
fi

gcc -O3 -std=c11 -Wall -Wextra -Werror \
    "${SHARED_FLAGS[@]}" \
    -I"$JAVA_HOME/include" \
    -I"$PLAT_INC" \
    "$HERE/dggs_flink_jni.c" \
    -ldl -lpthread \
    -o "$OUT_PATH"

echo "Built $OUT_PATH"
