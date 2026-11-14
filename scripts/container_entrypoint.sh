#!/bin/sh
set -eu
mkdir -p /project/.runtime/tmp /project/.cache /project/data/spark
export TMPDIR=/project/.runtime/tmp
export TMP=/project/.runtime/tmp
export TEMP=/project/.runtime/tmp
export XDG_CACHE_HOME=/project/.cache
export MPLCONFIGDIR=/project/.cache/matplotlib
export PROJ_USER_WRITABLE_DIRECTORY=/project/.cache/proj
export PROJ_NETWORK=OFF
exec "$@"
