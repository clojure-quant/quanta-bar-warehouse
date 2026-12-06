#!/usr/bin/env bash

ARCHNAME="linux-amd64"
if [ "$(uname)" == "Darwin" ]; then
    ARCHNAME="osx-universal"
fi
echo $ARCHNAME

if [ ! -e binaries ]; then
    wget https://github.com/duckdb/duckdb/releases/download/v1.5.2/libduckdb-$ARCHNAME.zip
    unzip libduckdb-$ARCHNAME.zip -d binaries
    rm libduckdb-$ARCHNAME.zip
fi

export DUCKDB_HOME="$(pwd)/binaries"
export DUCKDB_LIB_DIR="$(pwd)/binaries"
export LD_LIBRARY_PATH="$(pwd)/binaries:$LD_LIBRARY_PATH"