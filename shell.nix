{ pkgs ? import <nixpkgs> {} }:

# JDK 25 is required by ducktape (Panama FFM, JDK 22+).
# DuckDB 1.5.x is required by ducktape and by tmducken 1.5.5-01.
pkgs.mkShell {
  buildInputs = [ pkgs.duckdb.lib pkgs.openjdk25 ];

  shellHook = ''
    # ducktape reads DUCKDB_HOME; tmducken/quanta read DUCKDB_LIB_DIR.
    # Keep both pointing at the same shared library so both backends can
    # run in the same JVM during the performance comparison.
    export DUCKDB_LIB_DIR=${pkgs.duckdb.lib}/lib
    export DUCKDB_HOME=${pkgs.duckdb.lib}/lib
    export LD_LIBRARY_PATH=${pkgs.duckdb.lib}/lib:$LD_LIBRARY_PATH

    export JAVA_HOME=${pkgs.openjdk25}
    export JAVA_CMD=$JAVA_HOME/bin/java
    export PATH=$JAVA_HOME/bin:$PATH

    echo "DuckDB lib at $DUCKDB_LIB_DIR (${pkgs.duckdb.version})"
    echo "DuckDB shared lib: $DUCKDB_LIB_DIR/libduckdb.so"
    echo "Java: $(java -version 2>&1 | head -n 1)"
  '';
}