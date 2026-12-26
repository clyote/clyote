# Third-party notices

The release builder appends the locked Cargo package inventory and the license and notice files distributed with those crates. Each release image and binary archive carries the resulting `THIRD_PARTY_NOTICES`.

## DuckDB and the C++ standard library

The released `clyote` has DuckDB compiled into it from its source (`deploy/build-duckdb.sh`). The release
builder appends DuckDB's license and those of the third-party code in its source tree.

The Linux executables also hold the GNU C++ standard library (libstdc++) of the Debian image that
builds them, linked statically. It is Copyright the Free Software Foundation, licensed under the GNU
General Public License version 3 or later with the GCC Runtime Library Exception 3.1
(<https://www.gnu.org/licenses/gcc-exception-3.1.html>), which permits distributing a program that
links it under the program's own terms.
