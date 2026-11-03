Local format source boundary
============================

This page describes the development source tree. The published ``0.1.0.dev0``
package predates the local source boundary and CSV reader APIs described here.

``pipewhy.formats.verified_local_file(path, sha256_hex=digest, byte_limit=limit)``
opens a regular local file under an explicit lowercase SHA-256 content identity.
The positive byte limit applies to the source and to reads through the returned
binary handle. The context manager owns and closes the handle, checks the content
and file identity before use, and verifies them again on successful exit.

An exception in the caller propagates and closes the handle. A mismatched digest,
changed file, replacement path, unsupported source or exceeded limit fails rather
than reporting a successful read. The check detects accidental changes; it does
not authenticate a producer or guarantee an atomic snapshot against an adversary.
The expected digest must come from the caller's source-version evidence.
``LocalSourceError.reason`` distinguishes invalid configuration, unsupported
sources, byte limits, version mismatches, changed sources and prematurely closed
handles. Filesystem I/O errors remain explicit exceptions.

This boundary does not parse a format or publish a snapshot. A capture coordinator
must wait for complete parsing and successful context exit before reporting COMPLETE
or publishing a snapshot. Remote object sources require separate adapters and their
own version and consistency guarantees.

CSV record batches
------------------

``pipewhy.formats.iter_csv_batches`` reads an explicitly versioned local file
using a ``CsvSchema`` and ``CsvLimits``. Schemas contain ordered ``CsvField``
definitions with stable field IDs, declared types and explicit null markers.
The header must match the schema. Text, booleans, bounded signed and unsigned
integers, finite decimals, finite binary64 values and supported timestamps are
available. Strict normalization is the default; logical normalization must be
selected explicitly.

The caller supplies limits for source bytes, record bytes, field bytes, field
count, records and words per batch, and total records. An oversized or malformed
record raises ``CsvReadError`` without including its value in the error message.
Source failures retain their specific category in the CSV error reason.
The interpreter's current CSV field limit can be inspected with
``csv_field_character_limit()``. The reader does not change that process-wide
setting.

Batches are provisional until the iterator is fully exhausted and source
verification succeeds. Closing it early is not a complete capture. This reader
does not yet connect CSV files to snapshot publication or remote storage; those
integration steps are separate work.
