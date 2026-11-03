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

``CsvSchema.descriptor`` returns the versioned schema description used to derive
its SHA-256 identity. ``CsvSchema.from_descriptor`` validates and reconstructs
that description, rejecting unknown fields, unsupported versions and invalid
field definitions. Each returned description is independent of the schema object.

The caller supplies limits for source bytes, record bytes, field bytes, field
count, records and words per batch, and total records. An oversized or malformed
record raises ``CsvReadError`` without including its value in the error message.
Source failures retain their specific category in the CSV error reason.
The interpreter's current CSV field limit can be inspected with
``csv_field_character_limit()``. The reader does not change that process-wide
setting.

Batches are provisional until the iterator is fully exhausted and source
verification succeeds. Closing it early is not a complete capture. Remote
storage remains separate work.

Configured local CSV source
---------------------------

``pipewhy.adapters.csv.CsvSource`` binds a caller-selected logical source ID,
local path, schema and limits. ``CsvAdapter`` discovers the configured root and
records dataset without opening the file. Complete discovery therefore means the
configured scope is enumerated; it does not assert that the file is readable.

Reads require the exact lowercase SHA-256 of the requested file bytes. A requested
batch size is an upper bound and is capped by the configured batch limit. The
adapter does not retain historical versions; a caller may supply an older version
only while its exact bytes are still available at the configured path. Source
lineage remains UNKNOWN with an explicit reason. Emitted batches remain provisional
until the iterator completes and verifies its source.

CSV snapshots
-------------

The Python ``scan_source`` API accepts a ``CsvSource`` and an exact source
digest. Once a complete read and verification succeed, the capture records the
number of rows actually observed as both its expected and returned counts; this
is not an independent count supplied by the upstream producer. The capture
stores the schema descriptor and can be reopened without the source file.
Failures discard provisional records and publish an unavailable observation
with an explicit reason. Source lineage remains unknown.

Command-line configuration
--------------------------

Select CSV explicitly and supply the schema and resource limits in the TOML
configuration. Loading the configuration does not open the source file::

   schema_version = 1

   [store]
   path = "snapshots"

   [sources.orders]
   kind = "csv"
   path = "orders.csv"
   source_id = "orders"
   schema = { format = "pipewhy.csv-schema", version = 1, encoding = "utf-8", fields = [{ id = 0, name = "amount", type = "int64", nullable = false, null_markers = [] }] }
   limits = { source_bytes = 4096, record_bytes = 1024, field_bytes = 256, field_count = 16, batch_records = 2, batch_words = 1024, max_records = 100 }

The source version for CSV is the full lowercase SHA-256 digest of the exact
file bytes. For example, obtain it with
``python -c "import hashlib; print(hashlib.sha256(open('orders.csv','rb').read()).hexdigest())"``
and pass the result to ``pipewhy scan orders --config pipewhy.toml
--source-version DIGEST``. The example digest command reads the whole file;
for large files, calculate the same digest with a streaming checksum tool.
PipeWhy verifies the digest while reading and never assumes a filename implies
the format. CSV support uses the Python standard library.
