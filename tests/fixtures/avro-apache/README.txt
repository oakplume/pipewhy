Avro interoperability fixtures
==============================

The four object containers encode three records with field IDs assigned by the
test: (-1, "café"), (2, null), and (0, "e" followed by combining acute).
The writer schema is the flat record named Orders with a long id and a
["null", "string"] label. Expected values were specified independently of the
decoders under test. Sync markers are part of each fixed fixture.

java-orders-null.avro and java-orders-deflate.avro were generated with the
Apache Avro 1.12.2 Java avro-tools fromjson command and explicit null/deflate
codecs. The official Maven avro-tools JAR used for generation had SHA-256
6220e8bc089aaf917cdad4cd358bd651fc0394c0e5ddb8b36da402012c294a68.

orders-null.avro and orders-deflate.avro were generated with Apache's Python
avro 1.12.2 DataFileWriter. The Python deflate file exercises its three-byte
Adler-32-prefix compatibility case; the Java file uses a raw deflate stream.
The records and schema are original test data. These artifacts were generated for
this project; no external data file is redistributed.

SHA-256:
8235755b5fd9fba0129f8a0c8d7ab3ce6142bc03de9131a9980bb8caeda5a8c1  java-orders-null.avro
c871da9cfa45ca331cff442e90386f31aa4ea92d0c96065315e3ba8ad38d29b2  java-orders-deflate.avro
e4713a92115e7fbbb8dc52c6c3705ba1c6a05b5c356b1794f98f83091a26aac0  orders-null.avro
cf633b4d4a095c67e708d1e6af0cbfcff49633890a4488c1b4e85511528bed43  orders-deflate.avro
