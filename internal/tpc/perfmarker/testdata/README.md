# Performance-marker golden streams

Each `*.stream` file is one TPC `202` body: `Perf Marker` blocks and a
terminal line. The matching `*.json` file is the parse this package
must produce. The streams use only fields those servers or the HTTP TPC
spec actually write.

Line endings in the files are LF. StoRM's `String.format` `%n` is LF on
Linux. A separate test rewrites the same bytes with CRLF.

## Sources

Parser behaviour follows davix `monitorPerformanceMarkers` and
`PerformanceData::totalTransferred` (bytes are the latest value of each
stripe, then summed), and gfal2's IPv4/IPv6 callback:

- https://github.com/cern-fts/davix/blob/devel/src/modules/copy/copy.cpp
- https://github.com/cern-fts/davix/blob/devel/src/modules/copy/perfmarker.cpp
- https://github.com/cern-fts/gfal2/blob/master/src/plugins/http/gfal_http_copy.cpp

davix classifies the first `RemoteConnections` entry. An address in
brackets is IPv6. `net.ParseIP` treats an IPv4-mapped address as IPv4,
which is what the HTTP TPC spec requires. davix's `getIPType` returns
IPv6 for every bracketed address; this package follows the spec and
design §2.2 instead of that bug.

The reported tokens are `ipv4` and `ipv6`, the values FTS stores in
`ipver` (`Transfer::IPverToIPv6String`). An empty value means no
classifiable address was seen; the COPY engine reports that as
`unknown`. gfal2 emits the events `IPV4` and `IPV6` for the same fact.
The bracketed form `tcp:[addr]:port` is the RemoteConnections grammar,
not the version token.

### xrootd-5.9.9-pull.stream, xrootd-5.9.9-push.stream

Captured from XRootD 5.9.9 (`xrootd-5.9.9-1.el9` on the stable
EL9 repo) during `make integration`. Pull is a COPY sent to the
destination while the source was a rate-limited HTTPS proxy in front
of the other server. Push is a COPY sent to the source. Both bodies
are the 202 stream the server wrote, including a marker whose
`Stripe Bytes Transferred` is 0 and then `success: Created` with no
trailing newline. The pull stream's `RemoteConnections` value is the
`tcp:<addr>:<port>` form `GetConnectionDescription` writes; the
address is the integration bridge address from that capture. Push
omitted `RemoteConnections`.

### xrootd.stream

Single-stream marker from `TPCHandler::SendPerfMarker` (`\n`, no
indent, `RemoteConnections` only when
`State::GetConnectionDescription` is non-empty). The numbers are the
example in `src/XrdHttpTpc/README.md`. The connection is the IPv4 form
that `GetConnectionDescription` writes (`tcp:<addr>:<port>`).

- https://github.com/xrootd/xrootd/blob/master/src/XrdHttpTpc/XrdHttpTpcTPC.cc
- https://github.com/xrootd/xrootd/blob/master/src/XrdHttpTpc/XrdHttpTpcState.cc
- https://github.com/xrootd/xrootd/blob/master/src/XrdHttpTpc/README.md

### xrootd-failure.stream, xrootd-aborted.stream

Terminal lines copied from that README:

```
failure: Network connection unexpectedly closed.
aborted: Transfer took too long.
```

The current `generateClientErr` path writes `failure:` rather than
`aborted:`. The README still defines `aborted:`, and davix accepts it.

### xrootd-client-err.stream

The suffix is the text `TPCHandler::generateClientErr` always appends:
`, local=<path>, remote=<url>`. The status code and quoted error are
the same shape as that function's remote-failure branch. `/tmp/a` and
`https://example/b` stand in for the local and remote paths; they are
not a captured transfer.

### Terminal lines without a tight colon

`terminal-success-space.stream` (`success Created`),
`terminal-success-spaced-colon.stream` (`success : Created`),
`terminal-failure-space.stream` (`failure disk full`),
`terminal-failure-spaced-colon.stream` (`failure : disk full`), and
`terminal-aborted-space.stream` (`aborted Transfer took too long.`)
are the prefix forms davix accepts and the writers above do not emit.
A longer token such as `successful` is not a terminal.

### dcache.stream

Captured from a dCache 9.2.3 COPY, including the indented proprietary
keys (`State`, `State description`, `Stripe Start Time`, `Stripe Last
Transferred`, `Stripe Transfer Time`, `Stripe Status`):

https://github.com/dCache/dcache/issues/7441

The writer is `RemoteTransferHandler.sendMarker`. Four-space indent and
`RemoteConnections: tcp:` plus Guava `InetAddresses.toUriString` match
that method. Unknown keys are ignored.

- https://github.com/dCache/dcache/blob/master/modules/dcache-webdav/src/main/java/org/dcache/webdav/transfer/RemoteTransferHandler.java

### storm.stream

`TransferStatus.asPerfMarker` for an in-progress pull, then `done()`.
The clock, byte count, and socket come from `TransferStatsTest`:
`2021-01-01T00:00:01Z`, 900 bytes, and the IPv6 pull socket
`fc00::2` port 8443 to local `fc00::1` port 12345. Java
`InetAddress.getHostAddress` expands that to `fc00:0:0:0:0:0:0:2`.
`Connection:` is StoRM's extension and is not interpreted.

- https://github.com/italiangrid/storm-webdav/blob/master/src/main/java/org/italiangrid/storm/webdav/tpc/transfer/TransferStatus.java
- https://github.com/italiangrid/storm-webdav/blob/master/src/test/java/org/italiangrid/storm/webdav/test/tpc/TransferStatsTest.java

`done()` writes `success: Created` with no trailing newline. This file
has a trailing LF so it is a normal text file. The parser accepts the
terminal line without one.

### eos.stream

EOS HTTP TPC is XRootD's `XrdHttpTpc` plugin, so the bytes are the
multi-stream example in `SendPerfMarker`'s comment (the spec's
`RemoteConnections` list). The first entry is IPv4, which is the one
davix classifies.

- https://github.com/xrootd/xrootd/blob/master/src/XrdHttpTpc/XrdHttpTpcTPC.cc
- http://eos-docs.web.cern.ch/eos-docs/configuration/http_tpc.html

### dpm.stream

DPM and DynaFed share the `lcgdm-dav` frontend. The block is the example
in the HTTP TPC spec. The terminal line is the legacy `Success` form,
which DPM emitted until 1.13.0. `Failed:` (until 1.13.1) is covered by
a unit test rather than a captured message.

- https://twiki.cern.ch/twiki/bin/view/LCG/HttpTpcTechnical
- https://indico.cern.ch/event/776832/contributions/3378511/attachments/1862155/3060730/StatusDPM2019.pdf
