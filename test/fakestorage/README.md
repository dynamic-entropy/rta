# fakestorage

`fakestorage` is the httptest endpoint the TPC tests drive. It scripts
the active-server replies from design §2.1 and §2.2, and it keeps a
small file store for the HEAD, PUT, DELETE, MKCOL, and PROPFIND calls
around a copy.

`Server.Client` does not follow redirects. HTTP/2 is left off, so a
cancelled COPY closes the TCP connection. That is the only cancel
signal the protocol has.

```go
srv := fakestorage.New(t, fakestorage.Copy("/dst",
    fakestorage.Accepted(),
    fakestorage.Markers(50*time.Millisecond,
        fakestorage.Marker{Bytes: 1024, Remote: "tcp:192.0.2.1:8443"},
        fakestorage.Marker{Bytes: 4096, Remote: "tcp:192.0.2.1:8443"},
    ),
    fakestorage.Success(),
))
// COPY srv.URL + "/dst" with srv.Client.
```

`New` stops the server when the test ends. Pass `fakestorage.TLS()` for
HTTPS. `Server.Client` trusts the httptest certificate, and
`Certificate` returns it.

## Scenario

A scenario is an ordered list of steps bound to a method and a path.

```go
fakestorage.Route(fakestorage.Scenario{
    Method: fakestorage.MethodCopy, // empty matches every method
    Path:   "/dst",                  // empty matches every unmatched path
    Loop:   false,
    Steps:  []fakestorage.Step{fakestorage.Created()},
})
```

`Copy(path, steps...)` is the COPY form of `Route`. A longer path wins
over a shorter one. The first registered route wins a tie. A scenario
runs one request at a time.

Each request runs from the current step until a step finishes the
response. The next request resumes at the following step. `Loop`
restarts at the first step once the cursor is exhausted. A second
request with nothing left gets 500 and the body `scenario exhausted`.
A 202 with no terminal step ends the body there, which the
performance-marker parser reports as a truncated stream.

A client close consumes the step that was in progress and leaves the
rest for the next request. `Stall` followed by `Created` therefore
answers the cancelled attempt with no success line, and the retry with
201.

## Steps

| Step | Response |
| --- | --- |
| `Created()` | 201, empty body. Synchronous success. |
| `NoContent()` | 204, empty body. The other synchronous success. |
| `Status(code, body)` | That status and body. Use 409 and 412 here. |
| `Header(key, value)` | Sets a response header. Must run before the status. |
| `Delay(d)` | Waits. Before `Accepted`, this is a slow 202. |
| `Accepted()` | 202, flushed, body left open. |
| `Marker{...}` | One performance-marker block. See below. |
| `Markers(interval, blocks...)` | Writes each block, waiting `interval` before every block after the first. A block with `After` set keeps that wait. |
| `Success()` | `success: Created` |
| `Failure(msg)` | `failure: <msg>` |
| `Aborted(msg)` | `aborted: <msg>` |
| `DPMSuccess()` | Legacy DPM `Success` |
| `DPMFailed(msg)` | Legacy DPM `Failed: <msg>` |
| `Write(chunk)` | Appends bytes already framed. The status must already be written. |
| `Redirect(loc)` | 307. A relative `loc` is made absolute from the request. The next request continues the scenario. |
| `Stall()` | Waits until the client leaves or the server stops. |
| `Signal(ch)` | Sends on `ch` from the handler goroutine. A full channel blocks the response. |
| `Store(path, body)` | Puts `body` in the file store. Does not write a response. The parent collection must exist. |
| `StoreRequest(body)` | Puts `body` at the request path. Does not write a response. The parent collection must exist. |

`Success`, `Failure`, `Aborted`, `DPMSuccess`, and `DPMFailed` send 202
themselves when the status is not written yet. Marker blocks do not:
call `Accepted` first, or the response is 500.

```go
// 307 chain, then a synchronous success.
fakestorage.Copy("",
    fakestorage.Redirect("/b"),
    fakestorage.Redirect("/c"),
    fakestorage.Created(),
)

// Parent missing, and overwrite rejected.
fakestorage.Copy("/missing", fakestorage.Status(http.StatusConflict, "parent missing\n"))
fakestorage.Copy("/exists", fakestorage.Status(http.StatusPreconditionFailed, ""))
```

`Requests` returns every request in order, including headers, body,
query, status, and whether the client closed it. `WaitClosed` waits
for the next client-closed request. Cancel tests cancel the COPY
context after `Accepted` (or while `Stall` is the first step) and then
call `WaitClosed`.

## Performance markers

The generated block matches the XRootD layout in
`internal/tpc/perfmarker/testdata`: LF, no indent, keys in the order
Timestamp, Stripe Index, Stripe Bytes Transferred, Total Stripe Count,
and RemoteConnections when `Remote` is set. `Count` 0 is written as 1.
A zero `Time` is the wall clock at the write. `internal/tpc/perfmarker`
parses the body.

```go
fakestorage.Marker{
    Time:   time.Unix(1360578938, 0),
    Bytes:  49397760,
    Remote: "tcp:129.93.3.4:1234",
}
```

That block plus `Success()` is `xrootd.stream`. The same fields with
the EOS remote list are `eos.stream`. `DPMSuccess()` instead of
`Success()` is `dpm.stream`.

`Extra` adds raw lines after RemoteConnections and before End. StoRM's
`Connection` line is one Extra line, which with the StoRM numbers is
`storm.stream`.

`Lines` replaces the generated keys. The dCache capture is indented and
carries extra keys, so pass those lines here. `Indent` indents the
generated keys only. `CRLF` uses CR LF inside the block. Terminal
helpers still end with LF, which is what the golden files use. `Write`
replays a captured body unchanged, including `xrootd-client-err.stream`.

`Failure("Network connection unexpectedly closed.")` is
`xrootd-failure.stream`. `Aborted("Transfer took too long.")` is
`xrootd-aborted.stream`.

## File store

Paths are cleaned with `path.Clean`. `/` is the root collection and
cannot be deleted.

| Verb | Behaviour |
| --- | --- |
| `GET` | File bytes, or 405 for a collection, or 404. |
| `HEAD` | Same status and `Content-Length` as GET, no body. A collection is 200 with length 0. |
| `PUT` | 201, or 204 when the file already exists. 409 when the parent collection is missing or the path is a collection. |
| `DELETE` | 204. A collection delete removes descendants. 404 when missing. 405 for `/`. |
| `MKCOL` | 201 for one new collection. 409 when the parent is missing. 405 when the path exists. A request body is 415. |
| `PROPFIND` | 207 for Depth 0 (or no Depth). Other depths are 403. |

`WithFile` and `WithObject` seed files and create missing parents.
`WithDir` seeds a collection. A scenario for the same method and path
wins over the store, which is how a test answers HEAD with 405 and
forces the PROPFIND fallback.

`Store` during a COPY leaves an object for the size and checksum
checks that follow a successful copy.

## Want-Digest

HEAD and GET read `Want-Digest` (RFC 3230). The response `Digest` is
the highest positive `q` among algorithms the object has. Equal
qualities keep the earlier name. `q=0` and unknown algorithms add no
header, which is the not-supported case.

Computed digests, unless `Object.Digests` overrides them:

| Algorithm | Encoding |
| --- | --- |
| `adler32` | Eight lowercase hex digits. |
| `md5` | Standard base64 of the raw digest. |

A nil `Body` with `Size > 0` is sparse: GET returns that many zero
bytes and only the digests in `Digests` are served. Names are compared
case-insensitively.
