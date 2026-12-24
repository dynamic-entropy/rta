// Copyright 2026 The rta Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package webdav is the metadata client for a WLCG HTTPS third-party copy.
//
// The pre- and post-transfer steps need HEAD, PROPFIND, MKCOL, and DELETE.
// [Client] sends those through a [Doer]. The production Doer is
// *httpclient.Client, so each host keeps the per-endpoint pool, the IGTF
// trust anchors, the TLS session cache, and the dial preference.
// httpclient.Client does not follow redirects. [Client.Do] follows them
// itself: the same method and the same headers, including Authorization,
// are sent to Location. net/http would drop Authorization when a 307
// crosses hosts. Location must be https (davs is rewritten to https
// first). A loop, more than [MaxRedirects] hops, or an http target is
// refused and not requested.
//
// HEAD sends Want-Digest when the caller names an algorithm. [ParseDigest]
// reads the RFC 3230 Digest header. adler32 is hex, padded to 8 digits.
// md5 is base64, returned as 32 hex digits.
//
// [WithMetadataTimeout] bounds HEAD, PROPFIND, MKCOL, and DELETE so a
// silent storage cannot hold a transfer slot for the COPY header
// timeout. COPY itself still goes through [Client.Do] and is not given
// that deadline. A HEAD that asks for Want-Digest uses
// [WithChecksumTimeout], because the server may hash the file before
// it answers.
//
// [Client.MkcolParents] creates only parent collections that are missing.
// [Client.Stat] uses HEAD, and PROPFIND Depth:0 when HEAD is not allowed.
// Statuses are mapped to errno-style codes: 401 and 403 to EACCES, 404
// and 409 to ENOENT, 412 to EEXIST, 507 to ENOSPC. 5xx, timeouts, and
// connection resets are recoverable. A 404 from HEAD or PROPFIND means
// the resource is absent. DELETE and MKCOL return that as ENOENT; the
// cleanup step decides whether a missing delete is success.
package webdav
