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

package classify

import "github.com/dynamic-entropy/rta/internal/msg"

// Linux errno numbers, the values FTS compares in retryTransfer.
const (
	// EPERM is operation not permitted.
	EPERM = 1
	// ENOENT is no such file or directory.
	ENOENT = 2
	// EIO is an input/output error.
	EIO = 5
	// E2BIG is an argument list that is too long.
	E2BIG = 7
	// EAGAIN is a temporary resource shortage.
	EAGAIN = 11
	// EACCES is permission denied.
	EACCES = 13
	// EFAULT is a bad address.
	EFAULT = 14
	// EEXIST is a file that already exists.
	EEXIST = 17
	// ENOTDIR is a path component that is not a directory.
	ENOTDIR = 20
	// EISDIR is a path that is a directory.
	EISDIR = 21
	// EFBIG is a file that is too large.
	EFBIG = 27
	// ENOSPC is no space left on the device.
	ENOSPC = 28
	// EROFS is a read-only file system.
	EROFS = 30
	// ENAMETOOLONG is a file name that is too long.
	ENAMETOOLONG = 36
	// EPROTONOSUPPORT is a protocol the peer does not support.
	EPROTONOSUPPORT = 93
	// ECONNRESET is a connection reset.
	ECONNRESET = 104
	// ETIMEDOUT is a timed out connection.
	ETIMEDOUT = 110
	// ECONNREFUSED is a refused connection.
	ECONNREFUSED = 111
	// ECANCELED is a cancelled operation.
	ECANCELED = 125
)

// Class is the stable error_class label for metrics.
// The string value is the label. It does not include the message text.
type Class string

const (
	// ClassEPERM is operation not permitted.
	ClassEPERM Class = msg.CodeEPERM
	// ClassENOENT is no such file or directory.
	ClassENOENT Class = msg.CodeENOENT
	// ClassEIO is an input/output error, including a generic HTTP 5xx.
	ClassEIO Class = msg.CodeEIO
	// ClassE2BIG is an argument list that is too long.
	ClassE2BIG Class = msg.CodeE2BIG
	// ClassEAGAIN is a temporary resource shortage.
	ClassEAGAIN Class = msg.CodeEAGAIN
	// ClassEACCES is permission denied, including HTTP 401 and 403.
	ClassEACCES Class = msg.CodeEACCES
	// ClassEFAULT is a bad address.
	ClassEFAULT Class = msg.CodeEFAULT
	// ClassEEXIST is a file that already exists, including HTTP 412.
	ClassEEXIST Class = msg.CodeEEXIST
	// ClassENOTDIR is a path component that is not a directory.
	ClassENOTDIR Class = msg.CodeENOTDIR
	// ClassEISDIR is a path that is a directory.
	ClassEISDIR Class = msg.CodeEISDIR
	// ClassEFBIG is a file that is too large.
	ClassEFBIG Class = msg.CodeEFBIG
	// ClassENOSPC is no space left on the device, including HTTP 507.
	ClassENOSPC Class = msg.CodeENOSPC
	// ClassEROFS is a read-only file system.
	ClassEROFS Class = msg.CodeEROFS
	// ClassENAMETOOLONG is a file name that is too long.
	ClassENAMETOOLONG Class = msg.CodeENAMETOOLONG
	// ClassEPROTONOSUPPORT is a protocol the peer does not support.
	ClassEPROTONOSUPPORT Class = msg.CodeEPROTONOSUPPORT
	// ClassECONNRESET is a connection reset.
	ClassECONNRESET Class = msg.CodeECONNRESET
	// ClassECONNREFUSED is a refused connection.
	ClassECONNREFUSED Class = msg.CodeECONNREFUSED
	// ClassETIMEDOUT is a timeout.
	ClassETIMEDOUT Class = msg.CodeETIMEDOUT
	// ClassECANCELED is a cancelled operation.
	ClassECANCELED Class = msg.CodeECANCELED
	// ClassTokenExpired is a token that was too short after refresh.
	ClassTokenExpired Class = msg.CodeTokenExpired
	// ClassStalled is a marker idle timeout or a transfer that stopped making progress.
	ClassStalled Class = msg.CodeStalled
	// ClassLeaseLost is a broker lease that was lost.
	ClassLeaseLost Class = msg.CodeLeaseLost
	// ClassUnknown is an errno outside the classified set.
	ClassUnknown Class = msg.CodeUnknown
)

// Label returns the error_class label. It is the class string itself.
func (c Class) Label() string {
	return string(c)
}

// Classes returns every class, in a stable order.
func Classes() []Class {
	return []Class{
		ClassEPERM,
		ClassENOENT,
		ClassEIO,
		ClassE2BIG,
		ClassEAGAIN,
		ClassEACCES,
		ClassEFAULT,
		ClassEEXIST,
		ClassENOTDIR,
		ClassEISDIR,
		ClassEFBIG,
		ClassENOSPC,
		ClassEROFS,
		ClassENAMETOOLONG,
		ClassEPROTONOSUPPORT,
		ClassECONNRESET,
		ClassECONNREFUSED,
		ClassETIMEDOUT,
		ClassECANCELED,
		ClassTokenExpired,
		ClassStalled,
		ClassLeaseLost,
		ClassUnknown,
	}
}

// StallMarkerIdle is a stall caused by no performance marker.
const StallMarkerIdle = "marker_idle"

// StallNoProgress is a stall caused by markers whose byte count did not move.
const StallNoProgress = "no_progress"

func classForErrno(errno int) Class {
	switch errno {
	case EPERM:
		return ClassEPERM
	case ENOENT:
		return ClassENOENT
	case EIO:
		return ClassEIO
	case E2BIG:
		return ClassE2BIG
	case EAGAIN:
		return ClassEAGAIN
	case EACCES:
		return ClassEACCES
	case EFAULT:
		return ClassEFAULT
	case EEXIST:
		return ClassEEXIST
	case ENOTDIR:
		return ClassENOTDIR
	case EISDIR:
		return ClassEISDIR
	case EFBIG:
		return ClassEFBIG
	case ENOSPC:
		return ClassENOSPC
	case EROFS:
		return ClassEROFS
	case ENAMETOOLONG:
		return ClassENAMETOOLONG
	case EPROTONOSUPPORT:
		return ClassEPROTONOSUPPORT
	case ECONNRESET:
		return ClassECONNRESET
	case ECONNREFUSED:
		return ClassECONNREFUSED
	case ETIMEDOUT:
		return ClassETIMEDOUT
	case ECANCELED:
		return ClassECANCELED
	default:
		return ClassUnknown
	}
}
