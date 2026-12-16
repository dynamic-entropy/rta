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

import "strings"

// Retry reports whether FTS retryTransfer would retry this failure.
// errno is a Linux errno. scope is SOURCE, DESTINATION, or any other
// category, which FTS treats as TRANSFER. message is matched by
// case-sensitive substring, in the same order as heuristics.cpp:
// retry needles, then ETIMEDOUT, then ECANCELED, then non-retry
// needles, then the scope switch. Anything left is retried.
func Retry(errno int, scope, message string) bool {
	if containsAny(message, retryNeedles) {
		return true
	}
	if errno == ETIMEDOUT {
		return true
	}
	if errno == ECANCELED {
		return false
	}
	if containsAny(message, noRetryNeedles) {
		return false
	}
	if terminalErrno(scope, errno) {
		return false
	}
	return true
}

// retryNeedles are the FTS msg_imply_retry strings.
var retryNeedles = []string{
	"performance marker",
	"Name or service not known",
	"Connection timed out",
	"end-of-file was reached",
	"end of file occurred",
	"SRM_INTERNAL_ERROR",
	"was forcefully killed",
	"operation timeout",
}

// noRetryNeedles are the FTS msg_imply_do_not_retry strings.
var noRetryNeedles = []string{
	"proxy expired",
	"with an error 550 File not found",
	"File exists and overwrite",
	"No such file or directory",
	"SRM_INVALID_PATH",
	"The certificate has expired",
	"The available CRL has expired",
	"SRM Authentication failed",
	"SRM_DUPLICATION_ERROR",
	"SRM_AUTHENTICATION_FAILURE",
	"SRM_NO_FREE_SPACE",
	"digest too big for rsa key",
	"Can not determine address of local host",
	"Permission denied",
	"System error in write into HDFS",
	"File exists",
	"checksum do not match",
	"CHECKSUM MISMATCH",
	"The source file is not ONLINE",
}

func containsAny(message string, needles []string) bool {
	for _, needle := range needles {
		if strings.Contains(message, needle) {
			return true
		}
	}
	return false
}

func terminalErrno(scope string, errno int) bool {
	switch scope {
	case "SOURCE":
		switch errno {
		case ENOENT, EPERM, EACCES, EISDIR, ENAMETOOLONG, E2BIG, ENOTDIR, EPROTONOSUPPORT:
			return true
		default:
			return false
		}
	case "DESTINATION":
		switch errno {
		case EPERM, EACCES, EISDIR, E2BIG, EROFS, EFAULT, ENAMETOOLONG, EPROTONOSUPPORT, EEXIST:
			return true
		default:
			return false
		}
	default:
		switch errno {
		case ENOSPC, EPERM, EACCES, EEXIST, EFBIG, EROFS, ENAMETOOLONG, EPROTONOSUPPORT:
			return true
		default:
			return false
		}
	}
}
