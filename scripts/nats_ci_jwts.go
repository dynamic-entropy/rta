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

//go:build ignore

// nats_ci_jwts prints shell exports of throwaway operator and account
// JWTs so nats-server -t can parse the rendered k8s config. The seeds
// are discarded. These values are not production credentials.
package main

import (
	"fmt"
	"os"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

func main() {
	opKP, opJWT, sysPub, sysJWT, accPub, accJWT := mustIssue()
	_ = opKP
	fmt.Printf("export NATS_OPERATOR_JWT=%s\n", opJWT)
	fmt.Printf("export NATS_SYS_ACCOUNT=%s\n", sysPub)
	fmt.Printf("export NATS_SYS_ACCOUNT_JWT=%s\n", sysJWT)
	fmt.Printf("export NATS_RTA_ACCOUNT=%s\n", accPub)
	fmt.Printf("export NATS_RTA_ACCOUNT_JWT=%s\n", accJWT)
	fmt.Printf("export NATS_JS_KEY=ci-jetstream-key\n")
}

func mustIssue() (nkeys.KeyPair, string, string, string, string, string) {
	opKP := must(nkeys.CreateOperator())
	opPub := must(opKP.PublicKey())
	sysKP := must(nkeys.CreateAccount())
	sysPub := must(sysKP.PublicKey())
	accKP := must(nkeys.CreateAccount())
	accPub := must(accKP.PublicKey())

	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "RTAOP"
	oc.SystemAccount = sysPub
	opJWT := must(oc.Encode(opKP))

	sysClaims := jwt.NewAccountClaims(sysPub)
	sysClaims.Name = "SYS"
	sysJWT := must(sysClaims.Encode(opKP))

	accClaims := jwt.NewAccountClaims(accPub)
	accClaims.Name = "RTA"
	accClaims.Limits.JetStreamLimits = jwt.JetStreamLimits{
		MemoryStorage: jwt.NoLimit,
		DiskStorage:   jwt.NoLimit,
		Streams:       jwt.NoLimit,
		Consumer:      jwt.NoLimit,
	}
	accJWT := must(accClaims.Encode(opKP))
	return opKP, opJWT, sysPub, sysJWT, accPub, accJWT
}

func must[T any](v T, err error) T {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return v
}
