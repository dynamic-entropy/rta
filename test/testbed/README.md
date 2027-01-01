# Real-storage test bed

`testbed.py` drives a running `rta` against real XRootD and dCache
servers. It publishes jobs straight to JetStream and checks every result
against the storage: size and adler32 for each `DONE`, and no leftover
for everything else.

Raw numbers of the last run are in [results/](results/).

Run it on the host where `rta` and NATS listen on loopback. It needs
Python with `nats-py` and `requests`, and an issuer command that the
storage trusts. Name the servers and the issuer script first:

```bash
export TESTBED_XRD2=xrootd-a.example:1094
export TESTBED_XRD5=xrootd-b.example:1094
export TESTBED_DCACHE1=dcache.example:2880
export TESTBED_ISSUER=/path/to/issuer.py
```

The issuer is called as `issuer.py mint --aud HOST --scope SCOPE
--lifetime SECONDS` and prints a token.

```bash
python testbed.py correctness
python testbed.py ladder --mib 16 --steps 10,50,100,200,400
python testbed.py smallfiles --kib 64 --count 3000 --verify 3000
python testbed.py hold --count 60 --mib 64 --pairs 'XRD2>XRD5'
python testbed.py clean
```

Jobs use VO `bench`, so a Rucio receiver on another VO ignores them.
Files are written only below `/rucio/captest`, and `clean` deletes that
directory.

On a LAN a file copies in well under a second. To keep transfers open
long enough to send performance markers, limit each flow on the source
host, and put the old qdisc back afterwards:

```bash
tc qdisc replace dev eth0 root fq maxrate 32mbit
tc qdisc replace dev eth0 root fq_codel
```
