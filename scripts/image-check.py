#!/usr/bin/env python3
"""Checks for the image Makefile targets.

elf <path> <amd64|arm64>
    The file is a 64-bit ELF for that machine.

index <oci-dir> <version>
    The OCI layout is a linux/amd64 + linux/arm64 index. Each image config
    runs as user rta with entrypoint ["rta"], carries version as its OCI
    version label, and contains an rta binary of the matching ELF machine.
    SBOM and provenance attestations are present.
"""

import gzip
import json
import re
import sys
import tarfile
import tempfile
from pathlib import Path

EM_X86_64 = 62
EM_AARCH64 = 183
MACHINES = {"amd64": EM_X86_64, "arm64": EM_AARCH64}
WANT = {"linux/amd64", "linux/arm64"}
SHA256 = re.compile(r"[0-9a-f]{64}")


def die(message):
    sys.exit(message)


def elf_machine(data):
    if len(data) < 20 or data[:4] != b"\x7fELF" or data[4] != 2:
        die("not a 64-bit ELF")
    machine = int.from_bytes(data[18:20], "little")
    return machine


def cmd_elf(path, arch):
    data = Path(path).read_bytes()
    got = elf_machine(data)
    want = MACHINES[arch]
    if got != want:
        die(f"{path}: ELF machine {got}, want {want} ({arch})")
    print(f"{path}: {arch}")


def blob_path(root, digest):
    if not digest.startswith("sha256:"):
        die(f"unsupported digest {digest}")
    hexdigest = digest.split(":", 1)[1]
    if not SHA256.fullmatch(hexdigest):
        die(f"bad digest {digest}")
    path = root / "blobs" / "sha256" / hexdigest
    if not path.is_file():
        die(f"missing blob {digest}")
    return path


def load_json(root, digest):
    return json.loads(blob_path(root, digest).read_text())


def open_layer(path, media_type):
    if media_type.endswith("tar+gzip"):
        return tarfile.open(path, "r:gz")
    if media_type.endswith(".tar"):
        return tarfile.open(path, "r:")
    die(f"unsupported layer {media_type}")


def binary_in_manifest(root, manifest):
    for layer in reversed(manifest.get("layers", [])):
        media = layer.get("mediaType", "")
        if "attestation" in media:
            continue
        path = blob_path(root, layer["digest"])
        try:
            tar = open_layer(path, media)
        except (tarfile.TarError, gzip.BadGzipFile, EOFError):
            continue
        with tar:
            for member in tar.getmembers():
                name = member.name.lstrip("./")
                if name != "usr/local/bin/rta" or not member.isfile():
                    continue
                extracted = tar.extractfile(member)
                if extracted is None:
                    continue
                return extracted.read()
    die("image manifest has no usr/local/bin/rta")


def attestation_text(root, manifest):
    chunks = []
    for layer in manifest.get("layers", []):
        path = blob_path(root, layer["digest"])
        raw = path.read_bytes()
        if raw.startswith(b"\x1f\x8b"):
            raw = gzip.decompress(raw)
        chunks.append(raw.decode("utf-8", "replace"))
    return "\n".join(chunks)


def walk(root, doc, images, attestations):
    for man in doc.get("manifests", []):
        media = man.get("mediaType", "")
        annotations = man.get("annotations") or {}
        platform = man.get("platform") or {}
        ref_type = annotations.get("vnd.docker.reference.type", "")
        unknown = platform.get("os") == "unknown" or platform.get("architecture") == "unknown"
        if ref_type or unknown:
            attestations.append(man)
            continue
        if media.endswith("image.index.v1+json"):
            walk(root, load_json(root, man["digest"]), images, attestations)
            continue
        if platform.get("os") and platform.get("architecture"):
            images.append(man)
            continue
        die(f"unrecognized manifest entry: {man}")


def cmd_index(oci_dir, version):
    path = Path(oci_dir)
    if path.is_dir():
        check_index(path, version, oci_dir)
        return
    if not path.is_file():
        die(f"OCI layout not found: {path}")
    with tempfile.TemporaryDirectory(prefix="rta-oci-") as tmp:
        with tarfile.open(path) as tar:
            try:
                tar.extractall(tmp, filter="data")
            except TypeError:
                tar.extractall(tmp)
        check_index(Path(tmp), version, oci_dir)


def check_index(root, version, label):
    index = json.loads((root / "index.json").read_text())
    images = []
    attestations = []
    walk(root, index, images, attestations)
    found = set()
    for man in images:
        platform = man["platform"]
        name = f"{platform['os']}/{platform['architecture']}"
        found.add(name)
        manifest = load_json(root, man["digest"])
        config = load_json(root, manifest["config"]["digest"])
        if config.get("architecture") != platform["architecture"] or config.get("os") != platform["os"]:
            die(f"{name}: config platform {config.get('os')}/{config.get('architecture')}")
        runtime = config.get("config") or {}
        if runtime.get("User") != "rta":
            die(f"{name}: User is {runtime.get('User')!r}")
        if runtime.get("Entrypoint") != ["rta"]:
            die(f"{name}: Entrypoint is {runtime.get('Entrypoint')!r}")
        labels = runtime.get("Labels") or {}
        if labels.get("org.opencontainers.image.version") != version:
            die(f"{name}: version label {labels.get('org.opencontainers.image.version')!r}, want {version!r}")
        binary = binary_in_manifest(root, manifest)
        machine = elf_machine(binary)
        if machine != MACHINES[platform["architecture"]]:
            die(f"{name}: binary ELF machine {machine}")
    if found != WANT:
        die(f"platforms {sorted(found)}, want {sorted(WANT)}")
    if not attestations:
        die("index has no SBOM or provenance attestations")
    body = "\n".join(attestation_text(root, load_json(root, man["digest"])) for man in attestations)
    if "spdx" not in body.lower() and "sbom" not in body.lower():
        die("attestations do not include an SBOM")
    if "provenance" not in body.lower() and "slsa.dev" not in body.lower():
        die("attestations do not include provenance")
    print(f"index {label}: {', '.join(sorted(found))}; {len(attestations)} attestation manifests; version {version}")


def main(argv):
    if len(argv) == 3 and argv[0] == "elf":
        cmd_elf(argv[1], argv[2])
        return
    if len(argv) == 3 and argv[0] == "index":
        cmd_index(argv[1], argv[2])
        return
    die("usage: image-check.py elf <path> <amd64|arm64> | index <oci-dir> <version>")


if __name__ == "__main__":
    main(sys.argv[1:])
