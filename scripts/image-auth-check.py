#!/usr/bin/env python3
"""Fail if a workflow step runs gh without GH_TOKEN.

GitHub's runners install gh, but each step that uses it must set GH_TOKEN.
Checkout with persist-credentials: false does not leave a credential gh can
borrow. The check follows run scripts and the Makefile targets they call.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GH = re.compile(r"(?:^|[\s;&|(`])gh(?:\s|$)")
SCRIPT = re.compile(r"((?:[\w./-]+)\.sh)\b")
MAKE_TARGET = re.compile(r"(?:^|[\s;])make\s+([A-Za-z0-9_.-]+)")
MAKE_RECURSE = re.compile(r"\$\(MAKE\)\s+([A-Za-z0-9_.-]+)")


def code_only(text):
    return "\n".join(line.split("#", 1)[0] for line in text.splitlines())


def calls_gh(text):
    for line in code_only(text).splitlines():
        if GH.search(line):
            return True
    return False


def makefile_recipes(text):
    recipes = {}
    name = None
    buf = []

    def flush():
        if name is not None:
            recipes[name] = "\n".join(buf)

    for line in text.splitlines():
        if name is not None and (line.startswith("\t") or line.strip() == ""):
            buf.append(line)
            continue
        flush()
        name = None
        buf = []
        match = re.match(r"^([A-Za-z0-9_.-]+)\s*:", line)
        if match and not line.startswith(("#", " ", "\t")):
            name = match.group(1)
    flush()
    return recipes


def referenced_scripts(text, recipes, seen_targets):
    text = code_only(text)
    found = set(SCRIPT.findall(text))
    targets = MAKE_TARGET.findall(text) + MAKE_RECURSE.findall(text)
    for target in targets:
        if target in seen_targets:
            continue
        seen_targets.add(target)
        recipe = recipes.get(target, "")
        found |= referenced_scripts(recipe, recipes, seen_targets)
    return found


def read_script(root, name):
    path = (root / name).resolve()
    try:
        path.relative_to(root)
    except ValueError:
        return ""
    if not path.is_file():
        # source lines name a sibling under scripts/
        alt = root / "scripts" / Path(name).name
        path = alt if alt.is_file() else None
    if path is None or not path.is_file():
        return ""
    return path.read_text()


def script_tree(root, names, recipes):
    pending = set(names)
    seen = set()
    chunks = []
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        text = read_script(root, name)
        if not text:
            continue
        chunks.append(text)
        pending |= referenced_scripts(text, recipes, set())
    return "\n".join(chunks)


def parse_jobs(text):
    lines = text.splitlines()
    jobs = []
    in_jobs = False
    index = 0
    while index < len(lines):
        line = lines[index]
        if re.match(r"^jobs:\s*(#.*)?$", line):
            in_jobs = True
            index += 1
            continue
        if in_jobs and line and not line.startswith((" ", "\t", "#")):
            break
        if in_jobs and re.match(r"^  [A-Za-z0-9_-]+:\s*(#.*)?$", line):
            job, index = parse_job(lines, index)
            jobs.append(job)
            continue
        index += 1
    return jobs


def parse_job(lines, start):
    name = re.match(r"^  ([A-Za-z0-9_-]+):", lines[start]).group(1)
    body = []
    index = start + 1
    while index < len(lines):
        line = lines[index]
        if re.match(r"^  [A-Za-z0-9_-]+:\s*(#.*)?$", line):
            break
        if line and not line.startswith((" ", "\t", "#")):
            break
        body.append(line)
        index += 1
    return {"name": name, "env": env_keys(body, "    env:"), "steps": parse_steps(body)}, index


def env_keys(lines, header):
    keys = set()
    in_env = False
    for line in lines:
        if line.startswith(header) or line.strip() == header.strip():
            if line.startswith(header):
                in_env = True
                continue
        if not in_env:
            if line.startswith(header):
                in_env = True
            continue
        if in_env:
            if line.strip() == "" or line.strip().startswith("#"):
                continue
            if not line.startswith(header[:-len("env:")] + "  ") and not line.startswith(header + "  "):
                # Dedent ends the block. header is "    env:" (4 spaces) or "        env:".
                break
            match = re.match(r"^\s+([A-Za-z0-9_]+)\s*:", line)
            if match:
                keys.add(match.group(1))
    return keys


def parse_steps(job_lines):
    steps = []
    in_steps = False
    current = None
    for line in job_lines:
        if re.match(r"^    steps:\s*(#.*)?$", line):
            in_steps = True
            continue
        if not in_steps:
            continue
        if re.match(r"^      - ", line):
            if current is not None:
                steps.append(current)
            current = {"lines": [line], "run": [], "env": set(), "in_run": False, "in_env": False, "run_indent": None}
            continue
        if current is None:
            continue
        if line and not line.startswith((" ", "\t", "#")):
            break
        if line.startswith("    ") and not line.startswith("      ") and line.strip():
            break
        current["lines"].append(line)
        stripped = line.strip()
        if re.match(r"^run:\s*\|", stripped) or stripped == "run:":
            current["in_run"] = True
            current["in_env"] = False
            current["run_indent"] = None
            continue
        if stripped.startswith("run:"):
            current["in_run"] = False
            current["in_env"] = False
            current["run"].append(stripped.split(":", 1)[1])
            continue
        if stripped.startswith("env:"):
            current["in_env"] = True
            current["in_run"] = False
            continue
        if current["in_env"]:
            if stripped == "" or stripped.startswith("#"):
                continue
            match = re.match(r"^(\s+)([A-Za-z0-9_]+)\s*:", line)
            if match and len(match.group(1)) >= 8:
                current["env"].add(match.group(2))
                continue
            current["in_env"] = False
        if current["in_run"]:
            if stripped == "" or stripped.startswith("#"):
                current["run"].append(line)
                continue
            indent = len(line) - len(line.lstrip(" "))
            if current["run_indent"] is None:
                current["run_indent"] = indent
            if indent >= current["run_indent"]:
                current["run"].append(line)
                continue
            current["in_run"] = False
    if current is not None:
        steps.append(current)
    for step in steps:
        name_match = re.search(r"name:\s*(.+)$", step["lines"][0])
        step["name"] = name_match.group(1).strip() if name_match else "(unnamed)"
        step["run_text"] = "\n".join(step["run"])
    return steps


def violations(workflow_text, root, recipes):
    problems = []
    for job in parse_jobs(workflow_text):
        for step in job["steps"]:
            texts = [step["run_text"]]
            names = referenced_scripts(step["run_text"], recipes, set())
            texts.append(script_tree(root, names, recipes))
            if not any(calls_gh(text) for text in texts):
                continue
            if "GH_TOKEN" in step["env"] or "GH_TOKEN" in job["env"]:
                continue
            problems.append(f"{job['name']}: {step['name']} runs gh without GH_TOKEN")
    return problems


def self_test():
    root = Path("/tmp")
    recipes = {"image-publish": "\tbash scripts/image-buildx.sh\n"}
    bad = """
jobs:
  publish:
    steps:
      - name: Publish
        run: make image-publish
  edge:
    steps:
      - name: Move edge
        run: bash scripts/image-edge.sh
"""
    # Synthetic scripts live only in this mapping via a fake root. Use the
    # real checker by planting files if needed. Here the run text itself
    # contains gh, which does not require a file.
    inline = """
jobs:
  edge:
    steps:
      - name: Bare
        run: gh api repos/example
"""
    good = """
jobs:
  edge:
    env:
      GH_TOKEN: ${{ github.token }}
    steps:
      - name: Bare
        run: gh api repos/example
"""
    step_good = """
jobs:
  edge:
    steps:
      - name: Bare
        env:
          GH_TOKEN: ${{ github.token }}
        run: gh api repos/example
"""
    problems = []
    if not violations(inline, root, recipes):
        problems.append("self-test: inline gh without GH_TOKEN was accepted")
    if violations(good, root, recipes):
        problems.append("self-test: job-level GH_TOKEN was rejected")
    if violations(step_good, root, recipes):
        problems.append("self-test: step-level GH_TOKEN was rejected")
    if violations(bad, root, recipes):
        problems.append("self-test: a step that does not call gh was flagged")
    env = os.environ.copy()
    env.pop("GH_TOKEN", None)
    env.pop("GITHUB_TOKEN", None)
    env.pop("MASTER_SHA", None)
    env["GITHUB_SHA"] = "0123456789abcdef0123456789abcdef01234567"
    probe = subprocess.run(
        ["bash", str(ROOT / "scripts" / "image-edge.sh")],
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    if probe.returncode == 0 or "GH_TOKEN is required" not in probe.stderr + probe.stdout:
        problems.append("self-test: image-edge.sh called gh without GH_TOKEN")
    return problems


def main():
    recipes = makefile_recipes((ROOT / "Makefile").read_text())
    problems = self_test()
    for path in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        for problem in violations(path.read_text(), ROOT, recipes):
            problems.append(f"{path.relative_to(ROOT)}: {problem}")
    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        sys.exit(1)
    print("workflow gh steps set GH_TOKEN")


if __name__ == "__main__":
    main()
