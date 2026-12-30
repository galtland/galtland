#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""licenses.py PACKAGE TARGET...   Prints the licenses of everything by others that a package of this workspace contains."""
import json
import os
import re
import subprocess
import sys

package, targets = sys.argv[1], sys.argv[2:]


def cargo(*args):
    return subprocess.run(["cargo", *args, "--locked"], stdout=subprocess.PIPE, text=True, check=True).stdout


wanted = set()
for target in targets:
    tree = cargo("tree", "-p", package, "-e", "normal,build", "--target", target, "--prefix", "none", "-f", "{p}")
    wanted |= {match.groups() for match in map(re.compile(r"(\S+) v(\S+)").match, tree.splitlines()) if match}

rows, without, texts = [], [], {}
crates = json.loads(cargo("metadata", "--format-version", "1"))["packages"]
for crate in sorted(crates, key=lambda crate: (crate["name"], crate["version"])):
    folder = os.path.dirname(crate["manifest_path"])
    # Those of ours have no source either.
    is_changed = crate["source"] is None and os.path.basename(os.path.dirname(folder)) == "vendor"
    if (crate["name"], crate["version"]) not in wanted or not (crate["source"] or is_changed):
        continue
    name = f"{crate['name']} {crate['version']}"
    terms = crate["license"] or "see its text"
    changed = ", changed for galtland, see vendor/README.md in its sources" if is_changed else ""
    rows.append(f"{name}: {terms}, {crate['repository'] or 'crates.io'}{changed}")
    files = [os.path.join(place, file) for place, _, files in os.walk(folder) for file in files]
    is_text = re.compile(r"(?i)(licen[cs]e|copying|notice|copyright|unlicense)(?!.*\.(rs|toml)$)").match
    files = sorted(file for file in files if is_text(os.path.basename(file)))
    for file in files:
        with open(file, errors="replace") as opened:
            text = opened.read().strip()
        # The same words in other lines are the same text.
        texts.setdefault(" ".join(text.split()), (text, set()))[1].add(name)
    if not files:
        authors = [re.sub(r" *<.*?>", "", author) for author in crate["authors"]]
        without.append(f"{name}: {terms}, by {', '.join(authors) or 'its contributors'}")

print("What others wrote, and is part of this program. galtland itself is AGPL-3.0-only:")
print("https://github.com/galtland/galtland\n")
print("\n".join(rows))
print("\nAlso the Rust standard library, MIT or Apache-2.0, https://github.com/rust-lang/rust")
if any("musl" in target for target in targets):
    print("and musl, MIT, https://musl.libc.org")
if without:
    print("\nThese came without a text of their own. Theirs is the usual one of the license that they name:")
    print("\n".join(without))
for text, names in texts.values():
    print("\n" + "=" * 100 + "\n" + ", ".join(sorted(names)) + "\n" + "=" * 100 + "\n\n" + text)
