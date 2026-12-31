#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""licenses.py PACKAGE TARGET   Prints the licenses of a package of this workspace and of everything by others in it."""
import html.parser
import json
import os
import re
import subprocess
import sys

package, target = sys.argv[1:]
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))


def run(*args):
    return subprocess.run(args, stdout=subprocess.PIPE, text=True, check=True).stdout


def read(file):
    with open(file, errors="replace") as opened:
        return opened.read()


rows, without, texts = [], [], {}


def add(text, name):
    # The same words in other lines are the same text.
    texts.setdefault(" ".join(text.split()), (text.strip("\n").rstrip(), set()))[1].add(name)


class Library(html.parser.HTMLParser):
    """What comes with the compiler about its library. The texts of licenses in it are taken out."""

    def __init__(self):
        super().__init__()
        self.lines, self.text, self.is_style = [], None, False

    def handle_starttag(self, tag, attrs):
        self.is_style = tag == "style"
        if tag == "pre":
            self.text = ""

    def handle_endtag(self, tag):
        self.is_style = False
        if tag == "pre":
            add(self.text, "the Rust standard library")
            self.text = None

    def handle_data(self, data):
        if self.text is not None:
            self.text += data
        elif data.strip() and not self.is_style:
            self.lines.append(re.sub(r" *<.*?>", "", " ".join(data.split())))


tree = run("cargo", "tree", "--locked", "-p", package, "-e", "normal,build", "--target", target, "--prefix", "none", "-f", "{p}")
wanted = {match.groups() for match in map(re.compile(r"(\S+) v(\S+)").match, tree.splitlines()) if match}
crates = json.loads(run("cargo", "metadata", "--locked", "--format-version", "1"))["packages"]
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
        add(read(file), name)
    if not files:
        authors = [re.sub(r" *<.*?>", "", author) for author in crate["authors"]]
        without.append(f"{name}: {terms}, by {', '.join(authors) or 'its contributors'}")

about = os.path.join(run("rustc", "--print", "sysroot").strip(), "share/doc/rust")
library = Library()
library.feed(read(os.path.join(about, "COPYRIGHT-library.html")))
add(read(os.path.join(about, "licenses/Unicode-3.0.txt")), "the Rust standard library")
if "musl" in target:
    rows.append("musl 1.2.5: MIT, https://musl.libc.org")
    add(read("vendor/musl/COPYRIGHT"), "musl 1.2.5")
    add(read("vendor/musl/NOTICES"), "single files of musl 1.2.5")
if not any(words.startswith("Apache License Version 2.0") for words in texts):
    sys.exit("the text of Apache-2.0 is missing")

print("galtland, https://github.com/galtland/galtland, is under the first license below. It contains what others wrote:\n")
print("\n".join(rows))
print("The Rust standard library: see the end of this list")
if without:
    print("\nThese came without a text of their own. Where they offer Apache-2.0, we use them under it. Its text is below:\n")
    print("\n".join(without))
print("\n" + "\n".join(library.lines))
ours = [(read("LICENSE").strip(), {"galtland"})]
for text, names in ours + list(texts.values()):
    print("\n" + "=" * 100 + "\n" + ", ".join(sorted(names)) + "\n" + "=" * 100 + "\n\n" + text)
