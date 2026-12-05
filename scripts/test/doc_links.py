#!/usr/bin/env python3
"""Checks relative links in tracked Markdown files: the target file exists and, for a
#fragment into a Markdown file, a heading with that GitHub anchor exists.

    python scripts/test/doc_links.py    # exit 1 and a list of broken links, or "N links ok"

External links (http, https, mailto) are not fetched. Standard library only.
"""
import os
import re
import subprocess
import sys

LINK = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)|!\[[^\]]*\]\(([^)\s]+)\)")
HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
FENCE = re.compile(r"^\s*(```|~~~)")


def anchor(text):
    """GitHub's heading anchor: lower case, drop punctuation except - and _, spaces to -."""
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"[`*]", "", text)
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = text.strip().lower()
    text = re.sub(r"[^\w\- ]", "", text, flags=re.UNICODE)
    return text.replace(" ", "-")


def anchors(path, cache={}):
    if path not in cache:
        seen, out, fenced = {}, set(), False
        for line in open(path, encoding="utf-8"):
            if FENCE.match(line):
                fenced = not fenced
                continue
            m = None if fenced else HEADING.match(line)
            if m:
                a = anchor(m.group(2))
                n = seen.get(a, 0)
                seen[a] = n + 1
                out.add(a if n == 0 else f"{a}-{n}")
        cache[path] = out
    return cache[path]


def main():
    files = subprocess.run(["git", "ls-files", "-co", "--exclude-standard", "*.md"],
                           capture_output=True, text=True, check=True).stdout.split()
    broken, count = [], 0
    for f in files:
        if not os.path.exists(f):
            continue
        fenced = False
        for n, line in enumerate(open(f, encoding="utf-8"), 1):
            if FENCE.match(line):
                fenced = not fenced
                continue
            if fenced:
                continue
            for m in LINK.finditer(re.sub(r"`[^`]*`", "", line)):
                target = m.group(1) or m.group(2)
                if re.match(r"^[a-z]+:", target):
                    continue
                count += 1
                path, _, frag = target.partition("#")
                dest = os.path.normpath(os.path.join(os.path.dirname(f), path)) if path else f
                if not os.path.exists(dest):
                    broken.append(f"{f}:{n}: {target} (no such file)")
                elif frag and dest.endswith(".md") and frag.lower() not in anchors(dest):
                    broken.append(f"{f}:{n}: {target} (no heading #{frag})")
    for b in broken:
        print(b)
    print(f"{count} links checked, {len(broken)} broken")
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
