#!/usr/bin/env python3
"""Checks that relative links in the Markdown files lead to existing files and headings.

Addresses on the internet are not checked: they fail for reasons that have nothing to do with the change.
"""

import pathlib
import re
import subprocess
import sys

LINK = re.compile(r"\]\(([^)\s]+)\)")
CODE_BLOCK = re.compile(r"^( *)```.*?^\1```", re.DOTALL | re.MULTILINE)


def text(path):
    return CODE_BLOCK.sub("", path.read_text(encoding="utf-8"))


def anchor(heading):
    """The anchor that GitHub gives to a heading."""
    plain = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading.strip()).lower()
    return re.sub(r"[^\w\- ]", "", plain).replace(" ", "-")


def anchors(path):
    return {anchor(line.lstrip("#")) for line in text(path).splitlines() if line.startswith("#")}


def problem(page, link):
    if re.match(r"[a-z]+:", link):
        return None
    target, _, heading = link.partition("#")
    path = page.parent / target if target else page
    if not path.exists():
        return "no such file"
    if heading and path.suffix == ".md" and heading not in anchors(path):
        return "no such heading"
    return None


def main():
    listed = subprocess.run(["git", "ls-files", "-z", "*.md"], capture_output=True, check=True, text=True).stdout
    # The skill is a copy of somebody else's work.
    pages = [pathlib.Path(p) for p in listed.split("\0") if p and not p.startswith(".claude/skills/")]
    found = [(page, link, why) for page in pages for link in LINK.findall(text(page)) if (why := problem(page, link))]
    for page, link, why in found:
        print(f"{page}: {link}: {why}")
    print(f"{len(pages)} pages, {len(found)} broken links")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
