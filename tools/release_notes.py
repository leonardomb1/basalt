"""Writes a release's notes from the commit subjects since the previous tag.

    python3 tools/release_notes.py v0.14.37 > NOTES.md

A subject is `type(area): text`. The type picks the section: breaking first (a
`!` before the colon, or BREAKING in the text), then features (`feat`), fixes
(`fix`) and performance (`perf`); each lists its subjects grouped by area. The
types that change nothing a user of the last release sees (`docs`, `refactor`,
`test`, `ci`, `build`, `style`, `chore`) are left out. A subject in no such form,
as every one before this rule was, goes under "Other" by its old `area:` prefix.
"""
import re
import subprocess
import sys

SECTIONS = [("feat", "Features"), ("fix", "Fixes"), ("perf", "Performance")]
INTERNAL = {"docs", "refactor", "test", "ci", "build", "style", "chore"}
TYPED = re.compile(r"^([a-z]+)(?:\(([a-z0-9/_-]+)\))?(!)?: (.+)$")
AREA = re.compile(r"^([a-z0-9/_-]+): (.+)$")


def git(*args):
    return subprocess.run(["git", *args], capture_output=True, text=True).stdout.strip()


def notes(prev, subjects):
    groups = {key: {} for key in ["breaking", *[k for k, _ in SECTIONS], "other"]}
    for s in subjects:
        m = TYPED.match(s)
        if m and (m[1] in INTERNAL or m[1] in dict(SECTIONS)):
            kind, area, bang, text = m[1], m[2] or "", m[3], m[4]
            if bang or "BREAKING" in text:
                kind = "breaking"
            elif kind in INTERNAL:
                continue
        else:
            a = AREA.match(s)
            area, text = (a[1], a[2]) if a else ("", s)
            if area == "chore":
                continue
            kind = "breaking" if "BREAKING" in s or re.match(r"^[a-z0-9/_-]+!:", s) else "other"
        groups[kind].setdefault(area, []).append(text)
    out = [f"Changes since {prev or 'the first commit'}:"]
    for key, title in [("breaking", "Breaking"), *SECTIONS, ("other", "Other")]:
        if not groups[key]:
            continue
        out += ["", f"### {title}"]
        for area in sorted(groups[key]):
            for text in groups[key][area]:
                out.append(f"- **{area}**: {text}" if area else f"- {text}")
    return "\n".join(out) + "\n"


def main(tag):
    prev = git("describe", "--tags", "--abbrev=0", f"{tag}^")
    rng = f"{prev}..{tag}" if prev else tag
    subjects = [s for s in git("log", "--no-merges", "--format=%s", rng).splitlines() if s]
    sys.stdout.write(notes(prev, subjects))


if __name__ == "__main__":
    main(sys.argv[1])
