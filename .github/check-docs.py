"""Checks what goes stale in the documents: links, commands of kh, and the safety rules.

Run it after a build: python3 .github/check-docs.py target/debug/kh
"""

import itertools
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
KH = Path(sys.argv[1]).resolve()
DOCS = [*ROOT.glob("*.md"), *ROOT.glob("docs/*.md"), *ROOT.glob("integrations/*/README.md")]


def titles(page):
    """The anchors of a page, as GitHub makes them."""
    lines = re.findall(r"^#+ (.+)", re.sub(r"^ *```.*?^ *```", "", page, flags=re.S | re.M), re.M)
    return {re.sub(r"[^\w\- ]", "", line.lower()).replace(" ", "-") for line in lines}


def links(doc, text):
    for link, anchor in re.findall(r"\]\((?!https?:)([^)#\s]*)#?([^)\s]*)\)", text):
        target = (doc.parent / link).resolve() if link else doc
        # A link that leaves the repository goes to a page of the project on GitHub.
        if not target.exists():
            if ROOT in target.parents:
                yield f"{link} does not exist"
        elif anchor and anchor not in titles(target.read_text(encoding="utf-8")):
            yield f"{link}#{anchor}: there is no such title"


def commands(text):
    for block in re.findall(r"```(?:sh|text|console|yaml)\n(.*?)```", text, re.S):
        for line in re.findall(r"^(?:\$ | *- run: )?kh (.+)", block, re.M):
            # Two spaces end the command and begin the remark. `a|b` stands for two commands, `[x]` for an option.
            words = re.split(r"\s{2,}", line)[0].replace("[", "").replace("]", "").split()
            for args in itertools.product(*(word.split("|") for word in words)):
                # With --help nothing runs, but kh still refuses words and flags that it does not know.
                ran = subprocess.run([KH, *args, "--help"], capture_output=True, text=True, check=False)
                if ran.returncode:
                    yield f"`kh {' '.join(args)}`: {ran.stderr.strip().splitlines()[0]}"


def safety_rules():
    """Each rule, with the flags that override it."""
    guard = (ROOT / "crates/keephouse-core/src/guard.rs").read_text(encoding="utf-8").partition("#[cfg(test)]")[0]
    table = re.findall(r"^\| `([\w-]+)` \|(.*)", (ROOT / "docs/safety.md").read_text(encoding="utf-8"), re.M)
    flags = re.compile(r"--accept-[\w-]+")
    real = {re.match(r'\s*"([\w-]+)"', part)[1]: set(flags.findall(part)) for part in guard.split("Refusal::new(")[1:]}
    documented = {rule: set(flags.findall(rest)) for rule, rest in table}
    if documented != real:
        yield f"the rules are {real}, and the page says {documented}"


problems = [f"docs/safety.md: {problem}" for problem in safety_rules()]
for doc in DOCS:
    text = doc.read_text(encoding="utf-8")
    problems += [f"{doc.relative_to(ROOT)}: {problem}" for problem in (*links(doc, text), *commands(text))]
if problems:
    sys.exit("\n".join(problems))
print(f"{len(DOCS)} documents agree with the code")
