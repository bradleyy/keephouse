"""Checks that the documents agree with the code and with the kh command.

Run it after a build: python3 .github/check-docs.py target/debug/kh
"""

import itertools
import json
import re
import subprocess
import sys
import textwrap
from fnmatch import fnmatchcase
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
KH = Path(sys.argv[1]).resolve()
# docs/PLAN.md is not here: it says what was planned, not what is.
DOCS = [*ROOT.glob("*.md"), *(p for p in ROOT.glob("docs/*.md") if p.name != "PLAN.md")]

problems = []


def want(ok, problem):
    if not ok:
        problems.append(problem)


def same(what, documented, real):
    want(documented == real, f"{what}: the documents say {documented}, the code says {real}")


def read(path):
    return (ROOT / path).read_text(encoding="utf-8")


def find(pattern, path):
    """All matches. A pattern that no longer matches would make a check pass without looking."""
    matches = re.findall(pattern, read(path), re.M)
    if not matches:
        raise LookupError(f"{path}: found nothing like {pattern!r}. Fix the file, or this check")
    return matches


def kh(*args):
    done = subprocess.run([KH, *args, "--help"], capture_output=True, text=True, check=False)
    return done.returncode == 0, done.stdout or done.stderr


def commands(*path):
    """Every kh command that has no commands below it, with its help."""
    text = kh(*path)[1]
    below = re.search(r"^Commands:\n((?:  .*\n)+)", text, re.M)
    if below is None:
        return {" ".join(path): text}
    names = re.findall(r"^  (\w+)", below[1], re.M)
    return {k: v for name in names if name != "help" for k, v in commands(*path, name).items()}


def every_command_in_the_documents_exists():
    shown = set()
    for doc in DOCS:
        for block in re.findall(r"```(?:sh|text)\n(.*?)```", doc.read_text(encoding="utf-8"), re.S):
            for line in re.findall(r"^kh (.+)", block, re.M):
                # Two spaces end the command and begin the remark. `a|b` stands for two commands, `[x]` for an option.
                words = re.split(r"\s{2,}", line)[0].replace("[", "").replace("]", "").split()
                for args in itertools.product(*(word.split("|") for word in words)):
                    # With --help nothing runs, but kh still refuses words and flags that it does not know.
                    ok, text = kh(*args)
                    want(ok, f"{doc.name}: `kh {' '.join(args)}`: {text.strip().splitlines()[0]}")
                    shown.add(" ".join(args) + " ")
    for command in commands():
        want(any(s.startswith(command + " ") for s in shown), f"no document shows `kh {command}`")


def exit_codes():
    codes = dict(find(r"^\| (\d+) \| (.+) \|$", "README.md"))
    help_text = kh()[1].partition("Exit codes:\n")[2].partition("\n\n")[0]
    same("exit codes in README.md", set(codes), set(re.findall(r"^  (\d+) ", help_text, re.M)))
    finds = {command for command, text in commands().items() if "Exits with 2" in text}
    same("commands that exit with 2 in README.md", set(re.findall(r"`kh ([\w ]+)`", codes.get("2", ""))), finds)


def safety_rules():
    guard = read("crates/keephouse-core/src/guard.rs").partition("#[cfg(test)]")[0]
    flags = re.compile(r"--accept-[\w-]+")
    real = {}
    for refusal in guard.split("Refusal::new(")[1:]:
        real[re.match(r'\s*"([\w-]+)"', refusal)[1]] = set(flags.findall(refusal))
    documented = {rule: set(flags.findall(rest)) for rule, rest in find(r"^\| `([\w-]+)` \|(.*)", "docs/safety.md")}
    same("rules, and the flags that override them, in docs/safety.md", documented, real)
    same("flags that accept a loss in README.md", set(flags.findall(read("README.md"))), set().union(*real.values()))


def what_a_refusal_looks_like():
    def shape(text):
        return re.sub(r"- .+ \[[\w-]+\]|Fix: .+", "...", textwrap.dedent(text).strip())

    text = r"^( *Refused:\n(?: +.+\n)+?) *"
    documented = find(text + "```", "docs/safety.md")[0]
    printed = find(text + '"', "crates/keephouse-cli/tests/commands.rs")[0]
    same("a refusal in docs/safety.md", shape(documented), shape(printed))


def the_local_cluster_has_the_right_name():
    real = find(r'CLICKHOUSE_CLUSTER: &str = "(\w+)"', "crates/keephouse-docker/src/user_data.rs")[0]
    for doc in DOCS:
        for block in re.findall(r"```toml\n(.*?)```", doc.read_text(encoding="utf-8"), re.S):
            if 'provider = "docker"' in block:
                same(f"the Docker cluster in {doc.name}", re.findall(r'clickhouse_cluster = "(.*?)"', block), [real])


def the_iam_examples_cannot_move_a_node():
    """Nobody may change the cluster tag with the permission to write operation tags."""
    # The longest first, in case one name is the start of another.
    examples = sorted(find(r"^\| `([A-Z_]+)` \| .* \| `(.+?)` \|$", "docs/iam.md"), key=lambda e: -len(e[0]))
    cluster_tag = find(r'pub const CLUSTER: &str = "(.+?)"', "crates/keephouse-core/src/tags.rs")[0]
    writes = 0
    for policy in find(r"```json\n((?:.*\n)+?)```", "docs/iam.md"):
        for word, example in examples:
            policy = re.sub(rf"\b{word}(?![A-Z_])", example, policy)
        for statement in json.loads(policy)["Statement"]:
            pattern = statement.get("Condition", {}).get("ForAllValues:StringLike", {}).get("aws:TagKeys")
            if pattern and statement["Action"] == "ec2:CreateTags":
                writes += 1
                want(not fnmatchcase(cluster_tag, pattern), f"docs/iam.md: `{pattern}` also covers `{cluster_tag}`")
    want(writes == 1, f"docs/iam.md: {writes} statements write operation tags, not 1")


def the_small_build_is_small():
    """What CONTRIBUTING.md offers to people with little memory must not compile the EC2 SDK."""
    excludes = re.findall(r"^cargo test --workspace((?: --exclude [\w-]+)+)", read("CONTRIBUTING.md"), re.M)
    want(len(excludes) == 1, "CONTRIBUTING.md: no tests for people with less memory than aws-sdk-ec2 needs")
    for exclude in excludes:
        tree = ["cargo", "tree", "--locked", "--workspace", "--prefix", "none", *exclude.split()]
        built = subprocess.run(tree, cwd=ROOT, capture_output=True, text=True, check=True).stdout
        want("aws-sdk-ec2 " not in built, f"CONTRIBUTING.md: `{exclude.strip()}` still builds aws-sdk-ec2")


def lists_that_must_match():
    crates = {p.parent.name for p in ROOT.glob("crates/*/Cargo.toml")}
    same("crates in docs/architecture.md", set(find(r"^\| `(keephouse-\w+)` \|", "docs/architecture.md")), crates)
    allowed = find(r"^allow = (\[.*\])", "deny.toml")
    same("licences in .github/about.toml", find(r"^accepted = (\[.*\])", ".github/about.toml"), allowed)


def links():
    for doc in DOCS:
        for link in re.findall(r"\]\((?!https?:)([^)#\s]+)", doc.read_text(encoding="utf-8")):
            target = (doc.parent / link).resolve()
            # A link that leaves the repository goes to a page of the project on GitHub.
            want(target.exists() or ROOT not in target.parents, f"{doc.name}: {link} does not exist")


for check in (
    every_command_in_the_documents_exists,
    exit_codes,
    safety_rules,
    what_a_refusal_looks_like,
    the_local_cluster_has_the_right_name,
    the_iam_examples_cannot_move_a_node,
    the_small_build_is_small,
    lists_that_must_match,
    links,
):
    try:
        check()
    except LookupError as nothing:
        problems.append(str(nothing))

if problems:
    sys.exit("\n".join(problems))
print(f"{len(DOCS)} documents agree with the code")
