#!/usr/bin/env python3
"""Check agent skills against Anthropic's skill authoring best practices and
a set of static security heuristics.

Standard library only. Run from the repository root:

    python3 .github/scripts/check_skills.py            # errors fail, warnings annotate
    python3 .github/scripts/check_skills.py --strict   # warnings fail too

Rule IDs
    BP*  best-practice rules, from
         https://platform.claude.com/docs/en/agents-and-tools/agent-skills/best-practices
    SEC* security heuristics modelled on the categories the skills.sh auditors
         report (hidden characters, remote code, credentials, unverifiable
         dependencies, unapproved system changes). They are a pre-merge proxy,
         not a substitute for those audits.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import unicodedata
from dataclasses import dataclass
from pathlib import Path

NAME_MAX = 64
DESCRIPTION_MAX = 1024
SKILL_MD_MAX_LINES = 500
TOC_THRESHOLD_LINES = 100
RESERVED_WORDS = ("anthropic", "claude")
SUPPORT_DIRS = ("references", "templates", "examples")

XML_TAG = re.compile(r"</?[A-Za-z][^>]*>")
NAME_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
TOC_HEADING = re.compile(r"^##\s+(contents|table of contents)\s*$", re.IGNORECASE | re.MULTILINE)
MD_LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
BACKSLASH_PATH = re.compile(r"\b(?:references|templates|examples|scripts)\\[A-Za-z0-9_.-]")
FIRST_OR_SECOND_PERSON = re.compile(r"^(I|I'll|I can|You|You can|Your)\b")

PIPE_TO_SHELL = re.compile(r"\b(?:curl|wget)\b[^\n|]*\|\s*(?:sudo\s+)?(?:ba|z)?sh\b")
EVAL_CALL = re.compile(r"\beval\s*[(\"'$`]")
DECODE_AND_RUN = re.compile(r"base64\s+(?:-d|--decode)\b|\bb64decode\b")
CREDENTIAL_PATTERNS = {
    "Databricks token": re.compile(r"\bdapi[0-9a-f]{32}\b"),
    "AWS access key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "GitHub token": re.compile(r"\bgh[pousr]_[A-Za-z0-9]{36,}\b|\bgithub_pat_[A-Za-z0-9_]{50,}\b"),
    "Slack token": re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    "Private key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "API key (sk-)": re.compile(r"\bsk-[A-Za-z0-9]{32,}\b"),
    "JWT": re.compile(r"\beyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}\."),
}
SAFETY_HEADING = re.compile(r"^##\s+Safety\b.*$", re.MULTILINE)
APPROVAL_LANGUAGE = re.compile(r"approv|explicit", re.IGNORECASE)
UNPINNED_INSTALLS = (
    # (pattern, how a pinned form looks)
    (re.compile(r"\b(?:pip3?|uv pip)\s+install\s+(?!-r\b)([A-Za-z0-9_.\[\]-]+)(?![=~<>@])"), "name==version"),
    (re.compile(r"\bnpx\s+(?!-)([@A-Za-z0-9_./-]+?)(?:\s|$)"), "name@version"),
    (re.compile(r"\buvx\s+(?!-)([A-Za-z0-9_.-]+)(?:\s|$)"), "name@version"),
)
STATE_CHANGING = re.compile(
    r"bundle\s+(?:deploy|destroy|run)\b|jobs\s+run-now\b|--full-refresh\b|full_refresh\b|\bGRANT\b|\bRESTORE\b"
)
FILE_APPROVAL_LANGUAGE = re.compile(
    r"approv|explicit|do not run|never run|user runs|to the user|proposal|propose|read-only", re.IGNORECASE
)


@dataclass(frozen=True)
class Finding:
    level: str  # "error" or "warning"
    rule: str
    path: str
    line: int
    message: str


def read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def parse_frontmatter(text: str) -> tuple[dict[str, str], int]:
    """Return (fields, first body line). Raises ValueError if frontmatter is absent."""
    lines = text.split("\n")
    if not lines or lines[0].strip() != "---":
        raise ValueError("SKILL.md must start with a '---' frontmatter block")
    for i in range(1, len(lines)):
        if lines[i].strip() == "---":
            fields: dict[str, str] = {}
            for raw in lines[1:i]:
                if ":" in raw and not raw.startswith((" ", "\t")):
                    key, value = raw.split(":", 1)
                    fields[key.strip()] = value.strip().strip("\"'")
            return fields, i + 2
    raise ValueError("frontmatter block is not closed with '---'")


def strip_fences(text: str) -> str:
    """Blank out fenced code blocks, keeping line numbers stable."""
    out, fenced = [], False
    for line in text.split("\n"):
        if line.lstrip().startswith("```"):
            fenced = not fenced
            out.append("")
        else:
            out.append("" if fenced else line)
    return "\n".join(out)


def line_of(text: str, index: int) -> int:
    return text.count("\n", 0, index) + 1


def check_frontmatter(skill_dir: Path, rel: str, text: str, add) -> None:
    try:
        fields, _ = parse_frontmatter(text)
    except ValueError as exc:
        add("error", "BP001", rel, 1, str(exc))
        return

    name = fields.get("name", "")
    description = fields.get("description", "")
    if not name:
        add("error", "BP001", rel, 1, "frontmatter is missing 'name'")
    else:
        if len(name) > NAME_MAX or not NAME_PATTERN.match(name):
            add("error", "BP001", rel, 2,
                f"name '{name}' must be at most {NAME_MAX} characters of lowercase letters, numbers and hyphens")
        if any(word in name for word in RESERVED_WORDS):
            add("error", "BP002", rel, 2, f"name '{name}' contains a reserved word ({', '.join(RESERVED_WORDS)})")
        if XML_TAG.search(name):
            add("error", "BP003", rel, 2, "name must not contain XML tags")
        if name != skill_dir.name:
            add("warning", "BP011", rel, 2, f"name '{name}' differs from its directory '{skill_dir.name}'")

    if not description:
        add("error", "BP004", rel, 1, "frontmatter is missing a non-empty 'description'")
    else:
        if len(description) > DESCRIPTION_MAX:
            add("error", "BP004", rel, 3,
                f"description is {len(description)} characters; the limit is {DESCRIPTION_MAX}")
        if XML_TAG.search(description):
            add("error", "BP003", rel, 3, "description must not contain XML tags")
        if FIRST_OR_SECOND_PERSON.match(description):
            add("warning", "BP010", rel, 3, "write the description in the third person")
        if "use " not in description.lower() and "when" not in description.lower():
            add("warning", "BP010", rel, 3, "description should say when to use the skill, not only what it does")


def check_structure(skill_dir: Path, root: Path, add) -> None:
    skill_md = skill_dir / "SKILL.md"
    rel = skill_md.relative_to(root).as_posix()
    text = read(skill_md)

    line_count = len(text.rstrip("\n").split("\n"))
    if line_count > SKILL_MD_MAX_LINES:
        add("error", "BP005", rel, SKILL_MD_MAX_LINES,
            f"SKILL.md has {line_count} lines; keep it under {SKILL_MD_MAX_LINES} and move detail into references")

    support_files = [
        p for d in SUPPORT_DIRS if (skill_dir / d).is_dir() for p in sorted((skill_dir / d).rglob("*")) if p.is_file()
    ]
    for path in support_files:
        sub = path.relative_to(skill_dir).as_posix()
        prel = path.relative_to(root).as_posix()
        if sub not in text:
            add("error", "BP007", rel, 1,
                f"'{sub}' is not referenced from SKILL.md; link every supporting file directly from it")
        if path.suffix == ".md":
            body = read(path)
            n = len(body.rstrip("\n").split("\n"))
            if n > TOC_THRESHOLD_LINES and not TOC_HEADING.search(body):
                add("error", "BP006", prel, 1,
                    f"{n} lines with no '## Contents' list; add one to files over {TOC_THRESHOLD_LINES} lines")

    for path in [skill_md] + [p for p in support_files if p.suffix == ".md"]:
        prel = path.relative_to(root).as_posix()
        body = read(path)
        for match in BACKSLASH_PATH.finditer(body):
            add("error", "BP009", prel, line_of(body, match.start()), "use forward slashes in file paths")
        for match in MD_LINK.finditer(strip_fences(body)):
            target = match.group(1)
            if re.match(r"^(?:[a-z][a-z0-9+.-]*:|#)", target, re.IGNORECASE):
                continue
            resolved = (path.parent / target.split("#", 1)[0]).resolve()
            if not resolved.exists():
                add("error", "BP008", prel, line_of(body, match.start()), f"link target '{target}' does not exist")


def check_security(path: Path, root: Path, add) -> None:
    rel = path.relative_to(root).as_posix()
    text = read(path)

    for i, line in enumerate(text.split("\n"), start=1):
        for ch in line:
            cat = unicodedata.category(ch)
            if cat in ("Cf", "Co", "Cs") or (cat == "Cc" and ch not in "\t\r\n"):
                add("error", "SEC001", rel, i,
                    f"hidden or control character U+{ord(ch):04X} ({unicodedata.name(ch, 'unnamed')})")
                break

    for match in PIPE_TO_SHELL.finditer(text):
        add("error", "SEC002", rel, line_of(text, match.start()), "downloads and pipes straight into a shell")
    for match in EVAL_CALL.finditer(text):
        add("error", "SEC002", rel, line_of(text, match.start()), "dynamic evaluation with eval")
    for match in DECODE_AND_RUN.finditer(text):
        add("error", "SEC002", rel, line_of(text, match.start()), "decodes base64 content, which can hide instructions or code")

    for label, pattern in CREDENTIAL_PATTERNS.items():
        for match in pattern.finditer(text):
            add("error", "SEC004", rel, line_of(text, match.start()), f"looks like a hardcoded credential ({label})")

    for pattern, pinned_form in UNPINNED_INSTALLS:
        for match in pattern.finditer(text):
            if "<" in match.group(1):  # placeholder such as <package>
                continue
            add("warning", "SEC006", rel, line_of(text, match.start()),
                f"unpinned install of '{match.group(1)}'; pin it as {pinned_form}")

    state = STATE_CHANGING.search(text)
    if state and not FILE_APPROVAL_LANGUAGE.search(text):
        add("warning", "SEC007", rel, line_of(text, state.start()),
            f"mentions state-changing command '{state.group(0)}' but the file has no approval language")


def check_safety_section(skill_dir: Path, root: Path, add) -> None:
    skill_md = skill_dir / "SKILL.md"
    rel = skill_md.relative_to(root).as_posix()
    text = read(skill_md)
    heading = SAFETY_HEADING.search(text)
    if not heading:
        add("error", "SEC005", rel, 1, "SKILL.md needs a '## Safety' section that states the approval rules")
        return
    rest = text[heading.end():]
    next_heading = re.search(r"^## ", rest, re.MULTILINE)
    section = rest[: next_heading.start()] if next_heading else rest
    if not APPROVAL_LANGUAGE.search(section):
        add("error", "SEC005", rel, line_of(text, heading.start()),
            "the Safety section must say that state-changing actions need explicit approval")


def run(root: Path, strict: bool) -> int:
    skills_dir = root / "skills"
    findings: list[Finding] = []

    def add(level: str, rule: str, path: str, line: int, message: str) -> None:
        findings.append(Finding(level, rule, path, line, message))

    skill_dirs = sorted(p.parent for p in skills_dir.glob("*/SKILL.md")) if skills_dir.is_dir() else []
    if not skill_dirs:
        print(f"No skills found under {skills_dir}", file=sys.stderr)
        return 2

    for skill_dir in skill_dirs:
        skill_md = skill_dir / "SKILL.md"
        check_frontmatter(skill_dir, skill_md.relative_to(root).as_posix(), read(skill_md), add)
        check_structure(skill_dir, root, add)
        check_safety_section(skill_dir, root, add)
        for path in sorted(skill_dir.rglob("*")):
            if path.is_file() and path.suffix in (".md", ".yml", ".yaml", ".json", ".py", ".sh", ".sql", ".txt"):
                check_security(path, root, add)

    findings.sort(key=lambda f: (f.level != "error", f.path, f.line, f.rule))
    errors = [f for f in findings if f.level == "error"]
    warnings = [f for f in findings if f.level == "warning"]

    on_github = os.environ.get("GITHUB_ACTIONS") == "true"
    for f in findings:
        if on_github:
            print(f"::{f.level} file={f.path},line={f.line},title={f.rule}::{f.message}")
        else:
            print(f"{f.level.upper():7} {f.rule} {f.path}:{f.line}: {f.message}")

    summary = [
        "## Skill checks",
        "",
        f"Checked {len(skill_dirs)} skill(s): " + ", ".join(f"`{d.name}`" for d in skill_dirs),
        "",
        f"**{len(errors)} error(s), {len(warnings)} warning(s)**",
    ]
    if findings:
        summary += ["", "| Level | Rule | Location | Message |", "|---|---|---|---|"]
        summary += [
            f"| {f.level} | {f.rule} | `{f.path}:{f.line}` | {f.message.replace('|', '/')} |" for f in findings
        ]
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write("\n".join(summary) + "\n")

    print(f"\n{len(errors)} error(s), {len(warnings)} warning(s) across {len(skill_dirs)} skill(s)")
    return 1 if errors or (strict and warnings) else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", default=".", help="repository root (default: current directory)")
    parser.add_argument("--strict", action="store_true", help="treat warnings as errors")
    args = parser.parse_args()
    return run(Path(args.root).resolve(), args.strict)


if __name__ == "__main__":
    sys.exit(main())
