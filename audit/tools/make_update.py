"""Make the one-click update from local commits: python audit/tools/make_update.py <base-commit> <out-folder>"""
import pathlib, subprocess, sys

repo = pathlib.Path.cwd()
base, out = sys.argv[1], pathlib.Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)


def git(*a):
    return subprocess.run(["git", "-C", str(repo), *a], capture_output=True, check=True).stdout


def text(*a):
    return git(*a).decode("utf-8").strip()


if text("status", "--porcelain"):
    sys.exit("commit first: there are uncommitted changes")
base = text("rev-parse", base)
tree = text("rev-parse", "HEAD^{tree}")
url = text("remote", "get-url", "origin")
name, email = text("log", "-1", "--format=%an%n%ae").splitlines()
(out / "change.patch").write_bytes(git("format-patch", "--binary", "--stdout", f"{base}..HEAD"))
who = f'-c user.name="{name}" -c user.email={email}'

sh = f'''#!/usr/bin/env bash
set -e
P="$(cd "$(dirname "$0")" && pwd)/change.patch"
W="$(mktemp -d)"
trap 'echo FAILED' ERR
git clone -q -c core.autocrlf=false "${{REPO_URL:-{url}}}" "$W/r"
cd "$W/r"
if [ "$(git rev-parse 'HEAD^{{tree}}')" = "{tree}" ]; then echo "SUCCESS - already applied"; exit 0; fi
if [ "$(git rev-parse HEAD)" != "{base}" ]; then echo "FAILED - GitHub moved since this update was made"; exit 1; fi
git {who} am -q --keep-cr --whitespace=nowarn "$P"
if [ "$(git rev-parse 'HEAD^{{tree}}')" != "{tree}" ]; then echo "FAILED - result differs from what was tested"; exit 1; fi
git push -q origin HEAD
echo SUCCESS
'''
bat = f'''@echo off
setlocal
set "P=%~dp0change.patch"
set "W=%TEMP%\\update_%RANDOM%%RANDOM%"
git clone -q -c core.autocrlf=false {url} "%W%" || goto fail
cd /d "%W%" || goto fail
for /f %%i in ('git log -1 --format^=%%T') do set T=%%i
if "%T%"=="{tree}" (echo SUCCESS - already applied& goto end)
for /f %%i in ('git log -1 --format^=%%H') do set H=%%i
if not "%H%"=="{base}" (echo GitHub moved since this update was made& goto fail)
git {who} am -q --keep-cr --whitespace=nowarn "%P%" || goto fail
for /f %%i in ('git log -1 --format^=%%T') do set T=%%i
if not "%T%"=="{tree}" (echo Result differs from what was tested& goto fail)
git push -q origin HEAD || goto fail
echo SUCCESS
goto end
:fail
echo FAILED
:end
pause
'''
(out / "update.sh").write_text(sh, encoding="utf-8", newline="\n")
(out / "UPDATE.bat").write_text(bat, encoding="utf-8", newline="\r\n")
print(f"update made in {out} | base {base[:7]} | tree {tree[:7]}")
