"""Runs the shell scripts and programs the book prints, as the book prints them.

Usage: python3 tests/integration/doc_programs.py <basalt binary>
A fence under `<!-- file: NAME -->` in docs/tools/shell.md or docs/tools/programs.md is
written to NAME and run; the pipe example, there and in README.md, must print what the
page shows. A language whose runtime is not installed is skipped; the C# programs,
which need a project to build, and Java's session, which needs Jackson, are not run.
Prints PASS/FAIL lines; exits non-zero on any failure. Standard library only.
"""

import os
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CITIES = "id,city\n1,Campinas\n2,Santos\n3,Jundiai\n"
ORDERS = "id,region,amount\n1,north,120.50\n2,south,80.00\n3,north,42.25\n4,east,310.00\n"
FROM_TWO = "2 Santos\n3 Jundiai\n"
FROM_TWO_CSV = "id,city\n2,Santos\n3,Jundiai\n"
FLAKY = """#!/bin/sh
echo try >>"$0.log"
[ "$(wc -l <"$0.log")" -ge "$SUCCEED_AT" ] || exit "$FAIL_WITH"
"""


def page(path):
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return f.read()


def files(text):
    """The named fences of a page, as (name, text)."""
    return re.findall(r"<!-- file: (\S+) -->\n```\w+\n(.*?)^```$", text, re.S | re.M)


def pipe_example(text):
    """The `cat orders.csv` fence of a page: the command typed, and what it prints."""
    fence = re.search(r"```console\n\$ (cat orders\.csv.*?)^```$", text, re.S | re.M).group(1)
    command, output = re.split(r"(?<=column -t -s,)\n", fence, maxsplit=1)
    return command, output


def write(path, text, mode=0o644):
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    os.chmod(path, mode)


passed = failed = 0


def check(name, got, want):
    global passed, failed
    if got == want:
        passed += 1
        print(f"PASS {name}")
    else:
        failed += 1
        print(f"FAIL {name}\n  got  {got!r}\n  want {want!r}")


def main():
    binary = os.path.abspath(sys.argv[1])
    with tempfile.TemporaryDirectory() as work, tempfile.TemporaryDirectory() as bin_dir:
        os.symlink(binary, os.path.join(bin_dir, "basalt"))
        env = dict(os.environ, PATH=bin_dir + os.pathsep + os.environ["PATH"])

        def run(args, env=env, cwd=work):
            r = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True, timeout=120)
            return r.returncode, r.stdout, r.stderr

        shell, programs = page("docs/tools/shell.md"), page("docs/tools/programs.md")
        for name, text in files(shell) + files(programs):
            write(os.path.join(work, name), text, 0o755 if name.endswith(".sh") else 0o644)
        write(os.path.join(work, "cities.csv"), CITIES)
        write(os.path.join(work, "orders.csv"), ORDERS)

        script = os.path.join(work, "cities.sh")
        check("doc shell: the wrapper runs its script from any folder", run([script, "2"], cwd="/"), (0, FROM_TWO_CSV, ""))
        refusal = re.search(r"^cities\.sql: error: .*$", shell, re.M).group(0) + "\n"
        check("doc shell: a bad value is refused as the page shows", run([script, "two"]), (1, "", refusal))
        check("doc shell: a query inside the shell script", run(["./names.sh", "2"]), (0, "Jundiai\nSantos\n", ""))

        if shutil.which("column"):
            for name, text in (("docs/tools/shell.md", shell), ("README.md", page("README.md"))):
                command, output = pipe_example(text)
                check(f"doc shell: the pipe in {name}", run(["sh", "-c", command]), (0, output, ""))

        for name, code, succeed_at, want in (
            ("tries a transient failure again", 75, 3, (0, 3)),
            ("gives up after four tries", 75, 9, (75, 4)),
            ("stops at a permanent failure", 1, 9, (1, 1)),
        ):
            with tempfile.TemporaryDirectory() as fake:
                write(os.path.join(fake, "basalt"), FLAKY, 0o755)
                write(os.path.join(fake, "sleep"), "#!/bin/sh\n", 0o755)
                flaky = dict(env, PATH=fake + os.pathsep + env["PATH"], SUCCEED_AT=str(succeed_at), FAIL_WITH=str(code))
                status = run(["./retry.sh"], env=flaky)[0]
                with open(os.path.join(fake, "basalt.log"), encoding="utf-8") as log:
                    check(f"doc shell: the retry loop {name}", (status, len(log.readlines())), want)

        for runtime, name, want in (
            ("python3", "once.py", FROM_TWO),
            ("python3", "session.py", FROM_TWO),
            ("node", "once.mjs", FROM_TWO),
            ("node", "session.mjs", FROM_TWO),
            ("java", "Once.java", FROM_TWO_CSV),
        ):
            if shutil.which(runtime):
                check(f"doc programs: {name}", run([runtime, name]), (0, want, ""))

    print(f"==> doc programs: {passed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
