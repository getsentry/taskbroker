import shutil

from devenv import constants
from devenv.lib import brew, config, proc, uv


def main(context: dict[str, str]) -> int:
    reporoot = context["reporoot"]
    cfg = config.get_repo(reporoot)

    brew.install()

    proc.run(
        (f"{constants.homebrew_bin}/brew", "bundle"),
        cwd=reporoot,
    )

    if not shutil.which("rustup"):
        raise SystemExit("rustup not on PATH. Did you run `direnv allow`?")

    uv.install(
        cfg["uv"]["version"],
        cfg["uv"][constants.SYSTEM_MACHINE],
        cfg["uv"][f"{constants.SYSTEM_MACHINE}_sha256"],
        reporoot,
    )

    print("syncing .venv ...")
    proc.run(
        (
            f"{reporoot}/.devenv/bin/uv",
            "sync",
            "--locked",
            "--quiet",
            "--active",
            "--all-packages",
        ),
    )

    print("installing prek hooks ...")
    proc.run(
        (
            f"{reporoot}/.devenv/bin/uv",
            "run",
            "--locked",
            "prek",
            "install",
            "--prepare-hooks",
            "-f",
        ),
    )

    return 0
