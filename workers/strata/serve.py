"""Start the Strata server for the broker from its own folder.

usage: python serve.py ROOT HOST PORT

ROOT holds `control/` (the unpacked release), `components/`, `data/`, the
profile `broker.json` made by `strata setup`, and `broker.token`. The key goes
through the environment so that it never shows up in a process list.
"""
import os
from pathlib import Path
import subprocess
import sys


def main():
    root, host, port = Path(sys.argv[1]).resolve(), sys.argv[2], sys.argv[3]
    control = root / "control"
    env = dict(
        os.environ,
        STRATA_API_KEY=(root / "broker.token").read_text(encoding="utf-8").strip(),
        STRATA_HOME=str(root / "home"),
        STRATA_COMPONENTS_DIR=str(root / "components"),
        STRATA_DATA_DIR=str(root / "data"),
    )
    command = [str(control / "python" / "python.exe"), "-X", "utf8", str(control / "strata.py"),
               "serve", "--profile", str(root / "broker.json"),
               "--host", host, "--port", port, "--offline"]
    with (root / "serve.log").open("w", encoding="utf-8") as log:
        return subprocess.call(command, cwd=root, env=env, stdin=subprocess.DEVNULL,
                               stdout=log, stderr=subprocess.STDOUT)


if __name__ == "__main__":
    raise SystemExit(main())
