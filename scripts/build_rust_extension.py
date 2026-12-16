"""Build the Rust core as a Python extension and place it next to storage_core.py.

    python scripts/build_rust_extension.py            # release build (default)
    python scripts/build_rust_extension.py --debug    # unoptimised, faster to build
    python scripts/build_rust_extension.py --clean    # remove the built extension

The extension is built for the interpreter running this script (cargo is told
which one through PYO3_PYTHON) and copied to the repository root as
``rust_storage_core<EXT_SUFFIX>``, e.g. ``rust_storage_core.cp311-win_amd64.pyd``.
Python's import system prefers an extension module over a ``.py`` file of the
same name in the same directory, so from then on ``import rust_storage_core``
loads the compiled engine and ``storage_core`` selects the Rust backend.

Why not ``maturin develop``: it installs into site-packages, but the repository
root comes first on ``sys.path`` whenever you run from it (and the test suite
puts it there explicitly), so the ``.py`` file would shadow the installed
extension and the Rust backend would never be selected.

Needs cargo on PATH or in ~/.cargo/bin. On Windows with the GNU toolchain it
also needs MinGW's ``dlltool`` on PATH, which PyO3 uses to generate the import
library for python3XX.dll.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE_NAME = "rust_storage_core"
CRATE = "storage_core"


def find_cargo() -> str:
    cargo = shutil.which("cargo")
    if cargo:
        return cargo
    fallback = Path.home() / ".cargo" / "bin" / ("cargo.exe" if os.name == "nt" else "cargo")
    if fallback.exists():
        return str(fallback)
    sys.exit("cargo not found: install Rust from https://rustup.rs or put cargo on PATH")


def built_library(profile_dir: Path) -> Path:
    """The cdylib cargo produced, whose name depends on the platform."""
    if sys.platform == "win32":
        name = f"{CRATE}.dll"
    elif sys.platform == "darwin":
        name = f"lib{CRATE}.dylib"
    else:
        name = f"lib{CRATE}.so"
    path = profile_dir / name
    if not path.exists():
        sys.exit(f"cargo reported success but {path} does not exist")
    return path


def destination() -> Path:
    suffix = sysconfig.get_config_var("EXT_SUFFIX") or (".pyd" if os.name == "nt" else ".so")
    return REPO_ROOT / f"{MODULE_NAME}{suffix}"


def stamp_path() -> Path:
    return REPO_ROOT / f"{MODULE_NAME}.build.json"


def rustc_info(cargo: str) -> dict:
    rustc = shutil.which("rustc") or str(Path(cargo).with_name(Path(cargo).name.replace("cargo", "rustc")))
    out = subprocess.run([rustc, "-vV"], capture_output=True, text=True, check=True).stdout
    fields = dict(line.split(": ", 1) for line in out.splitlines() if ": " in line)
    return {"rustc": out.splitlines()[0], "target": fields.get("host", "unknown")}


def clean() -> None:
    removed = False
    if stamp_path().exists():
        stamp_path().unlink()
    for path in REPO_ROOT.glob(f"{MODULE_NAME}.*"):
        if path.suffix in {".pyd", ".so"}:
            path.unlink()
            print(f"removed {path.name}")
            removed = True
    if not removed:
        print("no built extension to remove")


def build(release: bool) -> Path:
    cargo = find_cargo()
    cmd = [cargo, "build", "-p", CRATE, "--features", "python-bindings"]
    if release:
        cmd.append("--release")

    env = dict(os.environ, PYO3_PYTHON=sys.executable)
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=REPO_ROOT, env=env, check=True)

    library = built_library(REPO_ROOT / "target" / ("release" if release else "debug"))
    target = destination()
    shutil.copy2(library, target)
    print(f"copied {library.relative_to(REPO_ROOT)} -> {target.name}", flush=True)

    # Recorded so the benchmark can report, and insist on, a release build.
    stamp = {
        "profile": "release" if release else "debug",
        **rustc_info(cargo),
        "python": sys.version.split()[0],
        "extension": target.name,
    }
    stamp_path().write_text(json.dumps(stamp, indent=2) + "\n", encoding="utf-8")
    return target


def verify(target: Path) -> None:
    """Import the module in a fresh interpreter and check it is the extension."""
    probe = (
        "import sys; sys.path.insert(0, sys.argv[1]);"
        "import rust_storage_core as m, storage_core;"
        "assert hasattr(m, 'RustStorageEngine'), 'extension did not load';"
        "print('loaded', m.__file__);"
        "print('storage_core.active_backend() =', storage_core.active_backend())"
    )
    subprocess.run([sys.executable, "-c", probe, str(REPO_ROOT)], check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--debug", action="store_true", help="unoptimised build")
    parser.add_argument("--clean", action="store_true", help="remove the built extension")
    args = parser.parse_args()

    if args.clean:
        clean()
        return

    target = build(release=not args.debug)
    verify(target)


if __name__ == "__main__":
    main()
