# /// script
# dependencies = [
#   "tomlkit",
#   "dunamai",
# ]
# ///

from pathlib import Path

import tomlkit
from dunamai import Style, Version

if __name__ == "__main__":
    cargo_path = Path("Cargo.toml")
    version_path = Path() / "disco-parquet-pyo3" / "python" / "disco" / "parquet" / "_version.py"

    version = Version.from_git()
    serialized_version = version.serialize(style=Style.SemVer)

    print("Current version is:", serialized_version)

    with cargo_path.open("r") as path:
        cargo_toml = tomlkit.load(path)

    cargo_toml["workspace"]["package"]["version"] = serialized_version

    with cargo_path.open("w") as path:
        tomlkit.dump(cargo_toml, path)

    version_path.write_text(f'VERSION = "{serialized_version}"')

    print(f"Set version {serialized_version} in `Cargo.toml` and `__version__`.")
