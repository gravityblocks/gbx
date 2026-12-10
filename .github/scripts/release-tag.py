"""Print the release tag for a binary crate, from its version at a commit."""

import re
import subprocess
import sys
import tomllib


def manifest(target, path):
    return tomllib.loads(subprocess.check_output(["git", "show", f"{target}:{path}"], text=True))


def release_tag(crate, target):
    version = manifest(target, f"crates/{crate}/Cargo.toml")["package"]["version"]
    number = r"(?:0|[1-9][0-9]*)"
    match = re.fullmatch(rf"({number}\.{number}\.{number})(?:-(?:alpha|beta)\.{number})?", version)
    if match is None:
        raise ValueError(f"{crate} version must be MAJOR.MINOR.PATCH, optionally -alpha.N or -beta.N")

    tag = f"{crate}-v{version}"
    for existing in {tag, f"{crate}-v{match[1]}"}:
        result = subprocess.run(
            ["git", "rev-parse", "--quiet", "--verify", f"refs/tags/{existing}"],
            stdout=subprocess.DEVNULL,
            check=False,
        )
        if result.returncode == 0:
            raise ValueError(f"{existing} already exists; bump the {crate} version before releasing")
        if result.returncode != 1:
            raise ValueError(f"could not check whether {existing} exists")
    return tag


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        sys.exit("usage: release-tag.py CRATE [COMMIT]")
    try:
        print(release_tag(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "HEAD"))
    except (ValueError, KeyError, subprocess.CalledProcessError) as error:
        sys.exit(f"Error: {error}")
