"""Restore approved starter bytes after full path/collision preflight.

Never imports or executes starter code. Existing identical files are accepted;
different files cause the entire preflight to fail before any output is written.
"""

import argparse
import hashlib
import json
import shutil
import stat
import zipfile
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def safe_member(name: str) -> PurePosixPath:
    path = PurePosixPath(name)
    if (
        not name
        or "\\" in name
        or path.is_absolute()
        or any(part in {".", ".."} or ":" in part for part in name.split("/"))
        or path.parts[0] != "Telecom_Churn"
        or any(part.endswith((" ", ".")) for part in path.parts)
    ):
        raise ValueError(f"Unsafe archive member: {name!r}")
    reserved = {"CON", "PRN", "AUX", "NUL"}
    reserved |= {f"{prefix}{n}" for prefix in ("COM", "LPT") for n in range(1, 10)}
    if any(part.split(".")[0].upper() in reserved for part in path.parts):
        raise ValueError(f"Reserved Windows path: {name!r}")
    return path


def restore(root: Path, archive: Path, manifest: dict) -> int:
    root = root.resolve()
    if sha256(archive.read_bytes()) != manifest["archive"]["sha256"]:
        raise ValueError("Starter ZIP SHA-256 does not match the reviewed source")
    plan = []
    with zipfile.ZipFile(archive) as z:
        infos = z.infolist()
        if sum(i.file_size for i in infos) > 64_000_000:
            raise ValueError("Unexpected archive expansion")
        if z.testzip() is not None:
            raise ValueError("ZIP CRC verification failed")
        names = [i.filename for i in infos]
        if len(set(n.casefold() for n in names)) != len(names):
            raise ValueError("Duplicate/case-colliding archive members")
        if set(names) != set(manifest["members"]):
            raise ValueError("Archive inventory differs from manifest")
        for info in infos:
            member = safe_member(info.filename)
            if info.is_dir() or stat.S_ISLNK(info.external_attr >> 16):
                raise ValueError("Unexpected directory or symbolic-link member")
            data = z.read(info)
            if sha256(data) != manifest["members"][info.filename]["sha256"]:
                raise ValueError(f"Member checksum differs: {info.filename}")
            targets = [root / "vendor" / "starter" / Path(*member.parts)]
            if member.parts[1:3] == ("data", "source"):
                targets.append(root / "data" / "source" / member.name)
            for target in targets:
                if not target.resolve().is_relative_to(root):
                    raise ValueError(f"Path escapes project: {target}")
                for parent in (target, *target.parents):
                    if parent == root:
                        break
                    attributes = (
                        getattr(parent.lstat(), "st_file_attributes", 0)
                        if parent.exists() or parent.is_symlink()
                        else 0
                    )
                    if parent.is_symlink() or attributes & 0x400:
                        raise ValueError(f"Link/reparse destination: {parent}")
                    if parent.exists() and parent != target and not parent.is_dir():
                        raise ValueError(f"Parent is not a directory: {parent}")
                if target.exists():
                    if not target.is_file() or target.read_bytes() != data:
                        raise FileExistsError(f"Refusing to overwrite {target}")
                else:
                    plan.append((info.filename, target))
        for name, target in plan:
            target.parent.mkdir(parents=True, exist_ok=True)
            with z.open(name) as source, target.open("xb") as destination:
                shutil.copyfileobj(source, destination)
    return len(plan)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path)
    args = parser.parse_args()
    manifest = json.loads((ROOT / "docs" / "source-manifest.json").read_text())
    archive = args.archive or ROOT / manifest["archive"]["name"]
    print(f"Restored {restore(ROOT, archive, manifest)} files; no overwrites.")


if __name__ == "__main__":
    main()
