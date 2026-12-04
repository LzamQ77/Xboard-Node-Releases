#!/usr/bin/env python3
"""Build Linux release assets, or rebuild their binaries from the offline source archive."""

import argparse
from datetime import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import tarfile
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]
GO = "go1.26.10"
DEFAULT_TAG = "v1.14.0-lzamq.1"
TAGS = "with_quic with_utls with_wireguard with_acme with_clash_api"
ARCHES = ("amd64", "arm64")
PROGRAMS = ("xboard-node", "xbctl")
LEGAL = re.compile(r"^(?:licen[cs]es?|copying|notice|authors|copyright|patents|credits|unlicense|third.party.notices?)(?:$|[._ -])", re.I)
SOURCE_ASSET = "corresponding-source.tar.gz"


def run(args, cwd, **kwargs):
    return subprocess.run(args, cwd=cwd, check=True, **kwargs)


def output(args, cwd, **kwargs):
    return run(args, cwd, stdout=subprocess.PIPE, **kwargs).stdout


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as data:
        for chunk in iter(lambda: data.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def json_objects(data):
    decoder = json.JSONDecoder()
    data = data.decode().lstrip()
    while data:
        value, end = decoder.raw_decode(data)
        yield value
        data = data[end:].lstrip()


def go_environment(offline=False):
    env = dict(os.environ, GOENV="off", GOFLAGS="", GOWORK="off", GOTOOLCHAIN="local",
               CGO_ENABLED="0", GOOS="linux", GOAMD64="v1", GOARM64="v8.0", GOEXPERIMENT="")
    if offline:
        env.update(GOPROXY="off", GOSUMDB="off", GONOPROXY="none", GOVCS="*:off")
    return env


def git_files(repo):
    # Only paths in the release commit can enter the public source snapshot.
    return [os.fsdecode(path) for path in output(["git", "ls-files", "-z"], repo).split(b"\0") if path]


def copy_tracked(source, target, names):
    for name in names:
        relative = PurePosixPath(name)
        require(not relative.is_absolute() and ".." not in relative.parts
                and ".git" not in relative.parts, "Invalid release path")
        original = source / name
        require(original.is_file() and not original.is_symlink(), f"Expected a regular source file: {name}")
        destination = target / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(original, destination)


def checkout(source, work, metadata, raw_commit):
    # Restore just the public release commit, with no remote URLs or ancestor objects.
    names = metadata["tracked"]
    copy_tracked(source, work, names)
    git = ["git", "-c", "core.autocrlf=false", "-c", "core.filemode=true"]
    run([*git, "init", "--quiet", "--template=", "-b", "release"], work)
    paths = b"\0".join(os.fsencode(name) for name in names) + b"\0"
    run([*git, "--literal-pathspecs", "add", "--force", "--pathspec-from-file=-", "--pathspec-file-nul"],
        work, input=paths)
    tree = output([*git, "write-tree"], work).decode().strip()
    require(raw_commit.startswith(f"tree {tree}\n".encode()), "Checked-out public source tree differs from the release")
    commit = output([*git, "hash-object", "-w", "-t", "commit", "--stdin"], work, input=raw_commit).decode().strip()
    require(commit == metadata["commit"], "Release commit object does not match")
    if b"\nparent " in raw_commit.partition(b"\n\n")[0]:
        (work / ".git/shallow").write_text(commit + "\n")
    run([*git, "update-ref", "refs/heads/release", commit], work)
    run([*git, "tag", metadata["tag"], commit], work)


def compile_programs(work, bundle, metadata, env):
    require(output(["go", "env", "GOVERSION"], work, env=env).decode().strip() == GO,
            f"Install {GO} to reproduce this release")
    linked = {}
    for arch in ARCHES:
        arch_env = dict(env, GOARCH=arch)
        for name in PROGRAMS:
            binary = bundle / f"{name}-linux-{arch}"
            cmd = ["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=true", "-ldflags",
                   f"-s -w -X main.version={metadata['tag']} -X main.buildTime={metadata['built_at']}"]
            if name == "xboard-node":
                cmd.extend(["-tags", TAGS])
            run([*cmd, "-o", binary, f"./cmd/{name}"], work, env=arch_env)
            info = json.loads(output(["go", "version", "-m", "-json", binary], work, env=arch_env))
            settings = {item["Key"]: item["Value"] for item in info["Settings"]}
            required = {"vcs.revision": metadata["commit"], "vcs.modified": "false",
                        "GOOS": "linux", "GOARCH": arch, "CGO_ENABLED": "0", "-trimpath": "true"}
            if name == "xboard-node":
                required["-tags"] = TAGS.replace(" ", ",")
            require(info["GoVersion"] == GO and info["Main"]["Version"] == metadata["tag"]
                    and all(settings.get(k) == v for k, v in required.items()),
                    f"Unexpected toolchain, version, architecture or build settings in {binary.name}")
            for dep in info["Deps"]:
                actual = dep.get("Replace", dep)
                linked[(actual["Path"], actual["Version"])] = dep["Path"]
    return linked


def collect_module_sources(work, materials, linked, env):
    # The build started with an empty module cache. Preserve its actual proxy reads
    # so an offline machine with an empty cache resolves exactly the same packages.
    download = Path(env["GOMODCACHE"]) / "cache/download"
    proxy = materials / "go-proxy"
    sums = {tuple(line.split()) for line in (work / "go.sum").read_text().splitlines()}
    keys = sorted(linked)
    downloads = output(["go", "mod", "download", "-json", *[f"{p}@{v}" for p, v in keys]], work, env=env)
    rows = []
    for module in json_objects(downloads):
        path, version = module["Path"], module["Version"]
        require((path, version, module["Sum"]) in sums, f"Missing locked source checksum for {path}@{version}")
        zip_path = Path(module["Zip"])
        module_id = f"{path}@{version}"
        archive_path = zip_path.relative_to(download)
        notices = []
        with zipfile.ZipFile(zip_path) as archive:
            for entry in archive.infolist():
                if entry.is_dir() or not LEGAL.match(PurePosixPath(entry.filename).name):
                    continue
                member = PurePosixPath(entry.filename)
                require(not member.is_absolute() and ".." not in member.parts, "Invalid module archive member")
                relative = member.relative_to(module_id)
                notice = materials / "licenses" / module_id / relative
                notice.parent.mkdir(parents=True, exist_ok=True)
                notice.write_bytes(archive.read(entry))
                notices.append(str(relative))
        require(any("/" not in n and re.match(r"^(?:licen[cs]e|copying|unlicense)(?:$|[._ -])", n, re.I)
                    for n in notices), f"Missing root license for {module_id}")
        rows.append({"module": module_id, "linked_as": linked[(path, version)], "go_sum": module["Sum"],
                     "source": str(archive_path), "source_sha256": digest(zip_path), "notices": sorted(notices)})
    require(len(rows) == len(keys), "Incomplete corresponding module source inventory")
    write_json(materials / "MODULES.json", sorted(rows, key=lambda r: r["module"]))
    gpl = [materials / "licenses" / f"{p}@{v}" / "LICENSE" for p, v in keys if p == "github.com/enfein/mieru/v3"]
    require(len(gpl) == 1 and "END OF TERMS AND CONDITIONS" in gpl[0].read_text(), "Full GPLv3 text missing")
    shutil.copyfile(gpl[0], materials / "COPYING-GPL-3.0")
    for path in download.rglob("*"):
        if path.parent.name == "@v" and path.suffix in (".info", ".mod", ".zip") and path.is_file():
            dest = proxy / path.relative_to(download)
            dest.parent.mkdir(parents=True, exist_ok=True)
            if path.suffix == ".info":
                # The public proxy needs Version and Time. Exclude host-specific VCS origin metadata.
                info = json.loads(path.read_bytes())
                write_json(dest, {k: info[k] for k in ("Version", "Time") if k in info})
            else:
                shutil.copyfile(path, dest)


def archive_source(destination, work, materials, metadata, env):
    goroot = Path(output(["go", "env", "GOROOT"], work, env=env).decode().strip())
    epoch = int(datetime.fromisoformat(metadata["built_at"]).timestamp())

    def normalize(member):
        member.mtime = epoch
        member.uid = member.gid = 0
        member.uname = member.gname = ""
        member.pax_headers = {}
        if member.isfile():
            member.mode = 0o755 if member.mode & 0o111 else 0o644
        return member

    with destination.open("wb") as raw, gzip.GzipFile(fileobj=raw, filename="", mode="wb", mtime=epoch, compresslevel=1) as gz:
        with tarfile.open(fileobj=gz, mode="w|") as tar:
            for name in metadata["tracked"]:
                tar.add(work / name, "project/" + name, filter=normalize)
            tar.add(materials, "release", filter=normalize)
            for name in ("VERSION", "LICENSE", "PATENTS", "src"):
                tar.add(goroot / name, "go/" + name, filter=normalize)


def publish(bundle, scratch, tag):
    require(re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+-lzamq\.[0-9]+", tag), "Invalid release tag")
    require(not output(["git", "status", "--porcelain", "--untracked-files=normal"], ROOT),
            "Commit the intended public sources before building")
    revision = output(["git", "rev-parse", "HEAD"], ROOT).decode().strip()
    raw_commit = output(["git", "cat-file", "commit", revision], ROOT)
    metadata = {"tag": tag, "commit": revision, "go": GO, "tracked": git_files(ROOT),
                "built_at": output(["git", "show", "-s", "--format=%cI", revision], ROOT).decode().strip()}
    work = scratch / "work"
    checkout(ROOT, work, metadata, raw_commit)
    env = go_environment()
    require(output(["go", "env", "GOVERSION"], work, env=env).decode().strip() == GO, f"Install {GO}")
    local_cache = Path(output(["go", "env", "GOMODCACHE"], work, env=env).decode().strip()) / "cache/download"
    if local_cache.is_dir():
        # For a first build on CI the configured Go proxy supplies any cache misses.
        configured = output(["go", "env", "GOPROXY"], work, env=env).decode().strip()
        env["GOPROXY"] = local_cache.resolve().as_uri() + "," + configured
    env["GOMODCACHE"] = str(scratch / "modules")
    linked = compile_programs(work, bundle, metadata, env)
    materials = scratch / "materials"
    materials.mkdir()
    (materials / "commit.raw").write_bytes(raw_commit)
    metadata["binaries"] = {f.name: digest(f) for f in sorted(bundle.iterdir())}
    write_json(materials / "build.json", metadata)
    collect_module_sources(work, materials, linked, env)
    archive_source(bundle / SOURCE_ASSET, work, materials, metadata, env)
    shutil.copy2(work / "install.sh", bundle / "install.sh")
    checksums = "".join(f"{digest(f)}  {f.name}\n" for f in sorted(bundle.iterdir()))
    (bundle / "SHA256SUMS").write_text(checksums, encoding="ascii")
    print(f"Built {len(metadata['binaries'])} binaries with {len(linked)} linked dependency modules from {revision}")


def rebuild(bundle, scratch):
    materials = ROOT.parent / "release"
    metadata = json.loads((materials / "build.json").read_text())
    work = scratch / "work"
    checkout(ROOT, work, metadata, (materials / "commit.raw").read_bytes())
    env = dict(go_environment(offline=True), GOMODCACHE=str(scratch / "empty-modcache"),
               GOPROXY=(materials / "go-proxy").resolve().as_uri())
    compile_programs(work, bundle, metadata, env)
    require({f.name: digest(f) for f in bundle.iterdir()} == metadata["binaries"], "Binary reproduction failed")
    print(f"Reproduced all four Linux binaries for {metadata['commit']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for verified assets, outside the source tree")
    parser.add_argument("--tag", default=DEFAULT_TAG)
    parser.add_argument("--rebuild", action="store_true", help="from an extracted corresponding-source archive")
    args = parser.parse_args()
    target = args.output.resolve()
    require(not target.exists() and target != ROOT and ROOT not in target.parents,
            "Use a new output directory outside the source tree")
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        scratch = Path(tmp)
        bundle = scratch / "bundle"
        bundle.mkdir()
        if args.rebuild:
            rebuild(bundle, scratch)
        else:
            publish(bundle, scratch, args.tag)
        bundle.rename(target)


if __name__ == "__main__":
    main()
