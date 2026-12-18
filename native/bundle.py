"""Package compiled libraries with their headers and license notices."""

import argparse
import gzip
import io
import json
import os
from pathlib import Path
import plistlib
import subprocess
import tarfile
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parent
DIST = ROOT / "dist"
TARGETS = {
    "darwin_arm64": "aarch64-apple-darwin",
    "darwin_amd64": "x86_64-apple-darwin",
    "linux_arm64": "aarch64-unknown-linux-gnu",
    "linux_amd64": "x86_64-unknown-linux-gnu",
    "apple": "aarch64-apple-ios",
    "android": "aarch64-linux-android",
}


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def rust_notices(*toolchain):
    sysroot = Path(command("rustc", *toolchain, "--print", "sysroot"))
    docs = sysroot / "share/doc/rust"
    directory = "rust-" + command("rustc", *toolchain, "--version").split()[1]
    files = [docs / "COPYRIGHT-library.html", *sorted((docs / "licenses").glob("*.txt"))]
    if len(files) < 2:
        raise RuntimeError("The Rust toolchain is missing its library license texts")
    return {f"{directory}/{f.relative_to(docs)}": f.read_bytes() for f in files}


def notices(platform):
    metadata = json.loads(command(
        "cargo", "metadata", "--offline", "--locked", "--format-version", "1",
        "--filter-platform", TARGETS[platform],
    ))
    files = rust_notices()
    version = None
    for package in metadata["packages"]:
        path = Path(package["manifest_path"]).parent
        if path == ROOT:
            version = package["version"]
            continue
        if package["license"] not in {"MIT", "MIT OR Apache-2.0", "MIT/Apache-2.0"}:
            raise RuntimeError(f"Check the license of {package['name']} before bundling")
        license_path = path / ("LICENSE" if package["license"] == "MIT" else "LICENSE-MIT")
        name = f"{package['name']}-{package['version']}"
        files[f"{name}/LICENSE"] = license_path.read_bytes()
        for notice in path.glob("NOTICE*"):
            files[f"{name}/{notice.name}"] = notice.read_bytes()
    if version is None:
        raise RuntimeError("Missing package metadata")
    if platform == "android":
        ndk = Path(os.environ.get("ANDROID_NDK_HOME") or os.environ["ANDROID_NDK_ROOT"])
        for name in ["NOTICE", "NOTICE.toolchain"]:
            files[f"ndk/{name}"] = (ndk / name).read_bytes()
    if platform == "apple" and any((DIST / "CSeikaiStream.xcframework").glob("tvos-*")):
        files.update(rust_notices("+nightly"))
    return version, {f"ThirdPartyNotices/{k}": v for k, v in files.items()}


def check_paths(files):
    prefixes = {str(ROOT).encode(), str(Path.home()).encode(), b"/Users/", b"/var/folders/",
                b"/private/var/", b"/Volumes/", b"/home/"}
    for name, data in files.items():
        if name.endswith((".a", ".so")) and any(p in data for p in prefixes):
            raise RuntimeError(f"Build path in {name}. Rebuild with --remap-path-prefix")


def apple_files(framework):
    files = {"Info.plist": (framework / "Info.plist").read_bytes()}
    libraries = plistlib.loads(files["Info.plist"])["AvailableLibraries"]
    universal = {"arm64", "x86_64"}
    expected = {
        ("macos", ""): universal,
        ("ios", ""): {"arm64"}, ("ios", "simulator"): universal,
        ("tvos", ""): {"arm64"}, ("tvos", "simulator"): universal,
    }
    for lib in libraries:
        platform = lib["SupportedPlatform"], lib.get("SupportedPlatformVariant", "")
        archs = expected.pop(platform, None)
        if archs != set(lib["SupportedArchitectures"]):
            raise RuntimeError(f"Unexpected slice {platform}. Build with TVOS=1 UNIVERSAL=1")
        directory = lib["LibraryIdentifier"]
        if Path(directory).name != directory or lib["LibraryPath"] != "libseikai_stream.a":
            raise RuntimeError(f"Unexpected library path for {platform}")
        archive = framework / directory / "libseikai_stream.a"
        if set(command("xcrun", "lipo", "-archs", archive).split()) != archs:
            raise RuntimeError(f"Architecture mismatch in {archive}")
        files[f"{directory}/{archive.name}"] = archive.read_bytes()
        for header in ["module.modulemap", "seikai_stream.h"]:
            path = f"{directory}/Headers/{header}"
            data = (framework / path).read_bytes()
            if lib["HeadersPath"] != "Headers" or data != (ROOT / "include" / header).read_bytes():
                raise RuntimeError(f"Stale headers in {directory}")
            files[path] = data
    if expected:
        raise RuntimeError("Missing Apple slices. Build with TVOS=1 UNIVERSAL=1")
    return files


def android_files(name):
    with zipfile.ZipFile(DIST / name) as archive:
        files = {key: archive.read(key) for key in ["AndroidManifest.xml", "classes.jar", "proguard.txt"]}
        for abi in ["arm64-v8a", "x86_64"]:
            path = f"{abi}/libseikai_stream.so"
            key = f"jni/{path}"
            if key not in archive.namelist():
                raise RuntimeError(f"Missing {abi} in {name}. Build with UNIVERSAL=1")
            data = archive.read(key)
            if not data or data != (ROOT / "target/android/jniLibs" / path).read_bytes():
                raise RuntimeError(f"Stale {abi} library in {name}")
            files[key] = data
    with zipfile.ZipFile(io.BytesIO(files["classes.jar"])) as classes:
        base = "dev/seikai/stream/"
        media3 = base + "SwarmDataSource.class" in classes.namelist()
        if base + "Swarm.class" not in classes.namelist() or media3 != name.endswith("-media3.aar"):
            raise RuntimeError(f"Incorrect classes in {name}")
    return files


def write_zip(path, files):
    check_paths(files)
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in sorted(files.items()):
            info = zipfile.ZipInfo(name)
            info.external_attr = 0o100644 << 16
            archive.writestr(info, data, compress_type=zipfile.ZIP_DEFLATED)


def write_tar(path, files):
    check_paths(files)
    with gzip.GzipFile(str(path), "wb", mtime=0) as stream:
        with tarfile.open(mode="w", fileobj=stream) as archive:
            for name, data in sorted(files.items()):
                info = tarfile.TarInfo(name)
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))


def bundle(platform, out):
    version, legal = notices(platform)
    legal["LICENSE"] = (ROOT / "LICENSE").read_bytes()
    if platform == "apple":
        framework = DIST / "CSeikaiStream.xcframework"
        files = apple_files(framework)
        files.update(legal)
        write_zip(out / (framework.name + ".zip"),
                  {f"{framework.name}/{k}": v for k, v in files.items()})
    elif platform == "android":
        for name in ["SeikaiStream.aar", "SeikaiStream-media3.aar"]:
            files = android_files(name)
            files.update({f"META-INF/{k}": v for k, v in legal.items()})
            write_zip(out / name, files)
    else:
        archive = ROOT / "target/go" / platform / "libseikai_stream.a"
        files = {"lib/" + archive.name: archive.read_bytes(), **legal}
        for header in ["seikai_stream.h", "module.modulemap"]:
            files["include/" + header] = (ROOT / "include" / header).read_bytes()
        name = f"seikai-stream-{version}-{platform.replace('_', '-')}.tar.gz"
        write_tar(out / name, files)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("platform", nargs="+", choices=TARGETS)
    args = parser.parse_args()
    dest = DIST / "bundles"
    dest.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest) as tmp:
        for platform in args.platform:
            bundle(platform, Path(tmp))
        for file in sorted(Path(tmp).iterdir()):
            print(file.replace(dest / file.name))


if __name__ == "__main__":
    main()
