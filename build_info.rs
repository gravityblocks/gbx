// Build metadata for the GBX binaries, `include!`d by their build scripts.
// Sets `GIT_VERSION`, `GIT_HASH`, `GIT_BRANCH` and `BUILT_AT`, which
// `gbx_common::build_metadata!` reads.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    Command::new("git")
        .args(args)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// `tag_prefix` names the binary's release tags, e.g. `relay-v`. A change to
/// the binary's crate or the library crates it builds marks the build dirty.
fn emit_build_info(tag_prefix: &str) {
    let paths = [".", "../types", "../common", "../../Cargo.toml", "../../Cargo.lock", "../../build_info.rs"];

    // Resolve Git paths through Git so linked worktrees also watch their
    // shared refs.
    let mut watch = vec!["rev-parse", "--git-path", "HEAD", "--git-path", "refs"];
    watch.extend(["--git-path", "packed-refs", "--git-path", "index"]);
    let mut ls_files = vec!["ls-files", "--"];
    ls_files.extend(&paths);
    for args in [watch, ls_files] {
        for path in git(&args).unwrap_or_default().lines() {
            if std::path::Path::new(path).exists() {
                println!("cargo:rerun-if-changed={path}");
            }
        }
    }

    let hash = git(&["rev-parse", "HEAD"]);
    // `describe --dirty` rewrites the index, invalidating our own Cargo cache.
    let mut diff = vec!["--no-optional-locks", "diff", "--quiet", "HEAD", "--"];
    diff.extend(&paths);
    let dirty = hash.is_some() &&
        Command::new("git").args(diff).output().is_ok_and(|out| out.status.code() == Some(1));

    let pkg_version = std::env::var("CARGO_PKG_VERSION").unwrap();
    let release_tag = format!("{tag_prefix}{pkg_version}");
    let on_release =
        git(&["tag", "--points-at", "HEAD"]).unwrap_or_default().lines().any(|t| t == release_tag);
    let version = match (&hash, dirty) {
        (_, false) if on_release => pkg_version,
        (None, _) => format!("{pkg_version}+unknown"),
        (Some(hash), dirty) => {
            format!("{pkg_version}+{}{}", &hash[..8], if dirty { ".dirty" } else { "" })
        }
    };
    let hash = hash.map_or_else(|| "unknown".to_owned(), |h| if dirty { h + "-dirty" } else { h });
    let branch = git(&["rev-parse", "--abbrev-ref", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let output = Command::new("date").args(["-u", "+%Y-%m-%dT%H:%M:%SZ"]).output().unwrap();
    let built_at = String::from_utf8(output.stdout).unwrap();

    println!("cargo:rustc-env=GIT_VERSION={version}");
    println!("cargo:rustc-env=GIT_HASH={hash}");
    println!("cargo:rustc-env=GIT_BRANCH={branch}");
    println!("cargo:rustc-env=BUILT_AT={}", built_at.trim());
}
