//! `MACHINED_VERSION`: the git revision machined is built from (`git rev-parse --short=12
//! HEAD`), what `machined --version` prints and its facts' `machined_version` say, so the control
//! plane can tell which build a host runs. `MACHINED_GIT_REV` in the build's environment names it
//! where git can't (a build in a container from a worktree, whose `.git` points outside it);
//! without either it's the crate's version.

use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=MACHINED_GIT_REV");
    let rev = std::env::var("MACHINED_GIT_REV")
        .ok()
        .map(|r| r.trim().to_string())
        .filter(|r| !r.is_empty())
        .or_else(git_rev)
        .unwrap_or_else(|| std::env::var("CARGO_PKG_VERSION").unwrap_or_default());
    // Rebuilt when HEAD moves (a commit, a checkout).
    if let Some(dir) = git(&["rev-parse", "--absolute-git-dir"]) {
        println!("cargo:rerun-if-changed={dir}/HEAD");
        if let Some(r) = git(&["symbolic-ref", "-q", "HEAD"]) {
            println!("cargo:rerun-if-changed={dir}/{r}");
        }
        if let Some(common) = git(&["rev-parse", "--path-format=absolute", "--git-common-dir"]) {
            println!("cargo:rerun-if-changed={common}/packed-refs");
            if let Some(r) = git(&["symbolic-ref", "-q", "HEAD"]) {
                println!("cargo:rerun-if-changed={common}/{r}");
            }
        }
    }
    println!("cargo:rustc-env=MACHINED_VERSION={rev}");
}

fn git_rev() -> Option<String> {
    git(&["rev-parse", "--short=12", "HEAD"])
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (!s.is_empty()).then_some(s)
}
