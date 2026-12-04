//! `w17-business-extract --root <dir> [paths…]`: the catalog of the
//! sentences under `paths` (default: the root) on stdout, locations relative
//! to the root; a warning per non-constant sentence on stderr. Exit 0 with
//! warnings, 2 on a usage or read error.

use std::{
    io::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
};

use w17_business::extract::{File, harvest, marshal_catalog, wanted};

const USAGE: &str = "usage: w17-business-extract --root <dir> [paths…]";

fn main() -> ExitCode {
    let mut root: Option<PathBuf> = None;
    let mut paths: Vec<PathBuf> = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--root" {
            match args.next() {
                Some(r) => root = Some(r.into()),
                None => return usage("--root needs a directory"),
            }
        } else if let Some(r) = a.strip_prefix("--root=") {
            root = Some(r.into());
        } else if a == "-h" || a == "--help" {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        } else if a.starts_with('-') {
            return usage(&format!("unknown flag {a}"));
        } else {
            paths.push(a.into());
        }
    }
    let Some(root) = root else {
        return usage("--root is required");
    };
    if paths.is_empty() {
        paths.push(root.clone());
    }
    let mut files = Vec::new();
    for p in &paths {
        if let Err(e) = collect(&root, p, &mut files) {
            eprintln!("w17-business-extract: {}: {e}", p.display());
            return ExitCode::from(2);
        }
    }
    let h = harvest(&files);
    for w in &h.warnings {
        eprintln!("{w}");
    }
    let mut out = std::io::stdout().lock();
    if out
        .write_all(marshal_catalog(&h.messages).as_bytes())
        .and_then(|_| out.flush())
        .is_err()
    {
        return ExitCode::from(2);
    }
    ExitCode::SUCCESS
}

fn usage(why: &str) -> ExitCode {
    eprintln!("w17-business-extract: {why}\n{USAGE}");
    ExitCode::from(2)
}

/// Every wanted `.rs` file at or under `p`, with its root-relative slash
/// path.
fn collect(root: &Path, p: &Path, out: &mut Vec<File>) -> std::io::Result<()> {
    if p.is_dir() {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(p)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect();
        entries.sort();
        for e in entries {
            let name = e.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if e.is_dir() && (name == "tests" || name == "target" || name.starts_with('.')) {
                continue;
            }
            collect(root, &e, out)?;
        }
        return Ok(());
    }
    let rel = relative(root, p);
    if wanted(&rel) {
        out.push(File {
            path: rel,
            contents: std::fs::read_to_string(p)?,
        });
    }
    Ok(())
}

/// `p` relative to `root`, slash-separated; `p` as given when it is not
/// under the root.
fn relative(root: &Path, p: &Path) -> String {
    let abs = |x: &Path| std::fs::canonicalize(x).unwrap_or_else(|_| x.to_path_buf());
    let rel = abs(p)
        .strip_prefix(abs(root))
        .map(Path::to_path_buf)
        .unwrap_or_else(|_| p.to_path_buf());
    rel.components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}
