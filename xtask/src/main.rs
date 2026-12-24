// AI Context & Invariants
// Role: Layer-4 workspace architectural fitness, anti-drift, doc-budget, and quality gate runner (`cargo xtask check`).
// Pre: Invoked from workspace root via `cargo xtask check` with Rust toolchain installed.
// Post: Exits 0 iff doc budgets, repo-map parity, DbC headers, layer DAG, banned deps, fmt, clippy, and tests all pass.
// Invariants: C-02 (no tokio/full), C-03 (no ring/openssl-sys), C-07 (no heavy ORMs), C-09 (strict downward layer DAG), C-11 (doc line budgets).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use serde::Deserialize;

const BANNED_CRATES: &[&str] = &["ring", "openssl-sys", "native-tls", "diesel", "sea-orm"];
const RUSQLITE_ALLOWED_CRATES: &[&str] = &["brainy-ledger", "brainy-meter", "brainy-notify"];

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("check");

    let result = match cmd {
        "check" => run_all_checks(),
        "docs" => check_docs_and_repo_map(),
        "layers" => check_layer_graph(),
        other => Err(format!(
            "unknown xtask command '{other}'; expected: check | docs | layers"
        )),
    };

    match result {
        Ok(()) => {
            println!("\n[xtask] ALL QUALITY & ANTI-DRIFT GATES PASSED");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("\n[xtask] GATE FAILED: {err}");
            ExitCode::FAILURE
        }
    }
}

fn repo_root() -> Result<PathBuf, String> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| "could not locate workspace root from CARGO_MANIFEST_DIR".to_string())
}

fn run_all_checks() -> Result<(), String> {
    let root = repo_root()?;
    check_doc_budgets(&root)?;
    check_repo_map(&root)?;
    check_dbc_headers(&root)?;
    check_layer_graph()?;
    run_cargo(&root, &["fmt", "--all", "--", "--check"])?;
    run_cargo(
        &root,
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    run_cargo(&root, &["test", "--workspace"])?;
    Ok(())
}

fn check_docs_and_repo_map() -> Result<(), String> {
    let root = repo_root()?;
    check_doc_budgets(&root)?;
    check_repo_map(&root)?;
    check_dbc_headers(&root)?;
    Ok(())
}

fn check_doc_budgets(root: &Path) -> Result<(), String> {
    println!("[xtask] 1/6 Checking progressive-disclosure doc line budgets...");
    let mut budgets: Vec<(PathBuf, usize)> = vec![
        (root.join("AGENTS.md"), 90),
        (root.join("docs/REPO-MAP.md"), 110),
        (root.join("docs/CONTRACTS-AND-INVARIANTS.md"), 180),
        (root.join("docs/DECISIONS.md"), 140),
        (root.join("docs/TASK-PLAYBOOKS.md"), 100),
    ];

    let crates_dir = root.join("crates");
    if crates_dir.is_dir() {
        for entry in fs::read_dir(&crates_dir).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            if entry.path().is_dir() {
                budgets.push((entry.path().join("AGENTS.md"), 45));
                budgets.push((entry.path().join("SPEC.md"), 120));
            }
        }
    }

    let mut errors = Vec::new();
    for (path, max_lines) in budgets {
        let rel = rel_path(root, &path)?;
        if !path.is_file() {
            errors.push(format!("missing required doc: {rel}"));
            continue;
        }
        let content = fs::read_to_string(&path).map_err(|e| format!("{rel}: {e}"))?;
        let line_count = content.lines().count();
        println!("  - {rel}: {line_count} / {max_lines} lines");
        if line_count > max_lines {
            errors.push(format!(
                "{rel} exceeds line budget ({line_count} > {max_lines})"
            ));
        }
    }

    if !errors.is_empty() {
        return Err(errors.join("\n"));
    }
    Ok(())
}

fn check_repo_map(root: &Path) -> Result<(), String> {
    println!("[xtask] 2/6 Checking docs/REPO-MAP.md freshness...");
    let map_path = root.join("docs/REPO-MAP.md");
    let content = fs::read_to_string(&map_path).map_err(|e| e.to_string())?;

    let mut mapped: BTreeSet<String> = BTreeSet::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('|') {
            continue;
        }
        let Some(first_cell) = trimmed.split('|').nth(1) else {
            continue;
        };
        let cell = first_cell.trim();
        if let Some(path) = cell.strip_prefix('`').and_then(|s| s.strip_suffix('`')) {
            mapped.insert(path.to_string());
        }
    }

    let mut on_disk: BTreeSet<String> = BTreeSet::new();
    walk_repo_files(root, root, &mut on_disk)?;

    let mut errors = Vec::new();
    for file in &on_disk {
        if !mapped.contains(file) {
            errors.push(format!(
                "file on disk missing from docs/REPO-MAP.md: {file}"
            ));
        }
    }
    for entry in &mapped {
        if !on_disk.contains(entry) {
            errors.push(format!("stale path in docs/REPO-MAP.md: {entry}"));
        }
    }

    if !errors.is_empty() {
        return Err(errors.join("\n"));
    }
    println!("  - Verified {} tracked paths in 1:1 parity.", mapped.len());
    Ok(())
}

fn walk_repo_files(root: &Path, dir: &Path, out: &mut BTreeSet<String>) -> Result<(), String> {
    for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if matches!(
            name_str.as_ref(),
            ".git" | "target" | "node_modules" | "dist"
        ) {
            continue;
        }
        if path.is_dir() {
            walk_repo_files(root, &path, out)?;
        } else if path.is_file() {
            if name_str.ends_with(".db")
                || name_str.ends_with(".db-wal")
                || name_str.ends_with(".db-shm")
                || name_str.ends_with(".sock")
                || name_str.ends_with(".age")
            {
                continue;
            }
            out.insert(rel_path(root, &path)?);
        }
    }
    Ok(())
}

fn check_dbc_headers(root: &Path) -> Result<(), String> {
    println!("[xtask] 3/6 Checking inline '// AI Context & Invariants' DbC headers...");
    let mut rs_files = BTreeSet::new();
    let crates_dir = root.join("crates");
    if crates_dir.is_dir() {
        collect_src_rs_files(root, &crates_dir, &mut rs_files)?;
    }

    let mut errors = Vec::new();
    for rel in &rs_files {
        let content = fs::read_to_string(root.join(rel)).map_err(|e| format!("{rel}: {e}"))?;
        let head: String = content.lines().take(10).collect::<Vec<_>>().join("\n");
        let required = [
            "// AI Context & Invariants",
            "Role:",
            "Pre:",
            "Post:",
            "Invariants:",
        ];
        for token in required {
            if !head.contains(token) {
                errors.push(format!("{rel} missing DbC header field '{token}'"));
            }
        }
    }

    if !errors.is_empty() {
        return Err(errors.join("\n"));
    }
    println!("  - Verified {} core source files.", rs_files.len());
    Ok(())
}

fn collect_src_rs_files(root: &Path, dir: &Path, out: &mut BTreeSet<String>) -> Result<(), String> {
    for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        if path.is_dir() {
            if entry.file_name() == "tests" {
                continue;
            }
            collect_src_rs_files(root, &path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let rel = rel_path(root, &path)?;
            if rel.contains("/src/") {
                out.insert(rel);
            }
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct CargoMetadata {
    packages: Vec<CargoPackage>,
    workspace_members: Vec<String>,
}

#[derive(Deserialize)]
struct CargoPackage {
    id: String,
    name: String,
    dependencies: Vec<CargoDependency>,
}

#[derive(Deserialize)]
struct CargoDependency {
    name: String,
    kind: Option<String>,
    #[serde(default)]
    features: Vec<String>,
}

fn crate_layer(name: &str) -> Option<u8> {
    match name {
        "brainy-types" => Some(0),
        "brainy-ipc" => Some(1),
        "brainy-secrets" | "brainy-ledger" | "brainy-router" | "brainy-meter" | "brainy-notify" => {
            Some(2)
        }
        "brainy-gateway" | "brainy-api" | "brainy-sitegen" => Some(3),
        "brainy-init" | "xtask" => Some(4),
        _ => None,
    }
}

fn check_layer_graph() -> Result<(), String> {
    println!("[xtask] 4/6 Checking Cargo dependency layer DAG & supply-chain bans...");
    let root = repo_root()?;
    let output = Command::new("cargo")
        .args(["metadata", "--format-version", "1"])
        .current_dir(&root)
        .output()
        .map_err(|e| format!("failed to run cargo metadata: {e}"))?;

    if !output.status.success() {
        return Err(format!(
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }

    let meta: CargoMetadata = serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("invalid metadata json: {e}"))?;
    let ws_ids: BTreeSet<&str> = meta.workspace_members.iter().map(String::as_str).collect();

    let mut errors = Vec::new();
    let mut graph_summary: BTreeMap<String, Vec<String>> = BTreeMap::new();

    // Check actual compiled dependency tree (normal + build) for banned crates (PQC & ORM policy).
    // Uses `cargo tree` so unactivated weak optional deps (e.g., rustls-webpki's `ring?/alloc`) do not false-positive.
    let tree_out = Command::new("cargo")
        .args([
            "tree",
            "--workspace",
            "--edges",
            "normal,build",
            "--prefix",
            "none",
            "--format",
            "{p}",
        ])
        .current_dir(&root)
        .output()
        .map_err(|e| format!("failed to run cargo tree: {e}"))?;
    if !tree_out.status.success() {
        return Err(format!(
            "cargo tree failed: {}",
            String::from_utf8_lossy(&tree_out.stderr)
        ));
    }
    let mut seen_banned = BTreeSet::new();
    for line in String::from_utf8_lossy(&tree_out.stdout).lines() {
        if let Some(crate_name) = line.split_whitespace().next()
            && BANNED_CRATES.contains(&crate_name)
            && seen_banned.insert(crate_name.to_string())
        {
            errors.push(format!(
                "banned crate '{crate_name}' found in compiled dependency tree (violates C-03/C-07)"
            ));
        }
    }

    for pkg in &meta.packages {
        if !ws_ids.contains(pkg.id.as_str()) {
            continue;
        }
        let Some(src_layer) = crate_layer(&pkg.name) else {
            errors.push(format!(
                "workspace crate '{}' is not registered in xtask layer table",
                pkg.name
            ));
            continue;
        };

        let mut ws_edges = Vec::new();
        for dep in &pkg.dependencies {
            let is_dev = dep.kind.as_deref() == Some("dev");
            if dep.name == "tokio" && dep.features.iter().any(|f| f == "full") {
                errors.push(format!(
                    "crate '{}' enables forbidden tokio feature 'full' (violates C-02)",
                    pkg.name
                ));
            }
            if is_dev {
                continue;
            }
            if src_layer == 0 && (dep.name == "tokio" || dep.name == "rusqlite") {
                errors.push(format!(
                    "L0 crate '{}' must not depend on '{}'",
                    pkg.name, dep.name
                ));
            }
            if dep.name == "rusqlite" && !RUSQLITE_ALLOWED_CRATES.contains(&pkg.name.as_str()) {
                errors.push(format!(
                    "crate '{}' is not permitted to depend directly on rusqlite",
                    pkg.name
                ));
            }
            if let Some(dst_layer) = crate_layer(&dep.name) {
                ws_edges.push(format!("{} (L{dst_layer})", dep.name));
                // Strict downward DAG: L2/L3 may ONLY depend on L0 or L1 (zero sibling or upward edges).
                let forbidden_edge = dst_layer >= src_layer || (src_layer == 3 && dst_layer == 2);
                if forbidden_edge {
                    errors.push(format!(
                        "forbidden layer edge: '{}' (L{src_layer}) -> '{}' (L{dst_layer})",
                        pkg.name, dep.name
                    ));
                }
            }
        }
        graph_summary.insert(format!("{} (L{src_layer})", pkg.name), ws_edges);
    }

    for (node, edges) in &graph_summary {
        let deps = if edges.is_empty() {
            "none".to_string()
        } else {
            edges.join(", ")
        };
        println!("  - {node} -> [{deps}]");
    }

    if !errors.is_empty() {
        return Err(errors.join("\n"));
    }
    Ok(())
}

fn run_cargo(root: &Path, args: &[&str]) -> Result<(), String> {
    println!("[xtask] Running: cargo {}", args.join(" "));
    let status = Command::new("cargo")
        .args(args)
        .current_dir(root)
        .status()
        .map_err(|e| format!("failed to launch cargo {}: {e}", args.join(" ")))?;
    if !status.success() {
        return Err(format!("cargo {} exited with {status}", args.join(" ")));
    }
    Ok(())
}

fn rel_path(root: &Path, path: &Path) -> Result<String, String> {
    path.strip_prefix(root)
        .map(|p| p.to_string_lossy().replace('\\', "/"))
        .map_err(|e| format!("strip_prefix failed: {e}"))
}
