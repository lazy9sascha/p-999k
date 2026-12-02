use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

const PUBLIC_SCAN_PATHS: &[&str] = &[
    "README.md",
    "CHANGELOG.md",
    "SECURITY.md",
    "docs",
    "plugins",
    "packaging",
    "skills",
    "src/cloud/orca_handoff.rs",
];

const TEXT_EXTENSIONS: &[&str] = &[
    "md", "txt", "json", "html", "ts", "tsx", "js", "py", "sh", "in", "rb", "rs", "yml", "yaml",
];

const REQUIRED_STAGES: &[&str] = &["pairing", "wake", "ack", "linked_reply", "ui_visible"];

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn is_semver(value: &str) -> bool {
    let mut parts = value.split('.');
    matches!(
        (parts.next(), parts.next(), parts.next(), parts.next()),
        (Some(a), Some(b), Some(c), None)
            if !a.is_empty()
                && !b.is_empty()
                && !c.is_empty()
                && a.bytes().all(|ch| ch.is_ascii_digit())
                && b.bytes().all(|ch| ch.is_ascii_digit())
                && c.bytes().all(|ch| ch.is_ascii_digit())
    )
}

fn is_sha40(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|ch| ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch))
}

fn read_cargo_version(root: &Path) -> Result<String, String> {
    let content = fs::read_to_string(root.join("Cargo.toml"))
        .map_err(|err| format!("read Cargo.toml: {err}"))?;
    let mut in_package = false;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_package = trimmed == "[package]";
            continue;
        }
        if in_package
            && let Some(rest) = trimmed.strip_prefix("version")
            && let Some(rest) = rest.trim_start().strip_prefix('=')
        {
            let value = rest.trim().trim_matches('"');
            return Ok(value.to_owned());
        }
    }
    Err("missing [package] version in Cargo.toml".into())
}

fn git_is_shallow(root: &Path) -> bool {
    Command::new("git")
        .args([
            "-C",
            &root.to_string_lossy(),
            "rev-parse",
            "--is-shallow-repository",
        ])
        .output()
        .ok()
        .is_some_and(|out| {
            out.status.success() && String::from_utf8_lossy(&out.stdout).trim() == "true"
        })
}

fn git_is_ancestor(root: &Path, commit: &str, reference: &str) -> Result<(), String> {
    if git_is_shallow(root) {
        return Ok(());
    }
    let output = Command::new("git")
        .args([
            "-C",
            &root.to_string_lossy(),
            "merge-base",
            "--is-ancestor",
            commit,
            reference,
        ])
        .output()
        .map_err(|err| format!("run git merge-base: {err}"))?;
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    Err(format!(
        "{commit} is not an ancestor of {reference}: {}",
        stderr.trim()
    ))
}

fn check_catalog(root: &Path, cli_version: &str) -> Vec<String> {
    let mut errors = Vec::new();
    let manifest_path = root.join("plugins/p-999k/orca-plugin.json");
    let catalog_path = root.join("orca-catalog.json");

    let plugin_version = match fs::read_to_string(&manifest_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v["version"].as_str().map(str::to_owned))
    {
        Some(v) => v,
        None => return vec!["missing or invalid plugins/p-999k/orca-plugin.json".into()],
    };
    if cli_version != plugin_version {
        errors.push(format!(
            "Cargo.toml version ({cli_version}) != orca-plugin.json ({plugin_version})"
        ));
    }
    if !is_semver(&plugin_version) {
        errors.push(format!("invalid plugin version: {plugin_version}"));
    }

    let catalog = match fs::read_to_string(&catalog_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
    {
        Some(v) => v,
        None => {
            errors.push("missing or invalid orca-catalog.json".into());
            return errors;
        }
    };

    let Some(newest) = catalog["plugins"][0]["releases"][0].as_object() else {
        errors.push("orca-catalog.json has no plugin releases".into());
        return errors;
    };
    let cat_version = newest
        .get("version")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let cat_commit = newest
        .get("commit")
        .and_then(Value::as_str)
        .unwrap_or_default();

    if cat_version != plugin_version {
        errors.push(format!(
            "orca-catalog.json version ({cat_version}) != orca-plugin.json ({plugin_version})"
        ));
    }
    if !is_sha40(cat_commit) {
        errors.push(format!(
            "orca-catalog.json newest commit is not a 40-char SHA: {cat_commit}"
        ));
    } else if root.join(".git").exists()
        && let Err(err) = git_is_ancestor(root, cat_commit, "HEAD")
    {
        errors.push(format!("orca-catalog.json commit not in HEAD: {err}"));
    }
    errors
}

fn check_release_docs(root: &Path, cli_version: &str) -> Vec<String> {
    let mut errors = Vec::new();
    let plugin_readme =
        fs::read_to_string(root.join("plugins/p-999k/README.md")).unwrap_or_default();
    if !plugin_readme.contains(&format!("Install the {cli_version} CLI")) {
        errors.push(format!(
            "plugins/p-999k/README.md missing CLI version {cli_version}"
        ));
    }
    if let Ok(changelog) = fs::read_to_string(root.join("CHANGELOG.md")) {
        let top = changelog.lines().find(|l| l.starts_with("## "));
        if !top.is_some_and(|h| h.starts_with(&format!("## {cli_version}"))) {
            errors.push(format!(
                "CHANGELOG.md top heading is {:?}; expected ## {cli_version}",
                top.unwrap_or("<none>")
            ));
        }
    }
    if let Ok(orca_doc) = fs::read_to_string(root.join("docs/orca.md")) {
        let expected_url = format!("releases/download/v{cli_version}/install.sh");
        if !orca_doc.contains(&expected_url) {
            errors.push(format!("docs/orca.md missing {expected_url}"));
        }
        let expected_ver = format!("`999k {cli_version}`");
        if !orca_doc.contains(&expected_ver) {
            errors.push(format!("docs/orca.md missing {expected_ver}"));
        }
    }
    if let Ok(quickstart) = fs::read_to_string(root.join("docs/quickstart.md")) {
        if !quickstart.contains(&format!("releases/tag/v{cli_version}")) {
            errors.push(format!(
                "docs/quickstart.md missing release tag {cli_version}"
            ));
        }
        if !quickstart.contains(&format!("999k-{cli_version}-aarch64-apple-darwin.tar.gz")) {
            errors.push(format!(
                "docs/quickstart.md missing Apple Silicon archive for {cli_version}"
            ));
        }
    }
    if let Ok(pkg_readme) = fs::read_to_string(root.join("packaging/README.md")) {
        if !pkg_readme.contains(&format!("packaging/render.py {cli_version} ")) {
            errors.push(format!(
                "packaging/README.md render.py example missing {cli_version}"
            ));
        }
        if !pkg_readme.contains(&format!("p-999k-{cli_version}.tar.gz")) {
            errors.push(format!(
                "packaging/README.md plugin archive missing {cli_version}"
            ));
        }
    }
    if let Ok(index_html) = fs::read_to_string(root.join("docs/index.html"))
        && !index_html.contains(&format!("releases/tag/v{cli_version}"))
    {
        errors.push(format!("docs/index.html missing release tag {cli_version}"));
    }
    errors
}

fn collect_public_files(root: &Path, out: &mut Vec<PathBuf>) {
    for rel in PUBLIC_SCAN_PATHS {
        let target = root.join(rel);
        if target.is_file() {
            out.push(target);
        } else if target.is_dir() {
            walk_text_files(&target, out);
        }
    }
}

fn walk_text_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if entry.file_name() != "node_modules" {
                walk_text_files(&path, out);
            }
        } else if path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| TEXT_EXTENSIONS.contains(&ext))
        {
            out.push(path);
        }
    }
}

fn line_hygiene_violations(line: &str) -> Vec<&'static str> {
    let mut hits = Vec::new();
    if has_user_home_path(line) {
        hits.push("local macOS/Linux user path");
    }
    if line.contains(".local/release-") || line.contains(".local/research-sources") {
        hits.push("private .local log/source reference");
    }
    if has_stale_rc_tag(line) {
        hits.push("stale pre-release RC tag URL");
    }
    if has_leaked_token(line) {
        hits.push("possible leaked token");
    }
    hits
}

fn has_user_home_path(line: &str) -> bool {
    for (prefix, require_trailing_slash) in [("/Users/", false), ("/home/", true)] {
        let mut rest = line;
        while let Some(idx) = rest.find(prefix) {
            let after = &rest[idx + prefix.len()..];
            let seg_len = after
                .bytes()
                .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
                .count();
            if seg_len > 0
                && (!require_trailing_slash || after.as_bytes().get(seg_len) == Some(&b'/'))
            {
                return true;
            }
            rest = after;
        }
    }
    false
}

fn has_stale_rc_tag(line: &str) -> bool {
    let mut rest = line;
    while let Some(idx) = rest.find("releases/tag/") {
        let after = &rest[idx + "releases/tag/".len()..];
        let token: String = after
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
            .collect();
        if token.contains("-rc.") {
            return true;
        }
        rest = after;
    }
    false
}

fn has_leaked_token(line: &str) -> bool {
    for prefix in ["ghp_", "gho_", "ghu_", "ghs_", "ghr_", "sk-"] {
        let mut rest = line;
        while let Some(idx) = rest.find(prefix) {
            let after = &rest[idx + prefix.len()..];
            let len = after
                .bytes()
                .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                .count();
            if len >= 24 {
                return true;
            }
            rest = after;
        }
    }
    false
}

fn check_public_hygiene(root: &Path) -> Vec<String> {
    let mut files = Vec::new();
    collect_public_files(root, &mut files);
    let mut errors = Vec::new();
    for path in files {
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        let rel = path.strip_prefix(root).unwrap_or(&path).display();
        for (idx, line) in text.lines().enumerate() {
            for violation in line_hygiene_violations(line) {
                errors.push(format!("{rel}:{}: {violation}", idx + 1));
            }
        }
    }
    errors
}

fn evaluate_release_gate(
    gate: &Value,
    target_commit: &str,
    target_orca: Option<&str>,
) -> Vec<String> {
    let required_tiers: Vec<&str> = gate["required_tiers"]
        .as_array()
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_else(|| vec!["tier1"]);
    let mut blockers = Vec::new();

    if let Some(peers) = gate["peers"].as_array() {
        for peer in peers {
            let name = peer["peer"].as_str().unwrap_or("<unknown>");
            let tier = peer["tier"].as_str().unwrap_or("tier1");
            if !required_tiers.contains(&tier) {
                continue;
            }
            let tested = peer["tested_commit"].as_str().unwrap_or("");
            let orca = peer["orca_version"].as_str().unwrap_or("");
            if tested.is_empty()
                || (!target_commit.starts_with(tested) && !tested.starts_with(target_commit))
            {
                blockers.push(format!(
                    "{name}: STALE (commit {tested} != {target_commit})"
                ));
                continue;
            }
            if let Some(expected_orca) = target_orca
                && orca != expected_orca
            {
                blockers.push(format!("{name}: STALE (orca {orca} != {expected_orca})"));
                continue;
            }
            for stage in REQUIRED_STAGES {
                let status = peer["stages"][*stage].as_str().unwrap_or("unverified");
                if status != "pass" {
                    blockers.push(format!("{name}: FAIL ({stage}={status})"));
                }
            }
        }
    }
    if let Some(checks) = gate["release_checks"].as_array() {
        for check in checks {
            if check["required"].as_bool().unwrap_or(true)
                && check["status"].as_str() != Some("pass")
            {
                let name = check["name"].as_str().unwrap_or("<unnamed>");
                blockers.push(format!("check:{name}"));
            }
        }
    }
    blockers
}

#[test]
fn repository_catalog_hygiene_and_release_docs_stay_consistent() {
    let root = repo_root();
    let cli_version = read_cargo_version(&root).expect("Cargo.toml version");
    assert!(is_semver(&cli_version), "invalid semver: {cli_version}");

    let mut errors = check_catalog(&root, &cli_version);
    errors.extend(check_public_hygiene(&root));
    errors.extend(check_release_docs(&root, &cli_version));
    assert!(
        errors.is_empty(),
        "release consistency failed:\n{}",
        errors.join("\n")
    );
}

#[test]
fn mismatched_cli_and_plugin_versions_fail_consistency() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::create_dir_all(root.join("plugins/p-999k")).unwrap();
    fs::write(root.join("Cargo.toml"), "[package]\nversion = \"1.0.1\"\n").unwrap();
    fs::write(
        root.join("plugins/p-999k/orca-plugin.json"),
        r#"{"version":"1.0.0"}"#,
    )
    .unwrap();
    fs::write(root.join("orca-catalog.json"), r#"{"plugins":[{"releases":[{"version":"1.0.0","commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}]}"#).unwrap();
    let errors = check_catalog(root, &read_cargo_version(root).unwrap());
    assert_eq!(
        errors,
        ["Cargo.toml version (1.0.1) != orca-plugin.json (1.0.0)"]
    );
}

#[test]
fn hygiene_scanner_flags_local_paths_stale_rc_links_and_tokens() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::create_dir_all(root.join("docs")).unwrap();
    fs::write(
        root.join("docs/notes.md"),
        "bad /Users/alice/secret\nbad /home/bob/key\nok /home/pigeonmq-cloud-registration.json\n\
         bad https://github.com/o/r/releases/tag/0.2.1-rc.3\n",
    )
    .unwrap();
    let errors = check_public_hygiene(root);
    assert_eq!(errors.len(), 3, "unexpected errors: {errors:?}");
    assert!(errors.iter().any(|e| e.contains("docs/notes.md:1")));
    assert!(errors.iter().any(|e| e.contains("docs/notes.md:2")));
    assert!(errors.iter().any(|e| e.contains("docs/notes.md:4")));
}

#[test]
fn release_gate_marks_older_commit_as_stale_and_passes_matching_commit() {
    let gate = serde_json::json!({
        "required_tiers": ["tier1"],
        "release_checks": [{ "name": "rust-tests", "required": true, "status": "pass" }],
        "peers": [{
            "peer": "dot",
            "tier": "tier1",
            "tested_commit": "3e3d0b5",
            "orca_version": "1.4.281",
            "stages": {
                "pairing": "pass",
                "wake": "pass",
                "ack": "pass",
                "linked_reply": "pass",
                "ui_visible": "pass"
            }
        }]
    });
    assert!(evaluate_release_gate(&gate, "3e3d0b5", Some("1.4.281")).is_empty());
    let stale = evaluate_release_gate(&gate, "9e0f24a", Some("1.4.281"));
    assert_eq!(stale.len(), 1);
    assert!(stale[0].contains("STALE"));
}
