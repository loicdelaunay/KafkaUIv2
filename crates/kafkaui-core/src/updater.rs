//! Auto-updater based on the GitHub releases of the repository: checks the
//! latest release, downloads the Windows executable asset (SHA-256 checked
//! when GitHub provides the digest) and swaps the running executable.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};

const USER_AGENT: &str = concat!("KafkaUI-Updater/", env!("CARGO_PKG_VERSION"));

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseAsset {
    pub name: String,
    pub url: String,
    pub size: u64,
    pub sha256: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseInfo {
    pub version: semver::Version,
    pub tag: String,
    pub name: String,
    /// Markdown changelog (release body).
    pub notes: String,
    pub html_url: String,
    pub published_at: Option<String>,
    pub asset: Option<ReleaseAsset>,
}

#[derive(Deserialize)]
struct GhAsset {
    name: String,
    browser_download_url: String,
    size: u64,
    #[serde(default)]
    digest: Option<String>,
}

#[derive(Deserialize)]
struct GhRelease {
    tag_name: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    body: Option<String>,
    html_url: String,
    #[serde(default)]
    published_at: Option<String>,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    prerelease: bool,
    #[serde(default)]
    assets: Vec<GhAsset>,
}

pub fn current_version() -> semver::Version {
    semver::Version::parse(crate::APP_VERSION).unwrap_or_else(|_| semver::Version::new(0, 0, 0))
}

pub fn parse_version(tag: &str) -> Option<semver::Version> {
    semver::Version::parse(tag.trim().trim_start_matches(['v', 'V'])).ok()
}

fn agent() -> ureq::Agent {
    ureq::Agent::new_with_config(
        ureq::Agent::config_builder().timeout_global(Some(std::time::Duration::from_secs(30))).build(),
    )
}

/// `Ok(None)` when GitHub answers 404 (no release yet).
fn api_get(url: &str) -> Result<Option<GhRelease>> {
    let result = agent()
        .get(url)
        .header("User-Agent", USER_AGENT)
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28")
        .call();
    let mut response = match result {
        Ok(response) => response,
        Err(ureq::Error::StatusCode(404)) => return Ok(None),
        Err(error) => return Err(Error::new(format!("Vérification des mises à jour impossible : {error}"))),
    };
    response
        .body_mut()
        .read_json::<GhRelease>()
        .map(Some)
        .map_err(|e| Error::new(format!("Réponse GitHub illisible : {e}")))
}

fn to_info(release: GhRelease) -> Option<ReleaseInfo> {
    if release.draft {
        return None;
    }
    if release.prerelease {
        return None;
    }
    let version = parse_version(&release.tag_name)?;
    let asset = pick_asset(&release.assets);
    Some(ReleaseInfo {
        version,
        name: release.name.filter(|n| !n.trim().is_empty()).unwrap_or_else(|| release.tag_name.clone()),
        tag: release.tag_name,
        notes: release.body.unwrap_or_default(),
        html_url: release.html_url,
        published_at: release.published_at,
        asset,
    })
}

fn pick_asset(assets: &[GhAsset]) -> Option<ReleaseAsset> {
    let exes: Vec<&GhAsset> = assets.iter().filter(|a| a.name.to_lowercase().ends_with(".exe")).collect();
    let best = exes
        .iter()
        .find(|a| {
            let n = a.name.to_lowercase();
            n.contains("windows") || n.contains("win64") || n.contains("x86_64") || n.contains("x64")
        })
        .or_else(|| exes.first())?;
    Some(ReleaseAsset {
        name: best.name.clone(),
        url: best.browser_download_url.clone(),
        size: best.size,
        sha256: best.digest.as_deref().and_then(|d| d.strip_prefix("sha256:")).map(|d| d.to_lowercase()),
    })
}

/// Latest published (non draft, non prerelease) release, `None` if none.
pub fn fetch_latest() -> Result<Option<ReleaseInfo>> {
    let url = format!("https://api.github.com/repos/{}/releases/latest", crate::GITHUB_REPO);
    Ok(api_get(&url)?.and_then(to_info))
}

/// Release of a given tag (used to show the changelog after an update).
pub fn fetch_release(tag: &str) -> Result<ReleaseInfo> {
    let url = format!("https://api.github.com/repos/{}/releases/tags/{tag}", crate::GITHUB_REPO);
    api_get(&url)?.and_then(to_info).ok_or_else(|| Error::new(format!("Release {tag} introuvable.")))
}

/// Returns the latest release when it is newer than the running version.
pub fn check_for_update() -> Result<Option<ReleaseInfo>> {
    Ok(fetch_latest()?.filter(|latest| latest.version > current_version() && latest.asset.is_some()))
}

/// Downloads the asset next to the executable; `progress(done, total)`.
pub fn download(asset: &ReleaseAsset, mut progress: impl FnMut(u64, u64)) -> Result<PathBuf> {
    let target = update_file_path();
    let mut response = agent()
        .get(&asset.url)
        .header("User-Agent", USER_AGENT)
        .config()
        .timeout_global(Some(std::time::Duration::from_secs(600)))
        .build()
        .call()
        .map_err(|e| Error::new(format!("Téléchargement impossible : {e}")))?;
    let total = response
        .headers()
        .get("Content-Length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(asset.size);
    let mut reader = response.body_mut().with_config().limit(u64::MAX).reader();
    let mut file = std::fs::File::create(&target)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 64 * 1024];
    let mut done = 0u64;
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        file.write_all(&buffer[..read])?;
        hasher.update(&buffer[..read]);
        done += read as u64;
        progress(done, total);
    }
    file.flush()?;
    drop(file);
    if asset.size > 0 && done != asset.size {
        let _ = std::fs::remove_file(&target);
        return Err(Error::new(format!("Téléchargement incomplet ({done}/{} octets).", asset.size)));
    }
    if let Some(expected) = &asset.sha256 {
        let actual = hex(&hasher.finalize());
        if &actual != expected {
            let _ = std::fs::remove_file(&target);
            return Err(Error::new("Le fichier téléchargé est corrompu (SHA-256 invalide)."));
        }
    }
    Ok(target)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn update_file_path() -> PathBuf {
    let dir = crate::paths::exe_dir();
    let probe = dir.join("kafkaui.update.exe");
    if std::fs::File::create(&probe).is_ok() {
        return probe;
    }
    std::env::temp_dir().join("kafkaui.update.exe")
}

/// Replaces the running executable with `new_exe` and starts it. The caller
/// must quit the application right after.
pub fn install_and_restart(new_exe: &Path) -> Result<()> {
    self_replace::self_replace(new_exe).map_err(|e| Error::new(format!("Installation impossible : {e}")))?;
    let _ = std::fs::remove_file(new_exe);
    let exe = std::env::current_exe()?;
    std::process::Command::new(exe)
        .arg("--updated")
        .spawn()
        .map_err(|e| Error::new(format!("Redémarrage impossible : {e}")))?;
    Ok(())
}

/// Removes a leftover download from a previous run.
pub fn cleanup() {
    let _ = std::fs::remove_file(crate::paths::exe_dir().join("kafkaui.update.exe"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_and_assets() {
        assert_eq!(parse_version("v1.2.3"), Some(semver::Version::new(1, 2, 3)));
        assert_eq!(parse_version("nope"), None);
        let assets = vec![
            GhAsset { name: "kafkaui.exe.sha256".into(), browser_download_url: "a".into(), size: 1, digest: None },
            GhAsset {
                name: "KafkaUI-v1.2.3-windows-x64.exe".into(),
                browser_download_url: "b".into(),
                size: 2,
                digest: Some("sha256:ABCD".into()),
            },
        ];
        let asset = pick_asset(&assets).unwrap();
        assert_eq!(asset.url, "b");
        assert_eq!(asset.sha256.as_deref(), Some("abcd"));
    }

    /// Network test against the real GitHub release:
    /// `cargo test -p kafkaui-core downloads_latest_release -- --ignored`
    #[test]
    #[ignore]
    fn downloads_latest_release() {
        let latest = fetch_latest().unwrap().expect("a published release");
        let asset = latest.asset.clone().expect("a Windows exe asset");
        assert!(asset.sha256.is_some(), "GitHub should expose the asset digest");
        let path = download(&asset, |_, _| {}).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), asset.size);
        std::fs::remove_file(path).unwrap();
        println!("v{} OK ({} octets, sha256 vérifié)", latest.version, asset.size);
    }

    #[test]
    fn drafts_and_prereleases_are_ignored() {
        let release = |draft, prerelease| GhRelease {
            tag_name: "v9.0.0".into(),
            name: None,
            body: Some("notes".into()),
            html_url: "u".into(),
            published_at: None,
            draft,
            prerelease,
            assets: vec![],
        };
        assert!(to_info(release(false, false)).is_some());
        assert!(to_info(release(true, false)).is_none());
        assert!(to_info(release(false, true)).is_none());
    }
}
