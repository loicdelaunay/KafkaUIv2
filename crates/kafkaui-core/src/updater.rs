//! Auto-updater based on the GitHub releases of the repository: checks the
//! latest release, downloads the Windows executable asset (SHA-256 checked
//! when GitHub provides the digest) and swaps the running executable.
//!
//! The HTTPS connection follows the [`NetworkSettings`] (trusted
//! certificates, proxy) so that it works behind a corporate proxy or an
//! antivirus that inspects HTTPS.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use ureq::tls::{Certificate, PemItem, RootCerts, TlsConfig};

use crate::error::{Error, Result};

const USER_AGENT: &str = concat!("KafkaUI-Updater/", env!("CARGO_PKG_VERSION"));

/// Certificates trusted to authenticate GitHub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum CertTrust {
    /// Certificates of the operating system (Windows store), including the
    /// authorities of a corporate proxy or an antivirus installed on the PC.
    #[default]
    System,
    /// Mozilla root certificates embedded in the application.
    Mozilla,
    /// Mozilla roots plus the certificates of a file (PEM or DER).
    File,
}

impl CertTrust {
    pub const ALL: [CertTrust; 3] = [Self::System, Self::Mozilla, Self::File];
}

/// Network options of the updater (advanced settings).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct NetworkSettings {
    pub trust: CertTrust,
    /// Certificate file used with [`CertTrust::File`] (PEM, possibly several
    /// certificates, or a single DER `.cer`).
    pub ca_file: String,
    /// Accepts any certificate: the server is no longer authenticated.
    pub insecure: bool,
    /// Proxy URL (`http://host:port`); empty: environment variables, then the
    /// Windows proxy settings.
    pub proxy: String,
}

static NETWORK: Mutex<Option<NetworkSettings>> = Mutex::new(None);

/// Settings used by the next requests.
pub fn configure(settings: NetworkSettings) {
    *NETWORK.lock() = Some(settings);
}

pub fn network_settings() -> NetworkSettings {
    NETWORK.lock().clone().unwrap_or_default()
}

/// Certificates of a file: every PEM certificate, or the file as one DER certificate.
pub fn read_certificates(path: &str) -> Result<Vec<Certificate<'static>>> {
    let path = path.trim().trim_matches('"');
    if path.is_empty() {
        return Err(Error::new("Choisissez le fichier de certificats (.pem, .crt ou .cer)."));
    }
    let bytes =
        std::fs::read(path).map_err(|e| Error::new(format!("Fichier de certificats illisible ({path}) : {e}")))?;
    let mut certificates = Vec::new();
    for item in ureq::tls::parse_pem(&bytes) {
        match item {
            Ok(PemItem::Certificate(certificate)) => certificates.push(certificate),
            Ok(_) => {}
            Err(error) => return Err(Error::new(format!("Fichier de certificats invalide ({path}) : {error}"))),
        }
    }
    // A binary (DER) certificate, as exported by Windows by default.
    if certificates.is_empty() && bytes.first() == Some(&0x30) {
        certificates.push(Certificate::from_der(&bytes).to_owned());
    }
    if certificates.is_empty() {
        return Err(Error::new(format!("Aucun certificat trouvé dans {path} (format PEM ou DER attendu).")));
    }
    Ok(certificates)
}

fn tls_config(settings: &NetworkSettings) -> Result<TlsConfig> {
    let roots = match settings.trust {
        CertTrust::System => RootCerts::PlatformVerifier,
        CertTrust::Mozilla => RootCerts::WebPki,
        CertTrust::File if settings.insecure => RootCerts::WebPki,
        CertTrust::File => {
            let mut certificates: Vec<Certificate<'static>> = webpki_root_certs::TLS_SERVER_ROOT_CERTS
                .iter()
                .map(|der| Certificate::from_der(der.as_ref()).to_owned())
                .collect();
            certificates.extend(read_certificates(&settings.ca_file)?);
            RootCerts::new_with_certs(&certificates)
        }
    };
    Ok(TlsConfig::builder().root_certs(roots).disable_verification(settings.insecure).build())
}

fn agent_with(settings: &NetworkSettings, timeout: Duration) -> Result<ureq::Agent> {
    let proxy = match settings.proxy.trim() {
        "" => ureq::Proxy::try_from_env(),
        url => {
            let url = if url.contains("://") { url.to_string() } else { format!("http://{url}") };
            Some(ureq::Proxy::new(&url).map_err(|e| Error::new(format!("Adresse de proxy invalide ({url}) : {e}")))?)
        }
    };
    let config = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        .tls_config(tls_config(settings)?)
        .proxy(proxy)
        .build();
    Ok(ureq::Agent::new_with_config(config))
}

/// Readable error, with a hint for the certificate problems.
fn describe(context: &str, error: &ureq::Error) -> Error {
    let text = error.to_string();
    let lower = text.to_lowercase();
    let hint = if lower.contains("certificate") || lower.contains("unknownissuer") || lower.contains("certificat") {
        " — Si un proxy d'entreprise ou un antivirus inspecte le HTTPS, réglez les certificats dans \
         Réglages › Mises à jour › Options réseau avancées."
    } else {
        ""
    };
    Error::new(format!("{context} : {text}{hint}"))
}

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

/// `Ok(None)` when GitHub answers 404 (no release yet).
fn api_get(url: &str, settings: &NetworkSettings) -> Result<Option<GhRelease>> {
    let result = agent_with(settings, Duration::from_secs(30))?
        .get(url)
        .header("User-Agent", USER_AGENT)
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28")
        .call();
    let mut response = match result {
        Ok(response) => response,
        Err(ureq::Error::StatusCode(404)) => return Ok(None),
        Err(error) => return Err(describe("Vérification des mises à jour impossible", &error)),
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

fn latest_url() -> String {
    format!("https://api.github.com/repos/{}/releases/latest", crate::GITHUB_REPO)
}

/// Latest published (non draft, non prerelease) release, `None` if none.
pub fn fetch_latest() -> Result<Option<ReleaseInfo>> {
    Ok(api_get(&latest_url(), &network_settings())?.and_then(to_info))
}

/// Release of a given tag (used to show the changelog after an update).
pub fn fetch_release(tag: &str) -> Result<ReleaseInfo> {
    let url = format!("https://api.github.com/repos/{}/releases/tags/{tag}", crate::GITHUB_REPO);
    api_get(&url, &network_settings())?
        .and_then(to_info)
        .ok_or_else(|| Error::new(format!("Release {tag} introuvable.")))
}

/// Checks that GitHub can be reached with `settings` (before applying them).
pub fn test_connection(settings: &NetworkSettings) -> Result<String> {
    let latest = api_get(&latest_url(), settings)?.and_then(to_info);
    Ok(match latest {
        Some(release) => format!("Connexion à GitHub réussie · dernière version publiée : v{}", release.version),
        None => "Connexion à GitHub réussie · aucune version publiée".to_string(),
    })
}

/// Returns the latest release when it is newer than the running version.
pub fn check_for_update() -> Result<Option<ReleaseInfo>> {
    Ok(fetch_latest()?.filter(|latest| latest.version > current_version() && latest.asset.is_some()))
}

/// Downloads the asset next to the executable; `progress(done, total)`.
pub fn download(asset: &ReleaseAsset, mut progress: impl FnMut(u64, u64)) -> Result<PathBuf> {
    let target = update_file_path();
    let mut response = agent_with(&network_settings(), Duration::from_secs(600))?
        .get(&asset.url)
        .header("User-Agent", USER_AGENT)
        .call()
        .map_err(|e| describe("Téléchargement impossible", &e))?;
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

    /// Self-signed test authority (`openssl req -x509 -newkey ec`).
    const TEST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBiTCCAS+gAwIBAgIUfESgtkFJPdcVX3zxLbN7/B/Rh0swCgYIKoZIzj0EAwIw
GjEYMBYGA1UEAwwPS2Fma2FVSSBUZXN0IENBMB4XDTI2MTIxNTA5MjE1OFoXDTM2
MTIxMjA5MjE1OFowGjEYMBYGA1UEAwwPS2Fma2FVSSBUZXN0IENBMFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEcdNlmp2Oovm8pP7S1XnyQdUvWfARZg7XetYapMBA
LZPl3VtXjAVjwQqamtbH0JFr+cr4Uo72uSEtWnkk+FM+sKNTMFEwHQYDVR0OBBYE
FFFUwl0gHIjvkat3R6Tz2SHumbR9MB8GA1UdIwQYMBaAFFFUwl0gHIjvkat3R6Tz
2SHumbR9MA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSAAwRQIhAPy0uTZz
0aM8evqxGP+qwtt0AkmdDIVOUiS8X3EwKypnAiBeaUJyLz+9g3hhNf7jV8ZEXbDy
9Oy9f2XmTGmumy02bg==
-----END CERTIFICATE-----
";

    #[test]
    fn certificates_are_read_from_pem_and_der() {
        let dir = tempfile::tempdir().unwrap();
        let pem = dir.path().join("ca.pem");
        std::fs::write(&pem, format!("# proxy CA\n{TEST_CERT_PEM}{TEST_CERT_PEM}")).unwrap();
        let certificates = read_certificates(pem.to_str().unwrap()).unwrap();
        assert_eq!(certificates.len(), 2);
        let der = dir.path().join("ca.cer");
        std::fs::write(&der, certificates[0].der()).unwrap();
        assert_eq!(read_certificates(der.to_str().unwrap()).unwrap()[0].der(), certificates[0].der());
        let empty = dir.path().join("empty.txt");
        std::fs::write(&empty, "nothing here").unwrap();
        assert!(read_certificates(empty.to_str().unwrap()).is_err());
        assert!(read_certificates("").is_err());
        assert!(read_certificates("Z:/missing/ca.pem").is_err());
    }

    #[test]
    fn network_settings_build_agents() {
        let defaults = NetworkSettings::default();
        assert_eq!(defaults.trust, CertTrust::System);
        assert!(agent_with(&defaults, Duration::from_secs(1)).is_ok());
        let mozilla =
            NetworkSettings { trust: CertTrust::Mozilla, proxy: "proxy.local:3128".into(), ..defaults.clone() };
        assert!(agent_with(&mozilla, Duration::from_secs(1)).is_ok());
        // File mode needs a readable file, unless the verification is disabled.
        let file = NetworkSettings { trust: CertTrust::File, ca_file: "Z:/missing.pem".into(), ..defaults.clone() };
        assert!(agent_with(&file, Duration::from_secs(1)).is_err());
        assert!(agent_with(&NetworkSettings { insecure: true, ..file }, Duration::from_secs(1)).is_ok());
        // Saved settings of an older version still load.
        let parsed: NetworkSettings = serde_json::from_str(r#"{"insecure":true}"#).unwrap();
        assert_eq!(parsed.trust, CertTrust::System);
        assert!(parsed.insecure);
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
