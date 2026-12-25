use super::{
    HubRoutes, RouteHandler,
    cloudflare_access::{CloudflareAccessVerifier, KEYS_UNAVAILABLE},
    transport::Fault,
};
use p_999k::private_file::{MAX_PRIVATE_CONFIG_BYTES, open_private_file};
use serde::Deserialize;
use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    issuer: String,
    email: String,
    dot: Option<serde_json::Value>,
    codex: Option<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    audience: String,
    bearer_file: PathBuf,
}

pub(super) struct MailboxAccess {
    pub(super) verifier: CloudflareAccessVerifier,
    pub(super) bearer_file: PathBuf,
}

fn read_settings(home: &Path) -> io::Result<Option<Settings>> {
    let path = home.join("cloudflare-access.json");
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(invalid()),
        Ok(_) => {}
    }
    let bytes = private_bytes(&path, MAX_PRIVATE_CONFIG_BYTES).map_err(|_| invalid())?;
    let value = p_999k::mcp_request::strict_json(&bytes).map_err(|_| invalid())?;
    let settings: Settings = serde_json::from_value(value).map_err(|_| invalid())?;
    fn audience(binding: &serde_json::Value) -> Option<&str> {
        binding.get("audience")?.as_str()
    }
    if settings
        .dot
        .as_ref()
        .and_then(audience)
        .zip(settings.codex.as_ref().and_then(audience))
        .is_some_and(|(dot, codex)| dot == codex)
    {
        return Err(invalid());
    }
    Ok(Some(settings))
}

pub(super) fn mount(
    db: &Path,
    routes: &mut HubRoutes,
    hosted_dot: bool,
    managed: bool,
) -> io::Result<()> {
    let home = db.parent().ok_or_else(invalid)?;
    let settings = match read_settings(home) {
        Ok(Some(settings)) => settings,
        Ok(None) => return Ok(()),
        Err(_) if managed => {
            for path in ["/dot/mcp", "/codex/mcp"] {
                routes.disable(path);
            }
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    for (path, binding) in [("/dot/mcp", settings.dot), ("/codex/mcp", settings.codex)] {
        let Some(binding) = binding else { continue };
        let result = (|| -> io::Result<()> {
            let binding: Binding = serde_json::from_value(binding).map_err(|_| invalid())?;
            let Some(route) = routes.by_path.get_mut(path).filter(|route| {
                matches!(
                    route.handler,
                    RouteHandler::Dot(_) | RouteHandler::Mailbox(_, _)
                )
            }) else {
                return Ok(());
            };
            let verifier =
                CloudflareAccessVerifier::new(&settings.issuer, &binding.audience, &settings.email)
                    .map_err(|_| invalid())?;
            let bearer_file = if hosted_dot
                && path == "/dot/mcp"
                && binding.bearer_file == Path::new(&crate::lifecycle::hosted_dot_bearer_name(home))
            {
                crate::lifecycle::hosted_dot_bearer_file(home)?
            } else {
                home.join(binding.bearer_file)
            };
            route.access = Some(MailboxAccess {
                verifier,
                bearer_file,
            });
            Ok(())
        })();
        if let Err(error) = result {
            if !managed {
                return Err(error);
            }
            routes.disable(path);
        }
    }
    Ok(())
}

impl MailboxAccess {
    pub(super) fn authorization(&self, assertions: &[Vec<u8>]) -> Result<Vec<u8>, Fault> {
        self.verifier
            .verify(assertions)
            .map_err(|error| match error {
                KEYS_UNAVAILABLE => (503, error),
                _ => (403, error),
            })?;
        let token = private_bytes(&self.bearer_file, 265)?;
        let token = token.trim_ascii_end();
        let token = token.strip_prefix(b"Bearer ").unwrap_or(token);
        if token.is_empty()
            || token.len() > 256
            || token.iter().any(|byte| !byte.is_ascii_graphic())
        {
            return Err((503, "auth_unavailable"));
        }
        let mut header = b"Bearer ".to_vec();
        header.extend_from_slice(token);
        Ok(header)
    }
}

fn private_bytes(path: &Path, limit: u64) -> Result<Vec<u8>, Fault> {
    let mut bytes = Vec::new();
    open_private_file(path)?
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| (503, "auth_unavailable"))?;
    if bytes.len() as u64 > limit {
        return Err((503, "auth_unavailable"));
    }
    Ok(bytes)
}

fn invalid() -> io::Error {
    io::Error::other("invalid Cloudflare Access mailbox configuration")
}
