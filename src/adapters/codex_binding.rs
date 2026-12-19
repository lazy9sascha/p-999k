//! The Codex binding file format. It is outside `codex` so that `migrate-names` reads it in
//! every build.
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub thread_id: String,
    pub endpoint: PathBuf,
    pub cwd: PathBuf,
    // FIXME(yagni): dead approved_inputs field - rewrite old bindings once and drop it
    /// Ignored. Kept only so existing binding files still load.
    #[serde(default)]
    pub approved_inputs: Vec<String>,
    pub registration: PathBuf,
}
impl Binding {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.thread_id.trim().is_empty()
            || self.thread_id.len() > 1024
            || !self.endpoint.is_absolute()
            || !self.cwd.is_absolute()
            || !self.registration.is_absolute()
        {
            return Err("invalid_codex_binding");
        }
        if serde_json::to_vec(self)
            .map_err(|_| "invalid_codex_binding")?
            .len()
            > 65536
        {
            return Err("binding_too_large");
        }
        Ok(())
    }
}
