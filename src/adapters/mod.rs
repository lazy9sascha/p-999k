//! Agent-specific receiving and execution bindings.
#[cfg(feature = "codex-receiver")]
pub mod codex;
mod codex_binding;
pub use codex_binding::Binding as CodexBinding;
