// Synthetic service backend for receiver tests; production uses the HTTP client.
pub struct LocalTransport {
    pub db: std::path::PathBuf,
    pub registration: std::path::PathBuf,
}
impl p_999k::receiver_client::Transport for LocalTransport {
    fn call(
        &self,
        request: p_999k::receiver_api::Request,
    ) -> std::result::Result<serde_json::Value, &'static str> {
        p_999k::receiver_api::execute(&self.db, &self.registration, "codex-local", request, || {
            Ok(())
        })
        .map_err(|error| match error {
            p_999k::Error::Invalid(code) => code,
            _ => "receiver_api_failed",
        })
    }
}
pub fn open(
    db: &std::path::Path,
    binding: p_999k::adapters::codex::receiver::Binding,
) -> std::result::Result<p_999k::adapters::codex::receiver::Receiver, &'static str> {
    let transport = LocalTransport {
        db: db.into(),
        registration: binding.registration.clone(),
    };
    p_999k::adapters::codex::receiver::Receiver::open(
        &db.with_extension("receiver-state"),
        binding,
        Box::new(transport),
    )
}
