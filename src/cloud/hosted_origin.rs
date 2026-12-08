//! An opaque, host-local origin selected by a new installation.

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct UnixOrigin(String);

impl UnixOrigin {
    pub(crate) fn parse(nonce: &str) -> Option<Self> {
        (nonce.len() == 32
            && nonce
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
        .then(|| Self(nonce.into()))
    }

    pub(crate) fn nonce(&self) -> &str {
        &self.0
    }

    pub(crate) fn directory_name(&self) -> String {
        format!("pmq-{}", self.0)
    }

    pub(crate) fn socket_path(&self) -> String {
        format!("/private/tmp/{}/hub.sock", self.directory_name())
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize, PartialEq, Eq)]
pub(crate) struct HostedDotOauth {
    pub(crate) issuer: String,
    pub(crate) audience: String,
}

impl HostedDotOauth {
    pub(crate) fn valid(&self) -> bool {
        self.issuer
            .strip_prefix("https://")
            .and_then(|s| s.strip_suffix(".cloudflareaccess.com"))
            .is_some_and(|team| {
                !team.is_empty()
                    && team.len() <= 63
                    && !team.starts_with('-')
                    && !team.ends_with('-')
                    && team
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            })
            && self.audience.len() == 64
            && self.audience.bytes().all(|b| b.is_ascii_hexdigit())
    }
}

// Dot's cached binding is optional. An explicit Dot enrollment can repair it.
pub(crate) fn cached_dot_oauth<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<HostedDotOauth>, D::Error> {
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Cached {
        Binding(HostedDotOauth),
        Invalid(serde::de::IgnoredAny),
    }
    Ok(
        match <Cached as serde::Deserialize>::deserialize(deserializer)? {
            Cached::Binding(binding) if binding.valid() => Some(binding),
            _ => None,
        },
    )
}
