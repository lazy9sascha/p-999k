//! An opaque, host-local origin selected by a new installation.

/// Which socket directory an installation uses. The descriptor `kind` that the
/// registrar returns decides it, so the local and remote ingress always agree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OriginLayout {
    /// `unix_v1`. Installations created by 0.3.18 and earlier keep this directory.
    Legacy,
    /// `unix_v2`. New installations.
    Current,
}

impl OriginLayout {
    pub(crate) fn kind(self) -> &'static str {
        match self {
            Self::Legacy => "unix_v1",
            Self::Current => "unix_v2",
        }
    }

    pub(crate) fn from_kind(kind: &str) -> Option<Self> {
        match kind {
            "unix_v1" => Some(Self::Legacy),
            "unix_v2" => Some(Self::Current),
            _ => None,
        }
    }

    fn prefix(self) -> &'static str {
        match self {
            Self::Legacy => "pmq-",
            Self::Current => "p999k-",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnixOrigin {
    nonce: String,
    layout: OriginLayout,
}

#[allow(
    dead_code,
    reason = "The CLI and the registrar include this module and each uses a different part"
)]
impl UnixOrigin {
    fn valid(nonce: &str) -> bool {
        nonce.len() == 32
            && nonce
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }

    /// A new installation always uses the current layout.
    pub(crate) fn parse(nonce: &str) -> Option<Self> {
        Self::parse_layout(OriginLayout::Current, nonce)
    }

    pub(crate) fn parse_layout(layout: OriginLayout, nonce: &str) -> Option<Self> {
        Self::valid(nonce).then(|| Self {
            nonce: nonce.into(),
            layout,
        })
    }

    pub(crate) fn parse_kind(kind: &str, nonce: &str) -> Option<Self> {
        Self::parse_layout(OriginLayout::from_kind(kind)?, nonce)
    }

    pub(crate) fn nonce(&self) -> &str {
        &self.nonce
    }

    pub(crate) fn layout(&self) -> OriginLayout {
        self.layout
    }

    pub(crate) fn kind(&self) -> &'static str {
        self.layout.kind()
    }

    /// The same origin in the layout used before the rename.
    pub(crate) fn legacy(&self) -> Self {
        Self {
            nonce: self.nonce.clone(),
            layout: OriginLayout::Legacy,
        }
    }

    /// The same nonce in the other layout.
    #[cfg(test)]
    pub(crate) fn layout_peer(&self) -> Self {
        Self::parse_layout(OriginLayout::Current, &self.nonce).unwrap()
    }

    pub(crate) fn directory_name(&self) -> String {
        format!("{}{}", self.layout.prefix(), self.nonce)
    }

    pub(crate) fn socket_path(&self) -> String {
        format!("/private/tmp/{}/hub.sock", self.directory_name())
    }

    /// Registry pin. A legacy origin keeps the bare nonce stored by earlier
    /// registrars, so a pin of one layout can never match the other.
    pub(crate) fn pin(&self) -> String {
        match self.layout {
            OriginLayout::Legacy => self.nonce.clone(),
            OriginLayout::Current => self.directory_name(),
        }
    }

    /// Every pin that would use this nonce in either layout.
    pub(crate) fn pins(&self) -> [String; 2] {
        [self.legacy().pin(), Self::parse(&self.nonce).unwrap().pin()]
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
