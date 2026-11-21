use std::collections::BTreeMap;

const SENSITIVE_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "api-key",
    "cookie",
    "set-cookie",
    "x-auth-token",
    "x-goog-api-key",
];

/// Preserve the header names while replacing credential values.
pub fn redact_headers(headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    headers
        .iter()
        .map(|(name, value)| {
            let value = if SENSITIVE_HEADERS
                .iter()
                .any(|sensitive| name.eq_ignore_ascii_case(sensitive))
            {
                "[REDACTED]".to_owned()
            } else {
                value.clone()
            };
            (name.clone(), value)
        })
        .collect()
}

/// Strip credentials from a URL before persisting it.
/// Malformed recorded URL strings and non-URL placeholders are kept as supplied.
pub(crate) fn redact_url(raw: &str) -> String {
    if let Ok(mut url) = reqwest::Url::parse(raw)
        && (!url.username().is_empty() || url.password().is_some())
    {
        let _ = url.set_username("");
        let _ = url.set_password(None);
        return url.into();
    }
    raw.to_owned()
}
