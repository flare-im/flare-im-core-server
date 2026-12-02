//! App id normalization: blank and `default` map to the default app `"0"`.

pub const DEFAULT_APP_ID: &str = "0";

#[inline]
pub fn normalize_app_id(app_id: impl AsRef<str>) -> String {
    match app_id.as_ref().trim() {
        "" | "default" => DEFAULT_APP_ID.to_string(),
        app_id => app_id.to_string(),
    }
}

#[inline]
pub fn normalize_optional_app_id(app_id: Option<&str>) -> Option<String> {
    app_id
        .map(str::trim)
        .filter(|app_id| !app_id.is_empty())
        .map(normalize_app_id)
}
