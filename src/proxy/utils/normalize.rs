pub fn normalize_url(path_query: &str, addr: &str) -> String {
    let addr = addr.trim().trim_end_matches('/');
    let has_scheme = addr.len() >= 7
        && (addr[..7].eq_ignore_ascii_case("http://")
            || (addr.len() >= 8 && addr[..8].eq_ignore_ascii_case("https://")));

    let base_url = if has_scheme {
        addr.to_string()
    } else {
        format!("http://{addr}")
    };

    let path = path_query.trim();
    if path.is_empty() {
        return base_url;
    }

    let path = path.trim_start_matches('/');
    format!("{base_url}/{path}")
}
