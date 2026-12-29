//! Shared assertions for Chat Completions gateway requests at both HTTP boundaries.

pub(crate) fn assert_gateway_auth(headers: &str, key: &str) {
    let mut found = false;
    for (name, value) in headers.lines().filter_map(|line| line.split_once(':')) {
        assert!(!name.eq_ignore_ascii_case("authorization"));
        assert!(!name.eq_ignore_ascii_case("x-opencode-session"));
        if name.eq_ignore_ascii_case("x-api-key") {
            assert!(!found, "duplicate gateway header");
            assert!(value.trim() == key, "gateway key changed");
            found = true;
        }
    }
    assert!(found, "missing gateway header");
}
