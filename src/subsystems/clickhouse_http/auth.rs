//! credential extraction and lock checks for the clickhouse http proxy, kept free of
//! any io so it can be unit tested

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use hyper::{
    HeaderMap, Method,
    header::{AUTHORIZATION, HeaderName},
};

pub const HEADER_USER: HeaderName = HeaderName::from_static("x-clickhouse-user");
pub const HEADER_KEY: HeaderName = HeaderName::from_static("x-clickhouse-key");
pub const HEADER_DATABASE: HeaderName = HeaderName::from_static("x-clickhouse-database");

#[derive(Debug, PartialEq, Eq)]
pub struct HttpCredentials {
    pub user: String,
    pub password: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AuthError {
    /// no credentials at all, clickhouse would fall back to the `default` user
    Missing,
    /// more than one of the methods clickhouse accepts, or one of them repeated,
    /// clickhouse refuses these as well so we never have to pick a winner
    Ambiguous,
    /// an `Authorization` header that is not valid basic auth
    Malformed,
}

/// every `key=value` pair of the url query, percent decoded
pub fn query_pairs(query: Option<&str>) -> Vec<(String, String)> {
    query
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect()
        })
        .unwrap_or_default()
}

fn single_header(headers: &HeaderMap, name: &HeaderName) -> Result<Option<String>, AuthError> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(AuthError::Ambiguous);
    }
    value
        .to_str()
        .map(|v| Some(v.to_string()))
        .map_err(|_| AuthError::Malformed)
}

fn single_param(query: &[(String, String)], name: &str) -> Result<Option<String>, AuthError> {
    let mut values = query.iter().filter(|(k, _)| k == name).map(|(_, v)| v);
    let value = values.next().cloned();
    if values.next().is_some() {
        return Err(AuthError::Ambiguous);
    }
    Ok(value)
}

/// pulls the credentials out of a request the way clickhouse does, checked in order:
/// `X-ClickHouse-User` / `X-ClickHouse-Key`, `Authorization: Basic`, then the
/// `user` / `password` url parameters
///
/// mixing methods is rejected outright, clickhouse refuses those requests too, so the
/// user we route by is always the user clickhouse authenticates
pub fn extract(
    headers: &HeaderMap,
    query: &[(String, String)],
) -> Result<HttpCredentials, AuthError> {
    let header_user = single_header(headers, &HEADER_USER)?;
    let header_key = single_header(headers, &HEADER_KEY)?;
    let authorization = single_header(headers, &AUTHORIZATION)?;
    let param_user = single_param(query, "user")?;
    let param_password = single_param(query, "password")?;

    let uses_headers = header_user.is_some() || header_key.is_some();
    let uses_basic = authorization.is_some();
    let uses_params = param_user.is_some() || param_password.is_some();
    if usize::from(uses_headers) + usize::from(uses_basic) + usize::from(uses_params) > 1 {
        return Err(AuthError::Ambiguous);
    }

    if uses_headers {
        return Ok(HttpCredentials {
            user: header_user.ok_or(AuthError::Missing)?,
            password: header_key.unwrap_or_default(),
        });
    }

    if let Some(authorization) = authorization {
        let (scheme, encoded) = authorization
            .trim()
            .split_once(' ')
            .ok_or(AuthError::Malformed)?;
        if !scheme.eq_ignore_ascii_case("basic") {
            return Err(AuthError::Malformed);
        }
        let decoded = B64
            .decode(encoded.trim())
            .map_err(|_| AuthError::Malformed)?;
        let decoded = String::from_utf8(decoded).map_err(|_| AuthError::Malformed)?;
        let (user, password) = decoded.split_once(':').ok_or(AuthError::Malformed)?;
        return Ok(HttpCredentials {
            user: user.to_string(),
            password: password.to_string(),
        });
    }

    if uses_params {
        return Ok(HttpCredentials {
            user: param_user.ok_or(AuthError::Missing)?,
            password: param_password.unwrap_or_default(),
        });
    }

    Err(AuthError::Missing)
}

/// the database a request runs against, for the connection stats only
pub fn database(headers: &HeaderMap, query: &[(String, String)]) -> Option<String> {
    headers
        .get(&HEADER_DATABASE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| {
            query
                .iter()
                .find(|(k, _)| k == "database")
                .map(|(_, v)| v.clone())
        })
        .filter(|db| !db.is_empty())
}

/// whether clickhouse runs the request read only: GET (and HEAD) requests always are,
/// anything else only when every `readonly` parameter is `1`
pub fn is_read_only(method: &Method, query: &[(String, String)]) -> bool {
    if method == Method::GET || method == Method::HEAD {
        return true;
    }

    let mut readonly = query.iter().filter(|(k, _)| k == "readonly").peekable();
    readonly.peek().is_some() && readonly.all(|(_, v)| v == "1")
}

#[derive(Debug, PartialEq, Eq)]
pub enum LockDecision {
    Allow,
    /// the instance is locked (suspended), nothing goes through
    Locked(&'static str),
    /// the instance is write locked and the request may write
    WriteLocked(&'static str),
}

pub fn check_locks(
    locked: Option<&'static str>,
    write_locked: Option<&'static str>,
    read_only: bool,
) -> LockDecision {
    if let Some(state) = locked {
        return LockDecision::Locked(state);
    }
    match write_locked {
        Some(state) if !read_only => LockDecision::WriteLocked(state),
        _ => LockDecision::Allow,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::header::HeaderValue;

    fn headers(pairs: &[(&HeaderName, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(
                (*name).clone(),
                HeaderValue::from_str(value).expect("valid header"),
            );
        }
        map
    }

    fn creds(user: &str, password: &str) -> Result<HttpCredentials, AuthError> {
        Ok(HttpCredentials {
            user: user.to_string(),
            password: password.to_string(),
        })
    }

    #[test]
    fn clickhouse_headers() {
        let h = headers(&[(&HEADER_USER, "u1234abcd_app"), (&HEADER_KEY, "secret")]);
        assert_eq!(extract(&h, &[]), creds("u1234abcd_app", "secret"));
    }

    #[test]
    fn clickhouse_user_header_without_key_has_empty_password() {
        let h = headers(&[(&HEADER_USER, "u1234abcd_app")]);
        assert_eq!(extract(&h, &[]), creds("u1234abcd_app", ""));
    }

    #[test]
    fn key_header_without_user_is_missing() {
        let h = headers(&[(&HEADER_KEY, "secret")]);
        assert_eq!(extract(&h, &[]), Err(AuthError::Missing));
    }

    #[test]
    fn basic_auth() {
        let value = format!("Basic {}", B64.encode("u1234abcd_app:p:a:ss"));
        let h = headers(&[(&AUTHORIZATION, &value)]);
        assert_eq!(extract(&h, &[]), creds("u1234abcd_app", "p:a:ss"));
    }

    #[test]
    fn basic_auth_scheme_is_case_insensitive() {
        let value = format!("basic {}", B64.encode("u1234abcd_app:secret"));
        let h = headers(&[(&AUTHORIZATION, &value)]);
        assert_eq!(extract(&h, &[]), creds("u1234abcd_app", "secret"));
    }

    #[test]
    fn bearer_and_broken_basic_are_malformed() {
        for value in ["Bearer abc", "Basic !!!", "Basic", "Basic dXNlcg=="] {
            let h = headers(&[(&AUTHORIZATION, value)]);
            assert_eq!(extract(&h, &[]), Err(AuthError::Malformed), "{value}");
        }
    }

    #[test]
    fn url_params() {
        let q = query_pairs(Some(
            "query=SELECT%201&user=u1234abcd_app&password=s%26cret",
        ));
        assert_eq!(
            extract(&HeaderMap::new(), &q),
            creds("u1234abcd_app", "s&cret")
        );
    }

    #[test]
    fn nothing_is_missing() {
        let q = query_pairs(Some("query=SELECT%201"));
        assert_eq!(extract(&HeaderMap::new(), &q), Err(AuthError::Missing));
    }

    #[test]
    fn mixing_methods_is_ambiguous() {
        let basic = format!("Basic {}", B64.encode("u1234abcd_app:secret"));
        let q = query_pairs(Some("user=u5678abcd_other&password=x"));

        let h = headers(&[(&HEADER_USER, "u1234abcd_app"), (&AUTHORIZATION, &basic)]);
        assert_eq!(extract(&h, &[]), Err(AuthError::Ambiguous));

        let h = headers(&[(&HEADER_USER, "u1234abcd_app")]);
        assert_eq!(extract(&h, &q), Err(AuthError::Ambiguous));

        let h = headers(&[(&AUTHORIZATION, &basic)]);
        assert_eq!(extract(&h, &q), Err(AuthError::Ambiguous));
    }

    #[test]
    fn repeated_values_are_ambiguous() {
        let h = headers(&[
            (&HEADER_USER, "u1234abcd_app"),
            (&HEADER_USER, "u5678abcd_b"),
        ]);
        assert_eq!(extract(&h, &[]), Err(AuthError::Ambiguous));

        let q = query_pairs(Some("user=u1234abcd_app&user=u5678abcd_b"));
        assert_eq!(extract(&HeaderMap::new(), &q), Err(AuthError::Ambiguous));
    }

    #[test]
    fn database_from_header_then_param() {
        let q = query_pairs(Some("database=from_param"));
        let h = headers(&[(&HEADER_DATABASE, "from_header")]);
        assert_eq!(database(&h, &q).as_deref(), Some("from_header"));
        assert_eq!(
            database(&HeaderMap::new(), &q).as_deref(),
            Some("from_param")
        );
        assert_eq!(database(&HeaderMap::new(), &[]), None);
    }

    #[test]
    fn read_only_requests() {
        assert!(is_read_only(&Method::GET, &[]));
        assert!(is_read_only(&Method::HEAD, &[]));
        assert!(!is_read_only(&Method::POST, &[]));
        assert!(is_read_only(
            &Method::POST,
            &query_pairs(Some("readonly=1"))
        ));
        assert!(!is_read_only(
            &Method::POST,
            &query_pairs(Some("readonly=0"))
        ));
        assert!(!is_read_only(
            &Method::POST,
            &query_pairs(Some("readonly=2"))
        ));
        assert!(!is_read_only(
            &Method::POST,
            &query_pairs(Some("readonly=1&readonly=0"))
        ));
    }

    #[test]
    fn lock_checks() {
        assert_eq!(check_locks(None, None, false), LockDecision::Allow);
        assert_eq!(check_locks(None, None, true), LockDecision::Allow);

        assert_eq!(
            check_locks(Some("suspended"), None, true),
            LockDecision::Locked("suspended")
        );
        assert_eq!(
            check_locks(Some("suspended"), Some("export"), true),
            LockDecision::Locked("suspended")
        );

        assert_eq!(
            check_locks(None, Some("export"), false),
            LockDecision::WriteLocked("export")
        );
        assert_eq!(check_locks(None, Some("export"), true), LockDecision::Allow);
    }
}
