#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestScheme {
    Http,
    Https,
}

impl RequestScheme {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }
}

tokio::task_local! {
    static REQUEST_SCHEME: RequestScheme;
}

pub async fn scope_request_scheme<F>(scheme: RequestScheme, future: F) -> F::Output
where
    F: std::future::Future,
{
    REQUEST_SCHEME.scope(scheme, future).await
}

pub fn current_request_scheme() -> RequestScheme {
    REQUEST_SCHEME
        .try_with(|scheme| *scheme)
        .unwrap_or(RequestScheme::Https)
}

pub fn websocket_origin_allowed(headers: &[&str]) -> bool {
    websocket_origin_allowed_for_scheme(headers, RequestScheme::Https)
}

pub fn websocket_origin_allowed_for_scheme(headers: &[&str], scheme: RequestScheme) -> bool {
    let Some(origin) = header(headers, "origin") else {
        return true;
    };
    let Some(host) = header(headers, "host") else {
        return false;
    };
    origin.eq_ignore_ascii_case(&format!("{}://{host}", scheme.as_str()))
}

pub fn websocket_origin_allowed_for_request(
    headers: &[&str],
    current_scheme: RequestScheme,
    trusts_forwarded_proto: bool,
) -> bool {
    let origin_scheme = if current_scheme == RequestScheme::Http
        && trusts_forwarded_proto
        && header(headers, "x-forwarded-proto")
            .is_some_and(|value| value.eq_ignore_ascii_case("https"))
    {
        RequestScheme::Https
    } else {
        current_scheme
    };
    websocket_origin_allowed_for_scheme(headers, origin_scheme)
}

fn header<'a>(headers: &'a [&'a str], name: &str) -> Option<&'a str> {
    headers.iter().find_map(|line| {
        let (header, value) = line.split_once(':')?;
        header
            .trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim())
    })
}

#[cfg(test)]
mod tests {
    use super::{
        RequestScheme, current_request_scheme, scope_request_scheme, websocket_origin_allowed,
        websocket_origin_allowed_for_request, websocket_origin_allowed_for_scheme,
    };

    #[test]
    fn websocket_origin_must_match_host() {
        assert!(websocket_origin_allowed(&[
            "Host: caster.example",
            "Origin: https://caster.example",
        ]));
        assert!(websocket_origin_allowed(&["Host: caster.example"]));
        assert!(!websocket_origin_allowed(&[
            "Host: caster.example",
            "Origin: https://attacker.example",
        ]));
        assert!(!websocket_origin_allowed(&[
            "Host: caster.example",
            "Origin: http://caster.example",
        ]));
        assert!(!websocket_origin_allowed(&[
            "Origin: https://caster.example"
        ]));
    }

    #[test]
    fn websocket_origin_accepts_the_active_http_scheme() {
        assert!(websocket_origin_allowed_for_scheme(
            &["Host: caster.example", "Origin: http://caster.example",],
            RequestScheme::Http,
        ));
        assert!(!websocket_origin_allowed_for_scheme(
            &["Host: caster.example", "Origin: https://caster.example",],
            RequestScheme::Http,
        ));
    }

    #[test]
    fn trusted_https_proxy_can_forward_an_https_websocket_origin() {
        let headers = [
            "Host: caster.example",
            "Origin: https://caster.example",
            "X-Forwarded-Proto: https",
        ];
        assert!(websocket_origin_allowed_for_request(
            &headers,
            RequestScheme::Http,
            true,
        ));
        assert!(!websocket_origin_allowed_for_request(
            &headers,
            RequestScheme::Http,
            false,
        ));
    }

    #[tokio::test]
    async fn request_scheme_is_scoped() {
        assert_eq!(current_request_scheme(), RequestScheme::Https);
        assert_eq!(
            scope_request_scheme(RequestScheme::Http, async { current_request_scheme() }).await,
            RequestScheme::Http
        );
        assert_eq!(current_request_scheme(), RequestScheme::Https);
    }
}
