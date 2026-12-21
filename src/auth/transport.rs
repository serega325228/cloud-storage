use axum::{
    Json,
    extract::FromRequestParts,
    http::{HeaderMap, header::CACHE_CONTROL, request::Parts},
    response::{IntoResponse, Response},
};
use axum_extra::extract::cookie::{Cookie, CookieJar, SameSite};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::{User, tokens::ACCESS_TTL};
use crate::{
    error::{Result, ServiceError as Error},
    state::Shared,
};

const MODE_HEADER: &str = "x-refresh-mode";
const REFRESH_TOKEN: &str = "refresh_token";

fn refresh_cookie(value: String) -> Cookie<'static> {
    Cookie::build((REFRESH_TOKEN, value))
        .secure(true)
        .http_only(true)
        .same_site(SameSite::Strict)
        .path("/auth")
        .build()
}

pub(super) fn clear_cookie() -> CookieJar {
    let mut cookie = refresh_cookie(String::new());
    cookie.make_removal();
    CookieJar::new().add(cookie)
}

#[derive(Serialize)]
struct Session {
    user_id: Uuid,
    username: String,
    access_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    refresh_token: Option<String>,
    token_type: &'static str,
    expires_in: u64,
    session_id: Uuid,
}

pub(super) enum RefreshMode {
    Body,
    Cookie,
}

impl FromRequestParts<Shared> for RefreshMode {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, _: &Shared) -> Result<Self> {
        Self::from_headers(&parts.headers)
    }
}

impl RefreshMode {
    fn from_headers(headers: &HeaderMap) -> Result<Self> {
        let mut values = headers.get_all(MODE_HEADER).iter();
        match (values.next(), values.next()) {
            (None, _) => Ok(Self::Body),
            (Some(value), None) if value == "cookie" => Ok(Self::Cookie),
            _ => Err(Error::Invalid("expected X-Refresh-Mode: cookie")),
        }
    }

    pub(super) fn credential<'a>(&self, jar: &'a CookieJar, body: &'a Value) -> Result<&'a str> {
        let fields = body
            .as_object()
            .ok_or(Error::Invalid("expected a JSON object"))?;
        let cookie = jar.get(REFRESH_TOKEN);
        match self {
            Self::Cookie if !fields.is_empty() => {
                Err(Error::Invalid("cookie refresh requires an empty object"))
            }
            Self::Cookie => cookie.map(Cookie::value).ok_or(Error::Unauthorized),
            Self::Body if fields.is_empty() => Err(Error::Unauthorized),
            Self::Body if cookie.is_some() || fields.len() != 1 => {
                Err(Error::Invalid("expected only a refresh_token in the body"))
            }
            Self::Body => fields
                .get(REFRESH_TOKEN)
                .and_then(Value::as_str)
                .ok_or(Error::Unauthorized),
        }
    }

    pub(super) fn response(
        self,
        user: &User,
        username: String,
        access_token: String,
        refresh_token: String,
    ) -> Response {
        let jar = CookieJar::new();
        let (jar, refresh_token) = match self {
            Self::Body => (jar, Some(refresh_token)),
            Self::Cookie => (jar.add(refresh_cookie(refresh_token)), None),
        };
        let session = Session {
            user_id: user.id,
            username,
            access_token,
            refresh_token,
            token_type: "Bearer",
            expires_in: ACCESS_TTL,
            session_id: user.session_id,
        };
        ([(CACHE_CONTROL, "no-store")], jar, Json(session)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::to_bytes, http::header::SET_COOKIE};
    use serde_json::json;

    #[test]
    fn cookie_refresh_requires_single_explicit_header_and_empty_object() {
        let mut headers = HeaderMap::new();
        let jar = CookieJar::new().add(refresh_cookie("in-cookie".into()));
        let empty = json!({});
        let body = json!({"refresh_token": "in-body"});
        let native = RefreshMode::from_headers(&headers).unwrap();
        assert!(native.credential(&jar, &empty).is_err());
        assert!(native.credential(&jar, &body).is_err());
        assert_eq!(
            native.credential(&CookieJar::new(), &body).unwrap(),
            "in-body"
        );
        headers.insert(MODE_HEADER, "body".parse().unwrap());
        assert!(RefreshMode::from_headers(&headers).is_err());
        headers.insert(MODE_HEADER, "cookie".parse().unwrap());
        let browser = RefreshMode::from_headers(&headers).unwrap();
        assert_eq!(browser.credential(&jar, &empty).unwrap(), "in-cookie");
        assert!(browser.credential(&CookieJar::new(), &empty).is_err());
        for invalid in [
            body,
            json!({"refresh_token": null}),
            json!({"x": 1}),
            json!([]),
            Value::Null,
        ] {
            assert!(browser.credential(&jar, &invalid).is_err());
        }
        headers.append(MODE_HEADER, "cookie".parse().unwrap());
        assert!(RefreshMode::from_headers(&headers).is_err());
    }

    #[tokio::test]
    async fn browser_refresh_secret_stays_out_of_json_and_logout_expires_it() {
        let response = RefreshMode::Cookie.response(
            &User {
                id: Uuid::new_v4(),
                session_id: Uuid::new_v4(),
            },
            "user".into(),
            "access".into(),
            "in-cookie".into(),
        );
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        let logout = clear_cookie().into_response();
        for headers in [response.headers(), logout.headers()] {
            let cookie = Cookie::parse(headers[SET_COOKIE].to_str().unwrap()).unwrap();
            assert_eq!(cookie.name(), "refresh_token");
            assert_eq!(cookie.secure(), Some(true));
            assert_eq!(cookie.http_only(), Some(true));
            assert_eq!(cookie.same_site(), Some(SameSite::Strict));
            assert_eq!(cookie.path(), Some("/auth"));
        }
        assert!(
            response.headers()[SET_COOKIE]
                .to_str()
                .unwrap()
                .starts_with("refresh_token=in-cookie;")
        );
        assert!(
            logout.headers()[SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("Max-Age=0")
        );
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(body.get("refresh_token").is_none());
        assert_eq!(body["access_token"], "access");
    }
}
