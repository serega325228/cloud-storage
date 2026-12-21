use std::borrow::Cow;

use jsonwebtoken::{
    Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode, get_current_timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::User;
use crate::error::{Result, ServiceError as Error};

const ISSUER: &str = "cloud-storage";
const AUDIENCE: &str = "cloud-storage-api";
pub(super) const ACCESS_TTL: u64 = 600;

#[derive(Serialize, Deserialize)]
struct Claims {
    iss: Cow<'static, str>,
    aud: Cow<'static, str>,
    exp: u64,
    sub: Uuid,
    sid: Uuid,
    jti: Uuid,
}

pub struct Tokens {
    header: Header,
    encoding: EncodingKey,
    decoding: DecodingKey,
    validation: Validation,
}

impl Tokens {
    pub fn new(secret: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(secret.len() >= 32, "JWT_SECRET must be at least 32 bytes");
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_required_spec_claims(&["iss", "aud", "exp", "sub"]);
        validation.set_issuer(&[ISSUER]);
        validation.set_audience(&[AUDIENCE]);
        validation.validate_nbf = true;
        validation.leeway = 0;
        // jsonwebtoken checks exp < now; reject equality as well.
        validation.reject_tokens_expiring_in_less_than = 1;
        Ok(Self {
            header: Header::new(Algorithm::HS256),
            encoding: EncodingKey::from_secret(secret.as_bytes())?,
            decoding: DecodingKey::from_secret(secret.as_bytes())?,
            validation,
        })
    }

    pub(super) fn issue(&self, user: &User) -> anyhow::Result<String> {
        let claims = Claims {
            iss: ISSUER.into(),
            aud: AUDIENCE.into(),
            exp: get_current_timestamp() + ACCESS_TTL,
            sub: user.id,
            sid: user.session_id,
            jti: Uuid::new_v4(),
        };
        Ok(encode(&self.header, &claims, &self.encoding)?)
    }

    pub(super) fn verify(&self, token: &str) -> Result<User> {
        let claims = decode::<Claims>(token, &self.decoding, &self.validation)
            .map_err(|_| Error::Unauthorized)?
            .claims;
        Ok(User {
            id: claims.sub,
            session_id: claims.sid,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn user() -> User {
        User {
            id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
        }
    }

    #[test]
    fn rejects_short_signing_secrets() {
        assert!(Tokens::new(&"a".repeat(31)).is_err());
        assert!(Tokens::new(&"a".repeat(32)).is_ok());
    }

    #[test]
    fn access_tokens_bind_user_and_session_and_reject_tampering() {
        let tokens = Tokens::new(&"a".repeat(32)).unwrap();
        let user = user();
        let first = tokens.issue(&user).unwrap();
        let second = tokens.issue(&user).unwrap();
        let verified = tokens.verify(&first).unwrap();
        assert_eq!(verified.id, user.id);
        assert_eq!(verified.session_id, user.session_id);
        let claims = |token: &str| {
            decode::<Claims>(token, &tokens.decoding, &tokens.validation)
                .unwrap()
                .claims
        };
        assert_ne!(claims(&first).jti, claims(&second).jti);
        let (message, _) = first.rsplit_once('.').unwrap();
        let (_, signature) = second.rsplit_once('.').unwrap();
        let tampered = format!("{message}.{signature}");
        assert!(matches!(tokens.verify(&tampered), Err(Error::Unauthorized)));
    }

    #[test]
    fn rejects_signed_tokens_outside_the_access_policy() {
        let tokens = Tokens::new(&"a".repeat(64)).unwrap();
        let token = tokens.issue(&user()).unwrap();
        let claims = decode::<Value>(&token, &tokens.decoding, &tokens.validation)
            .unwrap()
            .claims;
        let rejected = |header: &Header, claims: &Value| {
            let token = encode(header, claims, &tokens.encoding).unwrap();
            assert!(matches!(tokens.verify(&token), Err(Error::Unauthorized)));
        };
        rejected(&Header::new(Algorithm::HS512), &claims);
        for (name, value) in [
            ("exp", json!(get_current_timestamp() - 1)),
            ("exp", json!(get_current_timestamp())),
            ("aud", json!("other-api")),
            ("iss", json!("other-service")),
            ("sid", json!("not-a-session")),
        ] {
            let mut altered = claims.clone();
            altered[name] = value;
            rejected(&tokens.header, &altered);
        }
        for name in ["iss", "aud", "exp", "sub", "sid", "jti"] {
            let mut altered = claims.clone();
            altered.as_object_mut().unwrap().remove(name);
            rejected(&tokens.header, &altered);
        }
    }
}
