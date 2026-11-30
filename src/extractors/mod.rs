use axum::{
    body::to_bytes,
    extract::{FromRequest, OriginalUri, Request},
    http::StatusCode,
};
use hmac::{Hmac, KeyInit, Mac};
use serde::de::DeserializeOwned;
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::env_vars::get_hmac_secrets;

const MAX_SKEW_SECS: i64 = 300;
const MAX_BODY: usize = 64 * 1024;

pub struct SignedJson<T>(pub T);

fn signature_is_valid(secrets: &[Vec<u8>], ts: i64, path: &str, body: &[u8], sig: &[u8]) -> bool {
    secrets.iter().any(|secret| {
        let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret) else {
            return false;
        };
        mac.update(ts.to_string().as_bytes());
        mac.update(b"\n");
        mac.update(path.as_bytes());
        mac.update(b"\n");
        mac.update(body);
        mac.verify_slice(sig).is_ok() // comparação em tempo constante
    })
}

impl<S, T> FromRequest<S> for SignedJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = StatusCode;

    async fn from_request(req: Request, _state: &S) -> Result<Self, Self::Rejection> {
        let path = req
            .extensions()
            .get::<OriginalUri>()
            .map(|u| u.0.path().to_string())
            .unwrap_or_else(|| req.uri().path().to_string());

        let (parts, body) = req.into_parts();

        let ts: i64 = parts
            .headers
            .get("x-timestamp")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .ok_or(StatusCode::UNAUTHORIZED)?;

        let sig = parts
            .headers
            .get("x-signature")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| hex::decode(v).ok())
            .ok_or(StatusCode::UNAUTHORIZED)?;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .as_secs() as i64;
        if (now - ts).abs() > MAX_SKEW_SECS {
            return Err(StatusCode::UNAUTHORIZED);
        }

        let bytes = to_bytes(body, MAX_BODY)
            .await
            .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;

        if !signature_is_valid(&get_hmac_secrets(), ts, &path, &bytes, &sig) {
            return Err(StatusCode::UNAUTHORIZED);
        }

        let value = serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
        Ok(SignedJson(value))
    }
}
