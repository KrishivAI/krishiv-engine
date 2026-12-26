// SPDX-License-Identifier: Apache-2.0
//! The two admin routes of the local issuer: sign a token, and refuse one. Both need an admin
//! principal, checked by the guard of the rest of the admin API (not by an MCP token).

use std::sync::Arc;
use std::time::Duration;

use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use krishiv_session::auth::{MintError, Revoke, RevokeError, Role};
use serde_json::{Map, Value, json};

use super::Shared;
use crate::admin_v1::browser::content_type_ok;
use crate::admin_v1::rest::{bearer, error_response, json_response, refusal_error, request_id_of};
use crate::admin_v1::{AdminError, ErrorKind};
use crate::guard::{Access, GuardRequest, GuardSurface, Refusal, peer_leaf_of, peer_of};

/// The largest body: a few short names.
const MAX_BODY_BYTES: usize = 16 * 1024;

pub(super) async fn mint(State(shared): State<Arc<Shared>>, req: Request) -> Response {
    respond(&shared, req, "mint", mint_token).await
}

pub(super) async fn revoke(State(shared): State<Arc<Shared>>, req: Request) -> Response {
    respond(&shared, req, "revoke", revoke_access).await
}

type Action = fn(&Shared, &str, &Map<String, Value>) -> Result<Value, AdminError>;

async fn respond(
    shared: &Arc<Shared>,
    req: Request,
    name: &'static str,
    action: Action,
) -> Response {
    let request_id = request_id_of(&req);
    let refuse = |status, message| {
        let mut response = error_response(&AdminError::invalid_argument(message), &request_id);
        *response.status_mut() = status;
        response
    };
    if !shared.host_ok(&req) {
        return refuse(
            StatusCode::MISDIRECTED_REQUEST,
            "the Host header is not one this listener serves",
        );
    }
    if !content_type_ok(&req, false) {
        return refuse(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "the Content-Type must be application/json",
        );
    }
    match run(shared, req, name, action).await {
        Ok(body) => {
            let mut response = json_response(StatusCode::OK, body.to_string());
            // A minted token must not stay in a cache on the way.
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            response
        }
        Err(error) => error_response(&error, &request_id),
    }
}

async fn run(
    shared: &Arc<Shared>,
    req: Request,
    name: &'static str,
    action: Action,
) -> Result<Value, AdminError> {
    let (token, malformed) = bearer(req.headers());
    let ask = GuardRequest::new(GuardSurface::Admin, Access::Authenticated)
        .with_token(token.as_deref())
        .with_malformed(malformed)
        .with_peer(peer_of(req.extensions()))
        .with_peer_leaf(peer_leaf_of(req.extensions()));
    let admin = (shared.guard.authenticate(ask).await).map_err(refusal_error)?;
    if !admin.is_admin() {
        tracing::warn!(
            target: "krishiv::audit",
            principal = ?admin.principal,
            role = admin.role.as_deref().unwrap_or("none"),
            surface = "admin",
            action = name,
            error_class = "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "MCP token action denied"
        );
        return Err(refusal_error(Refusal::Denied));
    }
    let body = to_bytes(req.into_body(), MAX_BODY_BYTES)
        .await
        .map_err(|_| AdminError::invalid_argument("the body could not be read or is too large"))?;
    let Ok(Value::Object(fields)) = serde_json::from_slice(&body) else {
        return Err(AdminError::invalid_argument(
            "the body must be a JSON object",
        ));
    };
    // A revocation writes and syncs its file.
    let shared = Arc::clone(shared);
    tokio::task::spawn_blocking(move || action(&shared, &admin.principal, &fields))
        .await
        .map_err(|_| AdminError::internal("the request did not finish"))?
}

/// `{principal, role?, ttlSeconds?}` to `{token, jti, expiresAt, role}`.
fn mint_token(
    shared: &Shared,
    admin: &str,
    fields: &Map<String, Value>,
) -> Result<Value, AdminError> {
    only(fields, &["principal", "role", "ttlSeconds"])?;
    let principal = text(fields, "principal")?
        .ok_or_else(|| AdminError::invalid_argument("`principal` is required"))?;
    let role = match text(fields, "role")? {
        None => Role::Viewer,
        Some(name) => Role::parse(name).ok_or_else(|| {
            AdminError::invalid_argument("`role` must be viewer, operator or admin")
        })?,
    };
    let ttl = match fields.get("ttlSeconds") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_u64().map(Duration::from_secs).ok_or_else(|| {
            AdminError::invalid_argument("`ttlSeconds` must be a whole number of seconds")
        })?),
    };
    let minted = (shared.auth.mint(admin, principal, role, ttl)).map_err(|error| match error {
        MintError::Signing => AdminError::internal(error.to_string()),
        MintError::Revoked { .. } => precondition(&error),
        _ => AdminError::invalid_argument(error.to_string()),
    })?;
    Ok(json!({
        "token": minted.token,
        "jti": minted.token_id,
        "expiresAt": minted.expires_at,
        "role": role.as_str(),
    }))
}

/// `{jti}` or `{principal}` to `{revoked: true}`.
fn revoke_access(
    shared: &Shared,
    admin: &str,
    fields: &Map<String, Value>,
) -> Result<Value, AdminError> {
    only(fields, &["jti", "principal"])?;
    let what = match (text(fields, "jti")?, text(fields, "principal")?) {
        (Some(jti), None) => Revoke::Token(jti),
        (None, Some(principal)) => Revoke::Principal(principal),
        _ => {
            return Err(AdminError::invalid_argument(
                "give exactly one of `jti` and `principal`",
            ));
        }
    };
    (shared.auth.revoke(admin, what)).map_err(|error| match error {
        RevokeError::Name(_) => AdminError::invalid_argument(error.to_string()),
        RevokeError::Full => precondition(&error),
        // Active in memory only: the admin has to know, so this is not a success.
        _ => AdminError::internal(error.to_string()),
    })?;
    Ok(json!({"revoked": true}))
}

/// The refusal of a call the current state does not allow.
fn precondition(error: &dyn std::fmt::Display) -> AdminError {
    AdminError::new(
        ErrorKind::FailedPrecondition,
        "KRISHIV_ADMIN_PRECONDITION_FAILED",
        "55000",
        format!(
            "The change was refused because the object is not in the state the request expects ({error})."
        ),
    )
    .with_parameter("reason", error.to_string())
}

/// Refuses a field that is not one of `known`: a misspelled `ttlSeconds` must not mint a longer token.
fn only(fields: &Map<String, Value>, known: &[&str]) -> Result<(), AdminError> {
    match fields.keys().find(|key| !known.contains(&key.as_str())) {
        None => Ok(()),
        Some(_) => Err(AdminError::invalid_argument(format!(
            "the body may hold only these fields: {}",
            known.join(", ")
        ))),
    }
}

fn text<'a>(fields: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, AdminError> {
    match fields.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(AdminError::invalid_argument(format!(
            "`{key}` must be a string"
        ))),
    }
}
