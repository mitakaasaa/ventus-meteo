//! What the HTTP providers do in the same way: the client, addresses and refusals of the server.

use std::time::Duration;

use reqwest::{Client, StatusCode, Url};

use crate::ProviderError;

pub(crate) fn client(user_agent: String, timeout: Duration) -> Result<Client, ProviderError> {
    let client = Client::builder().user_agent(user_agent).timeout(timeout);
    Ok(client.build()?)
}

/// An address with `/` at the end: otherwise `Url::join` would replace its last part.
pub(crate) fn base_url(url: &str) -> Result<Url, ProviderError> {
    let slash = if url.ends_with('/') { "" } else { "/" };
    Url::parse(&format!("{url}{slash}"))
        .map_err(|e| ProviderError::InvalidUrl(format!("{url}: {e}")))
}

pub(crate) fn join(base: &Url, path: &str) -> Result<Url, ProviderError> {
    base.join(path)
        .map_err(|e| ProviderError::InvalidUrl(format!("{path}: {e}")))
}

/// The body of a successful response; any other status is an error.
pub(crate) async fn get(client: &Client, url: Url) -> Result<Vec<u8>, ProviderError> {
    let response = client.get(url.clone()).send().await?;
    let status = response.status();
    if !status.is_success() {
        return Err(status_error(status, &url));
    }
    Ok(response.bytes().await?.to_vec())
}

pub(crate) fn status_error(status: StatusCode, url: &Url) -> ProviderError {
    ProviderError::Status {
        status: status.as_u16(),
        url: url.to_string(),
    }
}
