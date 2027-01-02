//! Stands in for `reqwest` in a build without the `server` feature, which has
//! no network side (HW-14, #1692).
//!
//! It has the calls the LLM and embedding clients make, so those are written
//! once. A request is never sent: `send` fails with the reason, and the client
//! reports it as it would report an unreachable provider.

use std::convert::Infallible;
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
#[error("this build cannot call out to the network: it was compiled without the `server` feature")]
pub struct Error;

impl Error {
    pub fn without_url(self) -> Self {
        self
    }
    pub fn is_timeout(&self) -> bool {
        false
    }
    pub fn is_connect(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone)]
pub struct Client;

impl Client {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Client
    }
    pub fn builder() -> Self {
        Client
    }
    pub fn timeout(self, _: Duration) -> Self {
        self
    }
    pub fn connect_timeout(self, _: Duration) -> Self {
        self
    }
    pub fn build(self) -> Result<Self, Error> {
        Ok(self)
    }
    pub fn post(&self, _url: &str) -> RequestBuilder {
        RequestBuilder
    }
}

pub struct RequestBuilder;

impl RequestBuilder {
    pub fn header(self, _name: &str, _value: impl AsRef<str>) -> Self {
        self
    }
    pub fn json<T: serde::Serialize + ?Sized>(self, _body: &T) -> Self {
        self
    }
    pub async fn send(self) -> Result<Response, Error> {
        Err(Error)
    }
}

/// Has no values, because no request is ever answered.
pub struct Response(Infallible);

#[derive(Debug, Clone, Copy)]
pub struct StatusCode(Infallible);

impl Response {
    pub fn status(&self) -> StatusCode {
        match self.0 {}
    }
    pub async fn text(self) -> Result<String, Error> {
        match self.0 {}
    }
    pub async fn bytes(self) -> Result<Vec<u8>, Error> {
        match self.0 {}
    }
    pub async fn json<T: serde::de::DeserializeOwned>(self) -> Result<T, Error> {
        match self.0 {}
    }
}

impl StatusCode {
    pub fn is_server_error(&self) -> bool {
        match self.0 {}
    }
    pub fn is_success(&self) -> bool {
        match self.0 {}
    }
}

impl std::fmt::Display for StatusCode {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {}
    }
}
