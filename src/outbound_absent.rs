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
    pub fn build(self) -> Result<Self, Error> {
        Ok(self)
    }
    pub fn post(&self, _url: &str) -> Request {
        Request
    }
}

pub struct Request;

impl Request {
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

pub struct Status(Infallible);

impl Response {
    pub fn status(&self) -> Status {
        match self.0 {}
    }
    pub async fn text(self) -> Result<String, Error> {
        match self.0 {}
    }
    pub async fn json<T: serde::de::DeserializeOwned>(self) -> Result<T, Error> {
        match self.0 {}
    }
}

impl Status {
    pub fn is_success(&self) -> bool {
        match self.0 {}
    }
}

impl std::fmt::Display for Status {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {}
    }
}
