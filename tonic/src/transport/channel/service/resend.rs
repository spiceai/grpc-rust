/*
 *
 * Copyright 2026 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

//! Requests a connection gave back without sending.
//!
//! A connection that has received GOAWAY stops taking new streams. A request
//! that reaches it in that window is handed back by hyper unsent, so nothing of
//! it reached the server and it is safe to send again on a new connection.

use crate::body::Body;
use http::Request;
use std::{error::Error, fmt, sync::Mutex};

/// The error a connection fails a request with when it gave the request back
/// without writing any of it.
///
/// It carries the request so the channel can send it again, and the
/// connection's error to report if it does not.
pub(crate) struct RequestNotSent {
    // `Request<Body>` is not `Sync`, which an error must be.
    request: Mutex<Option<Request<Body>>>,
    source: crate::BoxError,
}

impl RequestNotSent {
    pub(crate) fn new(request: Request<Body>, source: impl Into<crate::BoxError>) -> Self {
        Self {
            request: Mutex::new(Some(request)),
            source: source.into(),
        }
    }

    /// Recovers the unsent request from `error`, or returns `error` unchanged
    /// when it is not a [`RequestNotSent`].
    pub(crate) fn recover(error: crate::BoxError) -> Result<Request<Body>, crate::BoxError> {
        let not_sent = error.downcast::<Self>()?;
        let request = not_sent
            .request
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        request.ok_or(not_sent.source)
    }

    /// The error to report for a request that is not sent again: the
    /// connection's own error, rather than this wrapper.
    pub(crate) fn into_reported(error: crate::BoxError) -> crate::BoxError {
        match error.downcast::<Self>() {
            Ok(not_sent) => not_sent.source,
            Err(error) => error,
        }
    }
}

impl fmt::Debug for RequestNotSent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestNotSent")
            .field("source", &self.source)
            .finish()
    }
}

impl fmt::Display for RequestNotSent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "request was not sent: {}", self.source)
    }
}

impl Error for RequestNotSent {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.source)
    }
}

/// Marks a request the channel is sending a second time, so layers that already
/// changed it on the first attempt do not change it again.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Resent;

#[cfg(test)]
mod tests {
    use super::*;

    fn not_sent() -> crate::BoxError {
        let request = Request::builder()
            .uri("/svc/Method")
            .body(Body::empty())
            .unwrap();
        Box::new(RequestNotSent::new(request, "connection closed"))
    }

    #[test]
    fn recovers_the_request() {
        let request = RequestNotSent::recover(not_sent()).expect("request");
        assert_eq!(request.uri(), "/svc/Method");
    }

    #[test]
    fn leaves_other_errors_alone() {
        let error = RequestNotSent::recover("boom".into()).expect_err("not a RequestNotSent");
        assert_eq!(error.to_string(), "boom");
    }

    #[test]
    fn reports_the_connection_error() {
        assert_eq!(
            RequestNotSent::into_reported(not_sent()).to_string(),
            "connection closed"
        );
        assert_eq!(
            RequestNotSent::into_reported("boom".into()).to_string(),
            "boom"
        );
    }
}
