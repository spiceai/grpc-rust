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

//! A call made on a `Channel` whose connection has received GOAWAY and is still
//! draining an in-flight stream must go out on a new connection, not fail.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use integration_tests::pb::{test_stream_client, test_stream_server, InputStream, OutputStream};
use tokio::net::TcpListener;
use tokio_stream::StreamExt;
use tonic::transport::{server::TcpIncoming, Channel, Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

type Stream<T> = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = std::result::Result<T, Status>> + Send + 'static>,
>;

const TICK: Duration = Duration::from_millis(50);
const ITEMS: usize = 20;

/// Streams [`ITEMS`] messages, one every [`TICK`], and records the
/// `user-agent` of every call it receives.
#[derive(Clone, Default)]
struct Svc {
    user_agents: Arc<Mutex<Vec<String>>>,
}

#[tonic::async_trait]
impl test_stream_server::TestStream for Svc {
    type StreamCallStream = Stream<OutputStream>;

    async fn stream_call(
        &self,
        request: Request<InputStream>,
    ) -> Result<Response<Self::StreamCallStream>, Status> {
        let user_agent = request
            .metadata()
            .get("user-agent")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        self.user_agents.lock().unwrap().push(user_agent);
        let s = tokio_stream::iter(0..ITEMS).then(|_| async {
            tokio::time::sleep(TICK).await;
            Ok(OutputStream {})
        });
        Ok(Response::new(Box::pin(s) as Self::StreamCallStream))
    }
}

/// A server that sends GOAWAY once a connection is `age` old and lets in-flight
/// streams drain for up to `grace`.
async fn serve(svc: Svc, age: Duration, grace: Duration) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));

    let router = Server::builder()
        .max_connection_age(age)
        .max_connection_age_grace(grace)
        .add_service(test_stream_server::TestStreamServer::new(svc));
    tokio::spawn(async move { router.serve_with_incoming(incoming).await.unwrap() });

    format!("http://{addr}")
}

async fn start(channel: &Channel) -> Result<Streaming<OutputStream>, Status> {
    test_stream_client::TestStreamClient::new(channel.clone())
        .stream_call(Request::new(InputStream {}))
        .await
        .map(Response::into_inner)
}

async fn count(mut stream: Streaming<OutputStream>) -> Result<usize, Status> {
    let mut received = 0;
    while let Some(message) = stream.next().await {
        message?;
        received += 1;
    }
    Ok(received)
}

#[tokio::test]
async fn call_made_while_connection_drains_goes_out_on_a_new_connection() {
    let svc = Svc::default();
    let uri = serve(
        svc.clone(),
        Duration::from_millis(100),
        Duration::from_secs(10),
    )
    .await;
    let channel = Endpoint::from_shared(uri).unwrap().connect().await.unwrap();

    // ~1s of messages: keeps the first connection open, draining, well past the
    // GOAWAY the server sends at 100ms.
    let in_flight = start(&channel).await.expect("first call");

    // Past `max_connection_age`: the client has received GOAWAY on the only
    // connection it has.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = start(&channel)
        .await
        .expect("a call made while the connection drains must go out on a new connection");

    assert_eq!(count(second).await.expect("second call"), ITEMS);
    assert_eq!(count(in_flight).await.expect("in-flight call"), ITEMS);

    // The resent call carries the same user agent as the first, not a doubled one.
    let user_agents = svc.user_agents.lock().unwrap().clone();
    assert_eq!(user_agents.len(), 2, "{user_agents:?}");
    assert_eq!(user_agents[0], user_agents[1]);
}
