// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! When `Client::drain` and `Subscriber::drain` finish. A scripted server decides when it
//! reads and when it answers each PING, so a test can hold a drain at any step.

mod scripted;

mod drain {
    use async_nats::{Client, ConnectOptions, Event};
    use bytes::Bytes;
    use futures_util::StreamExt;
    use tokio::time::timeout;

    use super::scripted::{
        accepted, connect, connect_reporting, keepalive, options, server, Op, HELD, WAIT,
    };

    #[tokio::test]
    async fn drain_returns_after_the_server_reads_every_queued_publish() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let payload = Bytes::from(vec![b'x'; 64 * 1024]);
        for _ in 0..512 {
            client.publish("bulk", payload.clone()).await.unwrap();
        }
        let drain = tokio::spawn(async move { client.drain().await });

        let read = peer.until_ping().await;
        let held = drain.is_finished();
        peer.send("PONG\r\n").await;

        assert_eq!((read.len(), held), (512, false));
        assert!(read.iter().all(|op| *op == Op::Pub(64 * 1024)));
        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
        assert!(peer.closed().await);
    }

    #[tokio::test]
    async fn an_earlier_keepalive_pong_leaves_the_drain_waiting() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = keepalive(&mut peers).await;
        let drain = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        peer.send("PONG\r\n").await;
        tokio::time::sleep(HELD).await;
        let held = drain.is_finished();
        peer.send("PONG\r\n").await;

        assert!(!held, "the keepalive PONG finished the drain");
        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_message_sent_before_the_drain_pong_reaches_the_subscriber() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let mut subscriber = client.subscribe("events").await.unwrap();
        client.flush().await.unwrap();
        let drain = tokio::spawn(async move { client.drain().await });

        let read = peer.until_ping().await;
        peer.send("PING\r\n").await;
        tokio::time::sleep(HELD).await;
        peer.send("MSG events 1 4\r\nlast\r\nPONG\r\n").await;

        assert_eq!(read, [Op::Sub("1".into()), Op::Unsub("1".into())]);
        let heard = timeout(WAIT, subscriber.next()).await.unwrap();
        assert_eq!(heard.map(|message| message.payload), Some("last".into()));
        assert!(timeout(WAIT, subscriber.next()).await.unwrap().is_none());
        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_subscriber_drain_waits_for_its_own_pong() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = keepalive(&mut peers).await;
        let mut subscriber = client.subscribe("events").await.unwrap();
        subscriber.drain().await.unwrap();

        let read = peer.until_ping().await;
        peer.send("PONG\r\n").await;
        tokio::time::sleep(HELD).await;
        peer.send("MSG events 1 4\r\nlate\r\nPONG\r\n").await;

        assert_eq!(read, [Op::Sub("1".into()), Op::Unsub("1".into())]);
        let heard = timeout(WAIT, subscriber.next()).await.unwrap();
        assert_eq!(heard.map(|message| message.payload), Some("late".into()));
        assert!(timeout(WAIT, subscriber.next()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_connection_lost_mid_drain_fails_the_drain_without_reconnecting() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let drain = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        drop(peer);

        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_err());
        assert!(
            timeout(HELD, peers.recv()).await.is_err(),
            "the client reconnected"
        );
    }

    #[tokio::test]
    async fn a_subscription_draining_when_the_connection_drops_ends_without_resubscribing() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let mut subscriber = client.subscribe("events").await.unwrap();
        subscriber.drain().await.unwrap();

        let read = peer.until_ping().await;
        drop(peer);
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();

        assert_eq!(read, [Op::Sub("1".into()), Op::Unsub("1".into())]);
        assert!(timeout(WAIT, subscriber.next()).await.unwrap().is_none());
        assert!(
            timeout(HELD, peer.op()).await.is_err(),
            "the client subscribed again"
        );
    }

    #[tokio::test]
    async fn a_drain_after_a_reconnect_over_an_unanswered_ping_ends_on_its_own_pong() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        drop(keepalive(&mut peers).await);
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
        let drain = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        peer.send("PONG\r\n").await;

        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_connection_lost_mid_drain_reports_the_client_closed() {
        let (url, mut peers) = server().await;
        let (client, mut events) = connect_reporting(options(), &url).await;
        let mut peer = accepted(&mut peers).await;
        let drain = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        drop(peer);
        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_err());
        let mut heard = Vec::new();
        while let Ok(Some(event)) = timeout(HELD, events.recv()).await {
            heard.push(event);
        }

        assert_eq!(heard, [Event::Connected, Event::Draining, Event::Closed]);
    }

    #[tokio::test]
    async fn a_drain_after_a_reconnect_over_an_answered_ping_waits_for_its_own_pong() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        drop(accepted(&mut peers).await);
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
        let drain = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        tokio::time::sleep(HELD).await;
        let held = drain.is_finished();
        peer.send("PONG\r\n").await;

        assert!(!held, "a PONG of the dropped connection finished the drain");
        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_publish_after_the_drain_began_never_reaches_the_server() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let drain = tokio::spawn({
            let client = client.clone();
            async move { client.drain().await }
        });

        assert_eq!(peer.until_ping().await, []);
        client.publish("late", "dropped".into()).await.unwrap();
        tokio::time::sleep(HELD).await;
        peer.send("PONG\r\n").await;
        let mut after = Vec::new();
        while let Some(op) = timeout(WAIT, peer.op()).await.unwrap() {
            after.push(op);
        }

        assert_eq!(after, []);
        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn two_drains_at_once_both_end_on_the_one_drain_pong() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let first = tokio::spawn({
            let client = client.clone();
            async move { client.drain().await }
        });
        let second = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        peer.send("PONG\r\n").await;

        assert!(timeout(WAIT, first).await.unwrap().unwrap().is_ok());
        assert!(timeout(WAIT, second).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_server_closing_right_after_the_drain_pong_leaves_the_drain_done() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let drain = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        peer.send("PONG\r\n").await;
        drop(peer);

        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_reconnect_requested_mid_drain_leaves_the_drain_on_its_pong() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let drain = tokio::spawn({
            let client = client.clone();
            async move { client.drain().await }
        });

        assert_eq!(peer.until_ping().await, []);
        client.force_reconnect().await.unwrap();
        assert!(
            timeout(HELD, peers.recv()).await.is_err(),
            "the client reconnected"
        );
        peer.send("PONG\r\n").await;

        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_reconnect_requested_just_before_the_drain_yields_to_it() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let both =
            tokio::spawn(async move { tokio::join!(client.force_reconnect(), client.drain()) });

        assert_eq!(peer.until_ping().await, []);
        peer.send("PONG\r\n").await;

        let (reconnect, drain) = timeout(WAIT, both).await.unwrap().unwrap();
        assert_eq!((reconnect.is_ok(), drain.is_ok()), (true, true));
    }

    #[tokio::test]
    async fn a_connection_lost_before_the_drain_ran_fails_the_drain() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        drop(accepted(&mut peers).await);

        assert!(timeout(WAIT, client.drain()).await.unwrap().is_err());
    }

    /// Connects with `options`, then loses the connection and the one reconnect the server
    /// accepts after it stops handing peers over, leaving the client disconnected.
    async fn stranded(options: ConnectOptions) -> Client {
        let (url, mut peers) = server().await;
        let (client, mut events) = connect_reporting(options, &url).await;
        drop(timeout(WAIT, peers.recv()).await.unwrap());
        drop(peers);
        let mut disconnects = 0;
        while disconnects < 2 {
            let event = timeout(WAIT, events.recv()).await.unwrap().unwrap();
            disconnects += usize::from(event == Event::Disconnected);
        }
        client
    }

    #[tokio::test]
    async fn a_drain_while_the_client_is_disconnected_fails_at_once() {
        let client = stranded(options()).await;

        assert!(timeout(HELD, client.drain()).await.unwrap().is_err());
    }

    #[tokio::test]
    async fn a_drain_while_the_client_is_disconnected_fails_at_once_behind_a_full_queue() {
        let client = stranded(options().client_capacity(4)).await;
        for _ in 0..4 {
            client.publish("queued", "waiting".into()).await.unwrap();
        }

        assert!(timeout(HELD, client.drain()).await.unwrap().is_err());
    }
}
