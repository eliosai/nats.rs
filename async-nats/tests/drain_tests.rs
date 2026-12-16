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
    use std::time::Duration;

    use async_nats::{ConnectOptions, Event};
    use bytes::Bytes;
    use futures_util::StreamExt;
    use tokio::time::timeout;

    use super::scripted::{accepted, connect, connect_reporting, server, Op, HELD, WAIT};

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
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
        assert_eq!(
            peer.until_ping().await,
            [],
            "the keepalive PING comes first"
        );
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
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
        assert_eq!(
            peer.until_ping().await,
            [],
            "the keepalive PING comes first"
        );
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
    async fn publishes_taken_with_the_drain_all_reach_the_server() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = accepted(&mut peers).await;
        let payload = Bytes::from(vec![b'x'; 1000 * 1024]);
        let closing = tokio::spawn(async move {
            let publishes = async {
                for _ in 0..15 {
                    client.publish("late", payload.clone()).await.unwrap();
                }
            };
            tokio::join!(client.drain(), publishes).0
        });

        let read = peer.until_ping().await;
        peer.send("PONG\r\n").await;
        tokio::time::sleep(HELD).await;
        let mut after = 0;
        while let Some(op) = timeout(WAIT, peer.op()).await.unwrap() {
            assert_eq!(op, Op::Pub(1000 * 1024));
            after += 1;
        }

        assert_eq!((read, after), (vec![], 15));
        assert!(timeout(WAIT, closing).await.unwrap().unwrap().is_ok());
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
    async fn a_drain_after_a_reconnect_ends_on_its_own_pong() {
        let (url, mut peers) = server().await;
        let client = connect(&url).await;
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
        assert_eq!(
            peer.until_ping().await,
            [],
            "the keepalive PING comes first"
        );
        drop(peer);
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
        let drain = tokio::spawn(async move { client.drain().await });

        assert_eq!(peer.until_ping().await, []);
        peer.send("PONG\r\n").await;

        assert!(timeout(WAIT, drain).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_connection_lost_mid_drain_reports_the_client_closed() {
        let (url, mut peers) = server().await;
        let (client, mut events) = connect_reporting(&url).await;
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
    async fn a_drain_after_a_reconnect_waits_for_its_own_pong() {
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
    async fn a_client_disconnects_at_its_third_unanswered_ping() {
        let (url, mut peers) = server().await;
        let _client = ConnectOptions::new()
            .ping_interval(Duration::from_millis(50))
            .connect(&url)
            .await
            .unwrap();
        let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();

        let mut pings = 0;
        while let Some(op) = timeout(WAIT, peer.op()).await.unwrap() {
            assert_eq!(op, Op::Ping);
            pings += 1;
        }

        assert_eq!(pings, 2);
    }
}
