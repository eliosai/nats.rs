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

//! Which connection events reach the event callback while subscriptions drop messages. A
//! scripted server floods subscriptions that hold one message each and are never read.

mod scripted;

mod events {
    use std::{
        collections::BTreeSet,
        time::{Duration, Instant},
    };

    use async_nats::{Client, Event, Subscriber};
    use tokio::{
        sync::{mpsc, watch},
        time::timeout,
    };

    use super::scripted::{accepted, options, server, Op, Peer, HELD, WAIT};

    const SUBSCRIPTIONS: u64 = 200;
    const LAME_DUCK: &str = "INFO {\"server_id\":\"FAKE\",\"server_name\":\"fake\",\"version\":\"2.14.0\",\"proto\":1,\"headers\":true,\"max_payload\":1048576,\"ldm\":true}\r\n";

    /// Connects with one-message subscriptions and a callback that holds each slow consumer
    /// report until `released` turns true, or for a millisecond once it has.
    async fn connect_holding(
        url: &str,
        released: watch::Receiver<bool>,
    ) -> (Client, mpsc::UnboundedReceiver<Event>) {
        let (events, heard) = mpsc::unbounded_channel();
        let client = options()
            .subscription_capacity(1)
            .event_callback(move |event| {
                let (events, mut released) = (events.clone(), released.clone());
                async move {
                    if matches!(event, Event::SlowConsumer(_)) {
                        let _ = released.wait_for(|released| *released).await;
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    let _ = events.send(event);
                }
            })
            .connect(url)
            .await
            .unwrap();
        (client, heard)
    }

    /// Subscribes on `flood.1` to `flood.{count}` and reads each SUB, keeping every subscriber unread.
    async fn subscribe(client: &Client, peer: &mut Peer, count: u64) -> Vec<Subscriber> {
        let mut subscribers = Vec::new();
        for sid in 1..=count {
            subscribers.push(client.subscribe(format!("flood.{sid}")).await.unwrap());
        }
        for sid in 1..=count {
            let read = timeout(WAIT, peer.op()).await.unwrap();
            assert_eq!(read, Some(Op::Sub(sid.to_string())));
        }
        subscribers
    }

    /// Sends `messages` messages to each of the first `count` subscriptions in one write.
    async fn flood(peer: &mut Peer, count: u64, messages: usize) {
        let mut text = String::new();
        for sid in 1..=count {
            for _ in 0..messages {
                text.push_str(&format!("MSG flood.{sid} {sid} 1\r\nx\r\n"));
            }
        }
        peer.send(&text).await;
    }

    /// The next slow consumer report within the wait.
    async fn next_report(heard: &mut mpsc::UnboundedReceiver<Event>) -> Option<u64> {
        loop {
            match timeout(WAIT, heard.recv()).await {
                Ok(Some(Event::SlowConsumer(sid))) => return Some(sid),
                Ok(Some(_)) => {}
                _ => return None,
            }
        }
    }

    #[tokio::test]
    async fn connection_events_pass_a_held_callback_behind_slow_consumer_reports() {
        let (url, mut peers) = server().await;
        let (release, released) = watch::channel(false);
        let (client, mut heard) = connect_holding(&url, released).await;
        let mut peer = accepted(&mut peers).await;
        let _subscribers = subscribe(&client, &mut peer, SUBSCRIPTIONS).await;

        flood(&mut peer, SUBSCRIPTIONS, 2).await;
        tokio::time::sleep(HELD).await;
        peer.send(LAME_DUCK).await;
        drop(peer);
        let _peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
        release.send_replace(true);
        let mut connection = Vec::new();
        while connection.len() < 4 {
            match timeout(WAIT, heard.recv()).await {
                Ok(Some(Event::SlowConsumer(_))) => {}
                Ok(Some(event)) => connection.push(event),
                _ => break,
            }
        }

        let expected = [
            Event::Connected,
            Event::LameDuckMode,
            Event::Disconnected,
            Event::Connected,
        ];
        assert_eq!(connection, expected);
    }

    #[tokio::test]
    async fn every_subscription_that_drops_messages_is_reported() {
        let (url, mut peers) = server().await;
        let (client, mut heard) = connect_holding(&url, watch::channel(true).1).await;
        let mut peer = accepted(&mut peers).await;
        let _subscribers = subscribe(&client, &mut peer, SUBSCRIPTIONS).await;

        let (mut reported, started) = (BTreeSet::new(), Instant::now());
        while reported.len() < SUBSCRIPTIONS as usize && started.elapsed() < WAIT {
            flood(&mut peer, SUBSCRIPTIONS, 2).await;
            while let Ok(Some(event)) = timeout(Duration::from_millis(10), heard.recv()).await {
                if let Event::SlowConsumer(sid) = event {
                    reported.insert(sid);
                }
            }
        }

        assert_eq!(reported, (1..=SUBSCRIPTIONS).collect());
    }

    #[tokio::test]
    async fn a_subscription_that_drops_again_after_its_report_is_reported_again() {
        let (url, mut peers) = server().await;
        let (client, mut heard) = connect_holding(&url, watch::channel(true).1).await;
        let mut peer = accepted(&mut peers).await;
        let _subscribers = subscribe(&client, &mut peer, 1).await;

        flood(&mut peer, 1, 2).await;
        let first = next_report(&mut heard).await;
        flood(&mut peer, 1, 2).await;
        let second = next_report(&mut heard).await;

        assert_eq!((first, second), (Some(1), Some(1)));
    }

    #[tokio::test]
    async fn a_burst_of_drops_on_one_subscription_is_reported_once() {
        let (url, mut peers) = server().await;
        let (client, mut heard) = connect_holding(&url, watch::channel(true).1).await;
        let mut peer = accepted(&mut peers).await;
        let _subscribers = subscribe(&client, &mut peer, 1).await;

        flood(&mut peer, 1, 100).await;
        let mut reports = Vec::new();
        while let Ok(Some(event)) = timeout(HELD, heard.recv()).await {
            reports.push(event);
        }

        assert_eq!(reports, [Event::Connected, Event::SlowConsumer(1)]);
    }
}
