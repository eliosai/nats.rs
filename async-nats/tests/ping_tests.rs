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

//! When a client gives up on a server that stopped answering its keepalive PINGs.

mod scripted;

mod ping {
    use std::time::Duration;

    use async_nats::ConnectOptions;
    use tokio::time::timeout;

    use super::scripted::{accepted, server, Op, WAIT};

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

    #[tokio::test]
    async fn unanswered_drain_pings_leave_the_keepalive_running() {
        let (url, mut peers) = server().await;
        let client = ConnectOptions::new()
            .ping_interval(Duration::from_millis(300))
            .connect(&url)
            .await
            .unwrap();
        let mut peer = accepted(&mut peers).await;
        let mut first = client.subscribe("first").await.unwrap();
        let mut second = client.subscribe("second").await.unwrap();
        first.drain().await.unwrap();
        second.drain().await.unwrap();

        assert_eq!(
            peer.until_ping().await,
            [
                Op::Sub("1".into()),
                Op::Sub("2".into()),
                Op::Unsub("1".into())
            ]
        );
        assert_eq!(peer.until_ping().await, [Op::Unsub("2".into())]);
        assert_eq!(timeout(WAIT, peer.op()).await.unwrap(), Some(Op::Ping));
    }

    #[tokio::test]
    async fn pong_does_not_double_the_ping_interval() {
        let interval = Duration::from_millis(80);
        let (url, mut peers) = server().await;
        let _client = ConnectOptions::new()
            .ping_interval(interval)
            .connect(&url)
            .await
            .unwrap();
        let mut peer = accepted(&mut peers).await;

        // After answering the initial keepalive PING with PONG, the next PING must arrive
        // at ~1 * interval (not 2 * interval), and silence must disconnect within ~3 * interval.
        let start = tokio::time::Instant::now();
        assert_eq!(
            timeout(Duration::from_millis(140), peer.op())
                .await
                .expect("second keepalive PING arrived after 1 * ping_interval"),
            Some(Op::Ping)
        );
        let mut pings = 1;
        while let Some(op) = timeout(Duration::from_millis(300), peer.op())
            .await
            .expect("client disconnected after unanswered pings")
        {
            assert_eq!(op, Op::Ping);
            pings += 1;
        }
        assert_eq!(pings, 2);
        assert!(
            start.elapsed() < interval * 4,
            "disconnect took {:?}, expected ~3 * {:?}",
            start.elapsed(),
            interval
        );
    }
}
