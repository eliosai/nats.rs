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

    use super::scripted::{server, Op, WAIT};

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
