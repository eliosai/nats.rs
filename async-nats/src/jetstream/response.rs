// Copyright 2020-2022 The NATS Authors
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

//! A low level `JetStream` responses.

use serde::de::DeserializeOwned;
use serde::Deserialize;

/// A response returned from a request to jetstream.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum Response<T> {
    Err { error: super::errors::Error },
    Ok(T),
}

impl<T: DeserializeOwned> Response<T> {
    /// Deserializes a JetStream response in a single streaming pass when no `"error"` key
    /// appears in the payload, avoiding serde's untagged `Content` DOM buffering on happy paths.
    pub(crate) fn from_slice(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        if memchr::memmem::find(bytes, b"\"error\"").is_none() {
            serde_json::from_slice::<T>(bytes).map(Response::Ok)
        } else {
            serde_json::from_slice(bytes)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Response;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct Sample {
        note: String,
    }

    #[test]
    fn from_slice_handles_fast_path_errors_and_embedded_error_text() {
        let ok = Response::<Sample>::from_slice(br#"{"note":"clean"}"#).unwrap();
        assert!(matches!(ok, Response::Ok(Sample { note }) if note == "clean"));

        let embedded = Response::<Sample>::from_slice(br#"{"note":"error"}"#).unwrap();
        assert!(matches!(embedded, Response::Ok(Sample { note }) if note == "error"));

        let err = Response::<Sample>::from_slice(
            br#"{"error":{"code":404,"err_code":10037,"description":"no message found"}}"#,
        )
        .unwrap();
        assert!(matches!(err, Response::Err { error } if error.code() == 404));
    }
}
