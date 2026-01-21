use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use warp::http::StatusCode;
use crate::models::{ApiInstruction, StartGist};

#[macro_export]
macro_rules! api_type_enum {
    ($($variant:ident => $name:literal),* $(,)?) => {
        #[derive(Debug, Clone)]
        pub enum ApiType {
            $($variant),*
        }

        impl std::str::FromStr for ApiType {
            type Err = String;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s {
                    $($name => Ok(ApiType::$variant),)*
                    _ => Err(format!("Unknown API type: {}", s)),
                }
            }
        }

        impl std::fmt::Display for ApiType {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    $(ApiType::$variant => write!(f, "{}", $name),)*
                }
            }
        }
    };
}
api_type_enum! {
    EnterGist => "enterGist",
    FetchUndeliveredPersonalMessages => "fetchUndeliveredPersonalMessages",
    ReceiveMessageAck => "receiveMessageAck",
    JoinRequest => "joinRequest",
}
#[derive(Deserialize, Serialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct GenericJson {
    pub r#type: String,
    pub user_id: i64,
    pub payload: Value,
}
pub const fn base_url() -> &'static str {
    if cfg!(debug_assertions) {
        "http://127.0.0.1:3030"
    } else {
        "https://websocket.kliquesocial.com"
    }
}
#[derive(Debug)]
pub enum EndpointError {
    HttpError(reqwest::Error),
    JsonError(reqwest::Error),
}

/// Trait for sending and receiving data via a websocket-like endpoint.
///
/// The trait is generic over the JSON types used for requests and responses.
#[async_trait]
pub trait WsEndpoint {
    /// This refers to the type of Json that the websocket server expects in the body 
    /// of the http request itself, usually in the form of a struct
    type Request: Serialize + Send + Sync;

    /// Return the URL for the endpoint.
    fn endpoint_url(&self) -> String;
    /// Sends a request to the endpoint and returns the HTTP status and parsed response.
    async fn send_and_receive(
        &self,
        client: &Client,
        request: Self::Request,
    ) -> Result<(StatusCode, Value), EndpointError> {
        let url = self.endpoint_url();
        let response = client
            .post(&url)
            .json(&request)
            .send()
            .await
            .map_err(EndpointError::HttpError)?;
        let status = response.status().as_u16();
        let parsed = response
            .json::<Value>()
            .await
            .map_err(EndpointError::JsonError)?;
        Ok((StatusCode::try_from(status).unwrap(), parsed))
    }
}
pub struct StartGistWs{}
impl WsEndpoint for StartGistWs {
    type Request = ApiInstruction<StartGist>;
    fn endpoint_url(&self) -> String {
        format!("{}/api_mews_endpoint", base_url())
    }
}
pub struct Generic {}
impl WsEndpoint for Generic {
    type Request = GenericJson;
    fn endpoint_url(&self) -> String {
        format!("{}/generic", base_url())
    }
}