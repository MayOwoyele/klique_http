use futures::StreamExt;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fs;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

use crate::log_file::log_to_file;
use crate::may_print;
use crate::mysql_repo::MysqlRepo;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NotificationPayload {
    AndroidDataOnly {
        title: String,
        body: String,
        destination: String,
        enemy_id: Option<String>,
        enemy_name: Option<String>,
        gist_id: Option<String>,
        priority: Option<String>,
    },
    AndroidDataWithNotification {
        title: String,
        body: String,
        destination: String,
        enemy_id: Option<String>,
        enemy_name: Option<String>,
        gist_id: Option<String>,
    },
    GroupedIOS {
        title: String,
        body: String,
        ios_group: String,
        destination: String,
        enemy_id: Option<String>,
        enemy_name: Option<String>,
        gist_id: Option<String>,
    },
    UngroupedIOS {
        title: String,
        body: String,
        destination: String,
        enemy_id: Option<String>,
        enemy_name: Option<String>,
        gist_id: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub enum MessageType {
    Text {
        enemy_id: String,
    },
    GistComment {
        gist_id: String,
        comment_id: String,
    },
    GistCommentReply {
        reply_id: String,
        gist_id: String,
        comment_id: String,
    },
    _DoingsType,
    GistMessage {
        gist_id: String,
    },
    Shots {
        enemy_id: String,
        enemy_name: String,
    },
    DoingsComment,
    DoingsCommentReply,
    Clique,
    CliqueJoinRequest {
        from_user_id: String,
        from_user_name: String,
    },
}

impl MessageType {
    pub fn get_title(&self, custom_title: Option<&str>) -> String {
        match self {
            MessageType::Text { .. } => match custom_title {
                Some(n) => n.to_owned(),
                None => "New text".to_owned(),
            },
            MessageType::GistComment { .. } => "New gist comment".to_owned(),
            MessageType::DoingsComment => "Doings comment update".to_owned(),
            MessageType::Shots { .. } => "You have new shots".to_owned(),
            MessageType::_DoingsType => "Doings update".to_owned(),
            MessageType::DoingsCommentReply => "A reply to your post".to_owned(),
            MessageType::GistMessage { .. } => match custom_title {
                Some(n) => n.to_owned(),
                None => "New message in gist".to_owned(),
            },
            MessageType::GistCommentReply { .. } => "Gist comment reply to you".to_owned(),
            MessageType::Clique => "in Clique".to_owned(),
            MessageType::CliqueJoinRequest { .. } => "Someone wants to join your Clique".into()
        }
    }

    pub fn get_group_type(&self) -> NotificationGroups {
        match self {
            MessageType::Text { .. } => NotificationGroups::Grouped,
            MessageType::GistComment { .. } => NotificationGroups::Grouped,
            MessageType::_DoingsType => NotificationGroups::Grouped,
            MessageType::GistMessage { .. } => NotificationGroups::Grouped,
            MessageType::GistCommentReply { .. } => NotificationGroups::Grouped,
            MessageType::Shots { .. } => NotificationGroups::Grouped,
            MessageType::DoingsComment => NotificationGroups::Grouped,
            MessageType::DoingsCommentReply => NotificationGroups::Grouped,
            MessageType::Clique => NotificationGroups::Ungrouped,
            MessageType::CliqueJoinRequest { .. } => NotificationGroups::Ungrouped,
        }
    }
}

#[derive(Debug, Clone)]
pub enum NotificationGroups {
    Grouped,
    Ungrouped,
}

impl NotificationGroups {
    pub fn generate_payload(
        &self,
        platform: Platform,
        body: &str,
        message_type: MessageType,
        name: Option<&str>,
    ) -> NotificationPayload {
        let title = message_type.get_title(name);
        let title_for_ios = message_type.get_title(None);
        let (destination, enemy_id_opt, enemy_name_opt, gist_id_opt) = match message_type.clone() {
            MessageType::Shots {
                enemy_id,
                enemy_name,
            } => ("shot".to_owned(), Some(enemy_id), Some(enemy_name), None),
            MessageType::GistComment { ref gist_id, .. }
            | MessageType::GistCommentReply { ref gist_id, .. }
            | MessageType::GistMessage { ref gist_id } => {
                ("gist".to_owned(), None, None, Some(gist_id.clone()))
            }
            MessageType::Text { enemy_id } => ("pChat".to_owned(), Some(enemy_id), None, None),
            MessageType::CliqueJoinRequest {from_user_id, from_user_name} => ("clique".to_string(), Some(from_user_id), Some(from_user_name), None),
            _ => ("home".to_owned(), None, None, None),
        };

        match (self, platform) {
            (NotificationGroups::Grouped, Platform::Android) => {
                let priority = match message_type {
                    MessageType::Text { .. } => Some("high".to_owned()),
                    _ => None,
                };
                NotificationPayload::AndroidDataOnly {
                    title,
                    body: body.to_owned(),
                    destination,
                    enemy_id: enemy_id_opt,
                    enemy_name: enemy_name_opt,
                    gist_id: gist_id_opt,
                    priority,
                }
            }
            // For ungrouped Android notifications, send only the notification part (no data).
            (NotificationGroups::Ungrouped, Platform::Android) => {
                NotificationPayload::AndroidDataWithNotification {
                    title,
                    body: body.to_owned(),
                    destination,
                    enemy_id: enemy_id_opt,
                    enemy_name: enemy_name_opt,
                    gist_id: gist_id_opt,
                }
            }
            (NotificationGroups::Grouped, Platform::IOS) => NotificationPayload::GroupedIOS {
                title,
                body: body.to_owned(),
                ios_group: title_for_ios,
                destination,
                enemy_id: enemy_id_opt,
                enemy_name: enemy_name_opt,
                gist_id: gist_id_opt,
            },
            (NotificationGroups::Ungrouped, Platform::IOS) => NotificationPayload::UngroupedIOS {
                title,
                body: body.to_owned(),
                destination,
                enemy_id: enemy_id_opt,
                enemy_name: enemy_name_opt,
                gist_id: gist_id_opt,
            },
        }
    }
}

#[derive(Clone)]
pub enum Platform {
    Android,
    IOS,
}

impl Platform {
    pub fn return_platform(s: &str) -> Self {
        match s {
            "iOS" => Platform::IOS,
            "Android" => Platform::Android,
            _ => Platform::IOS,
        }
    }
}

#[derive(Deserialize, Clone)]
struct ServiceAccount {
    private_key: String,
    client_email: String,
    token_uri: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
}

#[async_trait::async_trait]
pub trait NotificationRepository: Send + Sync {
    async fn send_to_android(
        &mut self,
        device_token: &str,
        payload: &NotificationPayload,
    ) -> Result<(), String>;
    async fn send_to_ios(
        &mut self,
        device_token: &str,
        payload: &NotificationPayload,
    ) -> Result<(), String>;
}

#[derive(Clone)]
pub struct FcmApnsNotificationRepo {
    cached_fcm_token: Option<(String, usize)>,
    fcm_client: Client,
    fcm_service_account: ServiceAccount,
    apns_key_id: String,
    apns_team_id: String,
    apns_private_key: String,
    apns_topic: String,
    cached_apns_token: Option<(String, usize)>,
    apns_client: Client,
}

impl FcmApnsNotificationRepo {
    const TOKEN_LIFETIME: usize = 3600;
    pub fn new() -> Self {
        let apns_private_key = fs::read_to_string(
            std::env::var("APPLE_P8").expect("Failed to get path to apple file"),
        )
            .expect("Failed to read the .p8 file");
        let fcm_service_account = Self::load_service_account_from_file(
            &std::env::var("FCM_SERVICES_JSON").expect("Failed to provide fcm services.json"),
        )
            .expect("Failed to load Android service account file");
        Self {
            cached_fcm_token: None,
            fcm_client: Client::new(),
            fcm_service_account,
            apns_key_id: "48MG2YLHBW".to_owned(),
            apns_team_id: "947V7FQ82R".to_owned(),
            apns_private_key,
            apns_topic: "com.beckley.kliqueKlique".to_owned(),
            cached_apns_token: None,
            apns_client: Client::builder()
                .http2_prior_knowledge()
                .build()
                .expect("Failed to build APNs client"),
        }
    }

    fn load_service_account_from_file(path: &str) -> Result<ServiceAccount, String> {
        let file_content = fs::read_to_string(path)
            .map_err(|_| format!("Missing or unreadable service account file at {}", path))?;
        serde_json::from_str(&file_content)
            .map_err(|_| "Invalid JSON structure in service account file".to_string())
    }

    fn create_android_jwt(service_account: &ServiceAccount) -> Result<String, String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_secs() as usize;
        let claims = serde_json::json!({
            "iss": service_account.client_email,
            "scope": "https://www.googleapis.com/auth/firebase.messaging",
            "aud": service_account.token_uri,
            "exp": now + Self::TOKEN_LIFETIME,
            "iat": now
        });
        let header = Header::new(Algorithm::RS256);
        let encoding_key = EncodingKey::from_rsa_pem(service_account.private_key.as_bytes())
            .map_err(|e| e.to_string())?;
        encode(&header, &claims, &encoding_key).map_err(|e| e.to_string())
    }

    async fn get_android_access_token(&mut self) -> Result<String, String> {
        if let Some((token, _)) = &self.cached_fcm_token {
            return Ok(token.clone());
        }
        let jwt = Self::create_android_jwt(&self.fcm_service_account)?;
        let response = self
            .fcm_client
            .post(&self.fcm_service_account.token_uri)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", &jwt),
            ])
            .send()
            .await
            .map_err(|e| e.to_string())?;

        if !response.status().is_success() {
            return Err(format!(
                "Failed to fetch FCM token: {}",
                response.text().await.unwrap_or_default()
            ));
        }

        let token_response: TokenResponse = response.json().await.map_err(|e| e.to_string())?;
        self.cached_fcm_token = Some((token_response.access_token.clone(), 0));
        Ok(token_response.access_token)
    }

    fn create_apple_jwt(&self) -> Result<String, String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_secs();
        let claims = json!({
            "iss": self.apns_team_id,
            "iat": now
        });
        let header = Header {
            kid: Some(self.apns_key_id.clone()),
            alg: Algorithm::ES256,
            typ: Some("JWT".to_owned()),
            ..Default::default()
        };
        let encoding_key = EncodingKey::from_ec_pem(self.apns_private_key.as_bytes())
            .map_err(|e| e.to_string())?;
        encode(&header, &claims, &encoding_key).map_err(|e| e.to_string())
    }

    async fn get_apns_token(&mut self) -> Result<String, String> {
        if let Some((token, _)) = &self.cached_apns_token {
            return Ok(token.clone());
        }
        let token = self.create_apple_jwt()?;
        self.cached_apns_token = Some((token.clone(), 0));
        Ok(token)
    }

    async fn send_request_with_retry<F, G>(
        &mut self,
        get_token: F,
        send_request: G,
    ) -> Result<(), String>
    where
        F: for<'a> Fn(
            &'a mut Self,
        ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>>,
        G: Fn(&str) -> reqwest::RequestBuilder + Send,
    {
        let mut attempts = 0;
        let max_attempts = 2;
        while attempts < max_attempts {
            attempts += 1;
            let access_token = get_token(self).await?;
            let request = send_request(&access_token);
            let response = request.send().await;
            return match response {
                Ok(resp) => {
                    if resp.status().is_success() {
                        return Ok(());
                    } else if resp.status().as_u16() == 401 || resp.status().as_u16() == 403 {
                        may_print!("notification renewal sent");
                        if attempts < max_attempts {
                            self.cached_fcm_token = None;
                            self.cached_apns_token = None;
                            continue;
                        }
                    }
                    let error_text = resp.text().await.unwrap_or_default();
                    log_to_file(&error_text);
                    Err(format!("Request failed: {}", error_text))
                }
                Err(e) => {
                    log_to_file(&format!("Request failed: {:?}", e));
                    Err(format!("Failed to send request: {:?}", e))
                }
            };
        }
        Err("Max retry attempts reached".to_owned())
    }
}

impl FcmApnsNotificationRepo {
    const APNS_HOST: &'static str = if cfg!(debug_assertions) {
        "https://api.sandbox.push.apple.com/3/device/"
    } else {
        "https://api.push.apple.com/3/device/"
    };
}

fn build_android_data(
    title: &str,
    body: &str,
    destination: &str,
    enemy_id: &Option<String>,
    enemy_name: &Option<String>,
    gist_id: &Option<String>,
) -> serde_json::Value {
    use serde_json::Value;
    let mut data = serde_json::Map::new();
    data.insert("title".to_owned(), json!(title));
    data.insert("body".to_owned(), json!(body));
    data.insert("destination".to_owned(), json!(destination));
    if let Some(id) = enemy_id {
        data.insert("enemyId".to_owned(), json!(id));
    }
    if let Some(name) = enemy_name {
        data.insert("enemyName".to_owned(), json!(name));
    }
    if let Some(gid) = gist_id {
        data.insert("gistId".to_owned(), json!(gid));
    }
    Value::Object(data)
}

fn build_ios_payload(
    title: &str,
    body: &str,
    ios_group: Option<&str>,
    destination: &str,
    enemy_id: &Option<String>,
    enemy_name: &Option<String>,
    gist_id: &Option<String>,
) -> serde_json::Value {
    use serde_json::Value;
    let mut aps = serde_json::Map::new();
    let mut alert = serde_json::Map::new();
    alert.insert("title".to_owned(), json!(title));
    alert.insert("body".to_owned(), json!(body));
    aps.insert("alert".to_owned(), Value::Object(alert));
    aps.insert("sound".to_owned(), json!("default"));
    if let Some(group) = ios_group {
        aps.insert("thread-id".to_owned(), json!(group));
    }
    let mut payload = serde_json::Map::new();
    payload.insert("aps".to_owned(), Value::Object(aps));
    payload.insert("destination".to_owned(), json!(destination));
    if let Some(id) = enemy_id {
        payload.insert("enemyId".to_owned(), json!(id));
    }
    if let Some(name) = enemy_name {
        may_print!("name: {}", name);
        payload.insert("enemyName".to_owned(), json!(name));
    }
    if let Some(gid) = gist_id {
        payload.insert("gistId".to_owned(), json!(gid));
    }
    Value::Object(payload)
}

#[async_trait::async_trait]
impl NotificationRepository for FcmApnsNotificationRepo {
    async fn send_to_android(
        &mut self,
        device_token: &str,
        payload: &NotificationPayload,
    ) -> Result<(), String> {
        let body_json = match payload {
            NotificationPayload::AndroidDataOnly {
                title,
                body,
                destination,
                enemy_id,
                enemy_name,
                gist_id,
                priority,
            } => {
                let data =
                    build_android_data(title, body, destination, enemy_id, enemy_name, gist_id);
                let mut message_obj = json!({
                    "token": device_token,
                    "data": data
                });
                if let Some(prio) = priority {
                    message_obj["android"] = json!({ "priority": prio });
                }
                json!({ "message": message_obj })
            }
            NotificationPayload::AndroidDataWithNotification {
                title,
                body,
                destination,
                enemy_id: _,
                enemy_name: _,
                gist_id: _,
            } => {
                json!({
                    "message": {
                        "token": device_token,
                        "notification": { "title": title, "body": body }
                    }
                })
            }
            _ => return Err("Unsupported payload type for Android".to_owned()),
        };

        let url =
            "https://fcm.googleapis.com/v1/projects/klique-notifications/messages:send".to_owned();
        let fcm_client = self.fcm_client.clone();
        may_print!("body json: {}", body_json);
        self.send_request_with_retry(
            |repo| Box::pin(repo.get_android_access_token()),
            move |access_token| {
                fcm_client
                    .post(&url)
                    .bearer_auth(access_token)
                    .json(&body_json)
            },
        )
            .await
    }

    async fn send_to_ios(
        &mut self,
        device_token: &str,
        payload: &NotificationPayload,
    ) -> Result<(), String> {
        let url = format!("{}{}", Self::APNS_HOST, device_token);
        let aps_json = match payload {
            NotificationPayload::GroupedIOS {
                title,
                body,
                ios_group,
                destination,
                enemy_id,
                enemy_name,
                gist_id,
            } => build_ios_payload(
                title,
                body,
                Some(ios_group),
                destination,
                enemy_id,
                enemy_name,
                gist_id,
            ),
            NotificationPayload::UngroupedIOS {
                title,
                body,
                destination,
                enemy_id,
                enemy_name,
                gist_id,
            } => build_ios_payload(
                title,
                body,
                None,
                destination,
                enemy_id,
                enemy_name,
                gist_id,
            ),
            _ => return Err("Unsupported payload type for iOS".to_owned()),
        };

        let apns_client = self.apns_client.clone();
        let apns_topic = self.apns_topic.clone();

        self.send_request_with_retry(
            |repo| Box::pin(repo.get_apns_token()),
            move |jwt| {
                apns_client
                    .post(&url)
                    .header("authorization", format!("bearer {}", jwt))
                    .header("apns-topic", &apns_topic)
                    .json(&aps_json)
            },
        )
            .await
    }
}

#[derive(Clone)]
pub struct NotificationService {
    pub mysql_repo: Arc<MysqlRepo>,
    pub notification_repo: Arc<Mutex<FcmApnsNotificationRepo>>,
}

impl NotificationService {
    pub fn new(
        mysql_repo: Arc<MysqlRepo>,
        notification_repo: Arc<Mutex<FcmApnsNotificationRepo>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            mysql_repo,
            notification_repo,
        })
    }
    pub async fn send_notification(
        &self,
        user_id: i64,
        message: MessageType,
        body: &str,
        name: Option<&str>,
    ) {
        may_print!("Notification called");
        let user_data = match self
            .mysql_repo
            .fetch_device_token_and_platform(user_id)
            .await
        {
            Ok(data) => data,
            Err(e) => {
                may_print!("Failed to fetch user data: {}", e);
                return;
            }
        };

        if let Some((device_token, platform)) = user_data {
            let notification_repo = self.notification_repo.clone();
            let body = body.to_string();
            let message = message.clone();
            let name = name.map(|n| n.to_string());

            tokio::spawn(async move {
                let mut notification_repo = notification_repo.lock().await;
                let the_platform = Platform::return_platform(&platform);

                let payload = message.get_group_type().generate_payload(
                    the_platform.clone(),
                    &body,
                    message,
                    name.as_deref(),
                );

                let result = match the_platform {
                    Platform::IOS => notification_repo.send_to_ios(&device_token, &payload).await,
                    Platform::Android => {
                        notification_repo
                            .send_to_android(&device_token, &payload)
                            .await
                    }
                };

                if let Err(e) = result {
                    let error = format!("Failed to send notification to user {}: {}", user_id, e);
                    log_to_file(&error);
                }
            });
        } else {
            may_print!("No device token or platform found for the user");
        }
    }

    pub async fn send_notifications_bulk(
        &self,
        user_ids: Vec<i64>,
        message: MessageType,
        body: &str,
        name: Option<&str>,
    ) {
        may_print!("Bulk notification called");
        let name = name.map(|n| n.to_string());
        let notification_repo = self.notification_repo.clone();
        let body = body.to_string();
        let message = message.clone();
        let user_stream = futures::stream::iter(user_ids);
        let concurrency_limit = 10;
        user_stream
            .for_each_concurrent(concurrency_limit, |user_id| {
                let notification_repo = notification_repo.clone();
                let body = body.clone();
                let message = message.clone();
                let name = name.clone();
                async move {
                    let user_data = match self
                        .mysql_repo
                        .fetch_device_token_and_platform(user_id)
                        .await
                    {
                        Ok(data) => data,
                        Err(e) => {
                            may_print!("Failed to fetch user data for user {}: {}", user_id, e);
                            return;
                        }
                    };
                    if let Some((device_token, platform)) = user_data {
                        let mut notification_repo = notification_repo.lock().await;
                        let the_platform = Platform::return_platform(&platform);
                        let payload = message.get_group_type().generate_payload(
                            the_platform.clone(),
                            &body,
                            message,
                            name.as_deref(),
                        );
                        let result = match the_platform {
                            Platform::IOS => {
                                notification_repo.send_to_ios(&device_token, &payload).await
                            }
                            Platform::Android => {
                                notification_repo
                                    .send_to_android(&device_token, &payload)
                                    .await
                            }
                        };
                        if let Err(e) = result {
                            let error =
                                format!("Failed to send notification to user {}: {}", user_id, e);
                            log_to_file(&error);
                        }
                    } else {
                        let error =
                            format!("No device token or platform found for user {}", user_id);
                        log_to_file(&error);
                    }
                }
            })
            .await;
    }
}

pub fn truncate_with_ellipsis(input: &str) -> String {
    const MAX_LEN: usize = 50;
    if input.chars().count() <= MAX_LEN {
        input.to_string()
    } else {
        let truncated_len = input
            .char_indices()
            .take(MAX_LEN.saturating_sub(3))
            .last()
            .map(|(idx, _)| idx)
            .unwrap_or(0);
        format!("{}...", &input[..truncated_len])
    }
}
