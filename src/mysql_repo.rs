// src/mysql_repo.rs

use crate::models::{ChatRoomCategoryType, ForFetchClique};
use crate::models::{ChatRoomCategory, ChatRoomOption};
use crate::mysql_repo::MysqlRepoError::ConnectionError;
use crate::{
    ensure_clique_links_table, ensure_clique_snapshots_table, json, may_print, mysql_repo,
};
use chrono::Utc;
use chrono::{Duration, NaiveDateTime};
use dotenv::dotenv;
use fields::{API_KEY, API_TOKEN, INITIAL_KLIQUE_COINS, JWT};
use jsonwebtoken::{EncodingKey, Header};
use mysql_async::{params, Conn, Row};
use mysql_async::{prelude::Queryable, Error as MysqlError, Opts, Params, Pool, UrlError};
use mysql_async::{TxOpts, Value};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::env;
use std::io::ErrorKind;
use thiserror::Error;
use urlencoding::encode;
use uuid::Uuid;

/// Custom error type for MysqlRepo
#[derive(Error, Debug)]
pub enum MysqlRepoError {
    #[error("MySQL connection error: {0}")]
    ConnectionError(#[from] MysqlError),

    #[error("URL parsing error: {0}")]
    UrlError(#[from] UrlError),

    #[error("User {0} is not currently in a clique")]
    NotInClique(i64),

    #[error("JSON parse error: {0}")]
    JsonError(#[from] serde_json::Error),

    #[error("Unexpected: {0}")]
    Unexpected(String),
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    pub(crate) sub: i64,
    exp: usize,
}

#[derive(Clone)]
pub struct MysqlRepo {
    pub pool: Pool,
}
#[derive(Debug)]
pub enum TokenError {
    InvalidRefreshToken,
    RefreshTokenNotFound,
    DatabaseError(String),
    TokenGenerationError(String),
}

impl std::fmt::Display for TokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TokenError::InvalidRefreshToken => write!(f, "Invalid refresh token"),
            TokenError::RefreshTokenNotFound => write!(f, "Refresh token not found for user"),
            TokenError::DatabaseError(msg) => write!(f, "Database error: {}", msg),
            TokenError::TokenGenerationError(msg) => write!(f, "Token generation error: {}", msg),
        }
    }
}
impl std::error::Error for TokenError {}
pub mod fields {
    pub const API_KEY: &str = "NaYDE3z2FGnyiZ4ap4q8fA==";
    pub const API_TOKEN: &str = "am7DUKKrt1RsGGRS0X58Eo5V6aMjTIlBiTYry1HS3aw=";
    pub const INITIAL_KLIQUE_COINS: &str = "500";
    pub const JWT: &str = "JWT_SECRET";
}
impl MysqlRepo {
    pub async fn new(database_url: &str) -> Result<Self, MysqlRepoError> {
        let opts = Opts::from_url(database_url)?;

        let pool = Pool::new(opts);
        let mut conn = pool.get_conn().await?;
        conn.ping().await?;

        Ok(MysqlRepo { pool })
    }
    pub async fn fetch_profile_picture(
        &self,
        user_id: i64,
    ) -> Result<Option<String>, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT profile_picture FROM users WHERE user_id = ?";
        let result: Option<(Option<String>,)> = conn.exec_first(query, (user_id,)).await?;

        let profile_picture = result.and_then(|(profile_picture,)| profile_picture);
        Ok(profile_picture)
    }
    pub async fn fetch_profile_pictures(
        &self,
        user_ids: Vec<i64>,
    ) -> Result<HashMap<i64, String>, MysqlRepoError> {
        if user_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let mut conn = self.pool.get_conn().await?;
        let placeholders = user_ids.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
        let query = format!(
            "SELECT user_id, profile_picture FROM users WHERE user_id IN ({})",
            placeholders
        );

        let results: Vec<(i64, Option<String>)> = conn.exec(query, user_ids).await?;

        let profile_picture_map = results
            .into_iter()
            .filter_map(|(user_id, profile_picture)| profile_picture.map(|pic| (user_id, pic)))
            .collect();

        Ok(profile_picture_map)
    }
    pub async fn fetch_full_names(
        &self,
        user_ids: Vec<i64>,
    ) -> Result<HashMap<i64, String>, Box<dyn std::error::Error + Send + Sync>> {
        if user_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let mut conn = self.pool.get_conn().await?;
        let query = format!(
            "SELECT user_id, full_name FROM users WHERE user_id IN ({})",
            user_ids.iter().map(|_| "?").collect::<Vec<_>>().join(",")
        );
        let results: Vec<(i64, Option<String>)> = conn.exec(query, user_ids.clone()).await?;

        let full_name_map: HashMap<i64, String> = results
            .into_iter()
            .filter_map(|(user_id, full_name)| full_name.map(|name| (user_id, name)))
            .collect();

        Ok(full_name_map)
    }
    pub async fn fetch_chat_room_categories(
        &self,
        category_type: ChatRoomCategoryType,
    ) -> Result<Vec<ChatRoomCategory>, Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = r"SELECT category_id, category_name, category_image, category_type
                      FROM chat_room_categories
                      WHERE category_type = :category_type";

        let params = params! {
            "category_type" => category_type.as_str(),
        };

        let result: Vec<Row> = conn.exec(query, params).await?;

        let categories: Vec<ChatRoomCategory> = result
            .into_iter()
            .map(|row| ChatRoomCategory {
                category_id: row.get("category_id").unwrap_or(0),
                category_name: row
                    .get("category_name")
                    .unwrap_or_else(|| "Unknown".to_string()),
                category_image: row.get("category_image").unwrap_or_else(|| "".to_string()),
                category_type: row
                    .get("category_type")
                    .unwrap_or_else(|| "Unknown".to_string()),
            })
            .collect();

        Ok(categories)
    }
    pub async fn fetch_chat_room_options(
        &self,
        category_id: i32,
    ) -> Result<Vec<ChatRoomOption>, Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT option_id, option_name, option_image FROM chat_room_options WHERE category_id = ?";

        let rows: Vec<(i32, String, String)> = conn.exec(query, (category_id,)).await?;

        let options = rows
            .into_iter()
            .map(|(option_id, option_name, option_image)| ChatRoomOption {
                option_id,
                option_name,
                option_image,
            })
            .collect();

        Ok(options)
    }
    pub async fn fetch_full_name(
        &self,
        user_id: i64,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT full_name FROM users WHERE user_id = ?";
        let result: Option<(Option<String>,)> = conn.exec_first(query, (user_id,)).await?;

        let full_name = result.and_then(|(full_name,)| full_name);
        Ok(full_name)
    }
    pub async fn is_spectator(
        &self,
        user_id: i64,
        spectator_user_id: i64,
    ) -> Result<bool, MysqlRepoError> {
        may_print!("userId: {}, spectotor: {}", user_id, spectator_user_id);
        let mut conn = self.pool.get_conn().await?;
        let query =
            "SELECT COUNT(*) > 0 FROM spectators WHERE user_id = ? AND spectator_user_id = ?";

        let result: Option<(i64,)> = conn.exec_first(query, (user_id, spectator_user_id)).await?;
        Ok(result.map_or(false, |(count,)| count > 0))
    }
    pub async fn fetch_spectator_count_and_verification(
        &self,
        user_id: i64,
    ) -> Result<(usize, bool, i64), MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let query = "
            SELECT (SELECT COUNT(*) FROM spectators WHERE user_id = ?) AS spectator_count,
                   isVerified,
                   class
            FROM users
            WHERE user_id = ?";

        let result: Option<(i64, bool, i64)> = conn.exec_first(query, (user_id, user_id)).await?;

        match result {
            Some((spectator_count, is_verified, class)) => {
                Ok((spectator_count as usize, is_verified, class))
            }
            None => Ok((0, false, 0)),
        }
    }
    pub async fn fetch_bio(
        &self,
        user_id: i64,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT Bio FROM users WHERE user_id = ?";
        let result: Option<Option<String>> = conn.exec_first(query, (user_id,)).await?;
        let bio = result.flatten();

        Ok(bio)
    }
    pub async fn add_spectator(
        &self,
        user_id: i64,
        spectator_user_id: i64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        may_print!("Inside function, userId: {}, spectator_id: {}", user_id, spectator_user_id);
        let mut conn = self.pool.get_conn().await?;
        let query = "INSERT INTO spectators (user_id, spectator_user_id) VALUES (?, ?)";
        conn.exec_drop(query, (user_id, spectator_user_id)).await?;
        Ok(())
    }
    pub async fn fetch_all_user_ids(
        &self,
    ) -> Result<Vec<i64>, Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT user_id FROM users";
        let result: Vec<i64> = conn.query_map(query, |user_id: i64| user_id).await?;
        Ok(result)
    }
    pub async fn remove_spectator(
        &self,
        user_id: i64,
        spectator_user_id: i64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "DELETE FROM spectators WHERE user_id = ? AND spectator_user_id = ?";
        conn.exec_drop(query, (user_id, spectator_user_id)).await?;
        Ok(())
    }
    pub async fn fetch_spectated_users(
        &self,
        user_id: i64,
    ) -> Result<Vec<i64>, Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT user_id FROM spectators WHERE spectator_user_id = ?";

        let spectated_users: Vec<i64> = conn.exec(query, (user_id,)).await?;

        Ok(spectated_users)
    }
    pub async fn update_user_profile_image(
        &self,
        user_id: i64,
        profile_picture_url: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut conn = self.pool.get_conn().await?;

        let query = r"UPDATE users
                      SET profile_picture = :profile_picture
                      WHERE user_id = :user_id";

        conn.exec_drop(
            query,
            Params::from(vec![
                ("profile_picture", profile_picture_url),
                ("user_id", &user_id.to_string()),
            ]),
        )
        .await?;

        conn.disconnect().await?;

        Ok(())
    }
    pub async fn update_user_bio(
        &self,
        user_id: i64,
        new_bio: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut conn = self.pool.get_conn().await?;

        let query = r"UPDATE users SET Bio = :new_bio WHERE user_id = :user_id";

        conn.exec_drop(
            query,
            Params::from(vec![
                ("new_bio", new_bio),
                ("user_id", &user_id.to_string()),
            ]),
        )
        .await?;

        conn.disconnect().await?;

        Ok(())
    }
    pub async fn user_exists(
        &self,
        phone_number: &str,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let mut conn = self.pool.get_conn().await?;
        let user_exists: bool = conn
            .exec_first::<Option<u32>, _, _>(
                "SELECT 1 FROM users WHERE phone_number = ?",
                (phone_number,),
            )
            .await?
            .is_some();
        Ok(user_exists)
    }
    pub async fn check_and_send_otp(
        &self,
        phone_number: &str,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let mut conn = self.pool.get_conn().await?;

        let user_exists: bool = match self.user_exists(phone_number).await {
            Ok(state) => state,
            Err(e) => return Err(e),
        };

        // let otp_code = rand::thread_rng().gen_range(100000..999999).to_string();
        let otp_code = generate_otp(phone_number);

        let otp_expires_at = (Utc::now() + chrono::Duration::minutes(10))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();

        let message_id = Uuid::new_v4().to_string();
        let payload = serde_json::json!({
            "id": message_id,
            "to": [phone_number],
            "body": format!("Your Klique OTP is: {}", otp_code),
            "sender_mask": "KONNECT",
            "priority": "high",
            "unicode": 0,
            "callback_url": "http://yourapp.com/sms/callback"
        });
        may_print!("Raw json: {}", payload.to_string());
        let encoded_account_id = encode(API_KEY);

        let client = reqwest::Client::new();
        let response = client
            .post(format!(
                "https://konnect.dotgo.com/api/v1/Accounts/{}/Messages",
                encoded_account_id
            ))
            .header("Authorization", API_TOKEN)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .json(&payload)
            .send()
            .await?;
        let raw_response = response.text().await?;

        if raw_response.trim().is_empty() {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "Server returned an empty response",
            )));
        }
        conn.exec_drop(
            "INSERT INTO user_verifications (phone_number, otp_code, otp_expires_at, otp_verified_at)
             VALUES (?, ?, ?, NULL)
             ON DUPLICATE KEY UPDATE otp_code = ?, otp_expires_at = ?, otp_verified_at = NULL",
            (
                phone_number,
                &otp_code,
                &otp_expires_at,
                &otp_code,
                &otp_expires_at,
            ),
        ).await?;

        let response_json: serde_json::Value = serde_json::from_str(&raw_response)?;
        if response_json.get("status").and_then(|s| s.as_str()) == Some("ok") {
            Ok(!user_exists)
        } else {
            let error_reason = response_json
                .get("error_reason")
                .and_then(|e| e.as_str())
                .unwrap_or("Unknown error");
            Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to send SMS: {}", error_reason),
            )))
        }
    }
    pub async fn verify_otp(
        &self,
        phone_number: &str,
        otp_code: &str,
    ) -> Result<bool, mysql_async::Error> {
        let mut conn = self.pool.get_conn().await?;

        let current_time = Utc::now()
            .naive_utc()
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();

        let result: Option<(NaiveDateTime,)> = conn
            .exec_first(
                r#"
                SELECT otp_expires_at
                FROM user_verifications
                WHERE phone_number = :phone_number
                  AND otp_code = :otp_code
                  AND otp_expires_at > :current_time
                "#,
                params! {
                    "phone_number" => phone_number,
                    "otp_code" => otp_code,
                    "current_time" => current_time,
                },
            )
            .await?;

        if let Some(_) = result {
            conn.exec_drop(
                r#"
                UPDATE user_verifications
                SET otp_verified_at = NOW()
                WHERE phone_number = :phone_number
                  AND otp_code = :otp_code
                "#,
                params! {
                    "phone_number" => phone_number,
                    "otp_code" => otp_code,
                },
            )
            .await?;

            Ok(true)
        } else {
            Ok(false)
        }
    }
    pub async fn is_disallowed_name(&self, name: &str) -> Result<bool, Box<dyn std::error::Error>> {
        let trimmed_name = name.trim();
        let mut conn = self.pool.get_conn().await?;

        let exists: Option<u32> = conn
            .exec_first(
                "SELECT 1 FROM disallowed_names WHERE name = ?",
                (trimmed_name,),
            )
            .await?;

        Ok(exists.is_some())
    }
    pub async fn get_or_create_user(
        &self,
        phone_number: &str,
        full_name: &str,
        bio: &str,
        profile_picture: &str,
        gender: &str,
        birthday: &str,
        platform: &str,
        country: &str,
    ) -> Result<(i64, String, String), Box<dyn std::error::Error>> {
        let mut conn = self.pool.get_conn().await?;

        if self.is_disallowed_name(full_name).await? {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "The provided name is disallowed",
            )));
        }

        let params = Params::Positional(vec![Value::from(phone_number)]);
        let user_id: Option<i64> = conn
            .exec_first("SELECT user_id FROM users WHERE phone_number = ?", params)
            .await?;

        if let Some(user_id) = user_id {
            may_print!("user exists");
            conn.exec_drop(
                    "UPDATE users
                         SET full_name = ?, platform = ?, country = ?, updated_at = NOW(), isDeleted = 0
                         WHERE user_id = ?",
                    (full_name, platform, country, user_id),
                )
                .await?;
            let (jwt, refresh_token) = self.generate_tokens(user_id, None).await?;
            return Ok((user_id, jwt, refresh_token));
        }

        let fifteen_minutes_ago = (Utc::now() - chrono::Duration::minutes(15))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();

        let verified_recently: Option<u32> = conn
            .exec_first(
                "SELECT 1 FROM user_verifications
                 WHERE phone_number = ?
                 AND otp_verified_at > ?",
                (phone_number, fifteen_minutes_ago),
            )
            .await?;

        if verified_recently.is_none() {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Phone number not verified recently",
            )));
        }

        let mut tx = conn.start_transaction(TxOpts::default()).await?;
        tx.exec_drop(
            "INSERT INTO users (phone_number, full_name, bio, profile_picture, platform, country, isVerified)
             VALUES (?, ?, ?, ?, ?, ?, 0)",
            (
                phone_number,
                full_name,
                bio,
                profile_picture,
                platform,
                country,
            ),
        )
        .await?;

        let new_user_id: i64 = tx
            .exec_first(
                "SELECT user_id FROM users WHERE phone_number = ?",
                (phone_number,),
            )
            .await?
            .ok_or("Failed to retrieve new user ID")?;
        tx.exec_drop(
            "INSERT INTO user_details (user_id, gender, birthday)
             VALUES (?, ?, ?)
             ON DUPLICATE KEY UPDATE
             gender = VALUES(gender),
             birthday = VALUES(birthday)",
            (new_user_id, gender, birthday),
        )
        .await?;
        tx.exec_drop(
            "INSERT INTO klique_coin_balance (user_id, coin_balance)
         VALUES (?, ?)
         ON DUPLICATE KEY UPDATE coin_balance = VALUES(coin_balance)",
            (new_user_id, INITIAL_KLIQUE_COINS),
        )
        .await?;

        tx.commit().await?;

        let (jwt, refresh_token) = self.generate_tokens(new_user_id, None).await?;
        Ok((new_user_id, jwt, refresh_token))
    }
    pub async fn get_chat_room_option_by_id(
        &self,
        option_id: i32,
    ) -> Result<Option<ChatRoomOption>, MysqlRepoError> {
        let query = "SELECT option_name, COALESCE(option_image, 'default_image_url') FROM chat_room_options WHERE option_id = ?";
        let mut conn = self.pool.get_conn().await?;

        let result: Option<(String, String)> = conn.exec_first(query, (option_id,)).await?;

        let chat_room_option = result.map(|(option_name, option_image)| ChatRoomOption {
            option_id,
            option_name,
            option_image,
        });
        Ok(chat_room_option)
    }
    pub async fn fetch_users(
        &self,
        search_string: String,
    ) -> Result<serde_json::Value, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT user_id, profile_picture, full_name, isVerified FROM users WHERE full_name LIKE ?";
        let search_pattern = format!("%{}%", search_string);

        let result: Vec<Row> = conn.exec(query, (search_pattern,)).await?;
        let users_json: Vec<serde_json::Value> = result
            .iter()
            .map(|row| {
                json!({
                    "userId": row.get::<i64, _>(0).unwrap_or_default(),
                    "profilePictureUrl": row.get::<Option<String>, _>(1),
                    "userAlias": row.get::<String, _>(2).unwrap_or_default(),
                    "isVerified": row.get::<bool, _>(3).unwrap_or(false),
                })
            })
            .collect();
        Ok(json!(users_json))
    }
    pub async fn fetch_klique_coin_balance(
        &self,
        user_id: i64,
    ) -> Result<Option<i64>, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT coin_balance FROM klique_coin_balance WHERE user_id = ?";
        let result: Option<(i64,)> = conn.exec_first(query, (user_id,)).await?;

        let coin_balance = result.map(|(coin_balance,)| coin_balance);
        Ok(coin_balance)
    }
    pub async fn fetch_phone_number(&self, user_id: i64) -> Result<Option<String>, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT phone_number FROM users WHERE user_id = ?";
        let result: Option<(Option<String>,)> = conn.exec_first(query, (user_id,)).await?;

        let phone_number = result.and_then(|(phone_number,)| phone_number);
        Ok(phone_number)
    }
    pub async fn generate_tokens(
        &self,
        user_id: i64,
        provided_refresh_token: Option<&str>,
    ) -> Result<(String, String), TokenError> {
        may_print!("generation called, {}", user_id);
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| TokenError::DatabaseError(e.to_string()))?;

        if let Some(ref refresh_token) = provided_refresh_token {
            let db_refresh_token: Option<String> = conn
                .exec_first(
                    "SELECT refresh_token FROM user_tokens WHERE user_id = ?",
                    (user_id,),
                )
                .await
                .map_err(|e| TokenError::DatabaseError(e.to_string()))?;

            if let Some(db_token) = db_refresh_token {
                if db_token != *refresh_token {
                    let raw_result: Option<Option<String>> = conn
                        .exec_first(
                            "SELECT old_refresh_token FROM refresh_token_graveyard WHERE user_id = ?",
                            (user_id,),
                        )
                        .await
                        .map_err(|e| TokenError::DatabaseError(e.to_string()))?;

                    let graveyard_token = raw_result.flatten();

                    if let Some(graveyard_token) = graveyard_token {
                        if graveyard_token == *refresh_token {
                            may_print!("Token matches the graveyard entry. Resending the current refresh token and a new JWT.");
                            let new_jwt = generate_jwt(user_id, None)?;

                            return Ok((new_jwt, db_token));
                        }
                    }
                    may_print!("generation 1 called");
                    return Err(TokenError::InvalidRefreshToken);
                }
                conn.exec_drop(
                    "INSERT INTO refresh_token_graveyard (user_id, old_refresh_token)
                     VALUES (?, ?)
                     ON DUPLICATE KEY UPDATE old_refresh_token = VALUES(old_refresh_token)",
                    (user_id, db_token),
                )
                .await
                .map_err(|e| TokenError::DatabaseError(e.to_string()))?;
            }
        } else {
            conn.exec_drop(
                "INSERT INTO refresh_token_graveyard (user_id, old_refresh_token)
                     VALUES (?, NULL)
                     ON DUPLICATE KEY UPDATE old_refresh_token = NULL",
                (user_id,),
            )
            .await
            .map_err(|e| TokenError::DatabaseError(e.to_string()))?;
        }
        let new_refresh_token = Uuid::new_v4().to_string();
        let new_jwt = generate_jwt(user_id, None)?;
        conn.exec_drop(
            "INSERT INTO user_tokens (user_id, refresh_token)
                 VALUES (?, ?)
                 ON DUPLICATE KEY UPDATE refresh_token = VALUES(refresh_token)",
            (user_id, new_refresh_token.clone()),
        )
        .await
        .map_err(|e| TokenError::DatabaseError(e.to_string()))?;

        may_print!("new jwt: {}", new_jwt);

        Ok((new_jwt, new_refresh_token))
    }
    pub async fn get_users_by_phone_numbers(
        &self,
        phone_numbers: Vec<String>,
    ) -> Result<Vec<HashMap<String, String>>, MysqlRepoError> {
        if phone_numbers.is_empty() {
            return Ok(vec![]);
        }

        let placeholders: String = phone_numbers
            .iter()
            .map(|_| "?")
            .collect::<Vec<_>>()
            .join(",");

        let query = format!(
            "SELECT user_id, phone_number, profile_picture
                 FROM users
                 WHERE phone_number IN ({}) AND isDeleted = 0",
            placeholders
        );

        let mut conn = self.pool.get_conn().await?;
        let result: Vec<(u64, String, String)> = conn.exec(query, phone_numbers.clone()).await?;

        let users = result
            .into_iter()
            .map(|(user_id, phone_number, profile_picture_url)| {
                let mut map = HashMap::new();
                map.insert("userId".to_string(), user_id.to_string());
                map.insert("phoneNumber".to_string(), phone_number);
                map.insert("profilePictureUrl".to_string(), profile_picture_url);
                map
            })
            .collect();

        Ok(users)
    }
    pub async fn fetch_platform_version(
        &self,
        platform: &str,
    ) -> Result<Option<(i32, i64)>, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let query =
            "SELECT minimum_version, expiration_date FROM platform_versions WHERE platform = ?";
        let result: Option<(i32, i64)> = conn.exec_first(query, (platform,)).await?;

        Ok(result)
    }
    pub async fn soft_delete_user(&self, user_id: i64) -> Result<(), MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;

        conn.exec_drop(
            "UPDATE users
             SET full_name = 'Deleted User',
                 bio = 'Deleted User',
                 profile_picture = NULL,
                 class = NULL,
                 isVerified = 0,
                 isDeleted = 1,
                 updated_at = NOW()
             WHERE user_id = ?",
            (user_id,),
        )
        .await?;

        Ok(())
    }
    pub async fn fetch_device_token_and_platform(
        &self,
        user_id: i64,
    ) -> Result<Option<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "SELECT device_token, platform FROM users WHERE user_id = ?";
        let result: Option<(Option<String>, Option<String>)> =
            conn.exec_first(query, (user_id,)).await?;

        Ok(
            result.and_then(|(device_token, platform)| match (device_token, platform) {
                (Some(dt), Some(pl)) => Some((dt, pl)),
                _ => None,
            }),
        )
    }
    pub async fn update_device_token(
        &self,
        user_id: i64,
        device_token: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = self.pool.get_conn().await?;
        let query = "UPDATE users SET device_token = ? WHERE user_id = ?";
        conn.exec_drop(query, (device_token, user_id)).await?;
        Ok(())
    }
    pub async fn generate_token_for_user1(&self) -> Result<String, TokenError> {
        const USER_ID: i64 = 1;

        may_print!("Generating token for user_id = {}", USER_ID);

        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| TokenError::DatabaseError(e.to_string()))?;

        let new_jwt = generate_jwt(USER_ID, Some(2))?;

        conn.exec_drop(
            "INSERT INTO user_tokens (user_id, refresh_token)
             VALUES (?, ?)
             ON DUPLICATE KEY UPDATE refresh_token = VALUES(refresh_token)",
            (USER_ID, new_jwt.clone()),
        )
        .await
        .map_err(|e| TokenError::DatabaseError(e.to_string()))?;
        may_print!("Generated new JWT for user_id = {}: {}", USER_ID, new_jwt);
        Ok(new_jwt)
    }
    pub async fn get_user_gender(&self, user_id: i64) -> Result<Option<String>, MysqlRepoError> {
        let query = "SELECT gender FROM user_details WHERE user_id = ?";
        let mut conn = self.pool.get_conn().await?;

        let gender: Option<String> = conn.exec_first(query, (user_id,)).await?;

        Ok(gender)
    }
    pub async fn leave_clique_and_snapshot(&self, user_id: i64) -> Result<(), MysqlRepoError> {
        let (left_opt, right_opt) = {
            let mut conn = self.pool.get_conn().await?;
            conn.exec_first(
                "SELECT left_user_id, right_user_id FROM clique_links WHERE user_id = ?",
                (user_id,),
            )
            .await?
            .unwrap_or((None, None))
        };
        {
            let mut conn = self.pool.get_conn().await?;
            let mut tx = conn.start_transaction(TxOpts::default()).await?;

            if let (Some(l), Some(r)) = (left_opt, right_opt) {
                tx.exec_drop(
                    "UPDATE clique_links SET right_user_id = ? WHERE user_id = ?",
                    (r, l),
                )
                .await?;
                tx.exec_drop(
                    "UPDATE clique_links SET left_user_id = ? WHERE user_id = ?",
                    (l, r),
                )
                .await?;
            }
            tx.exec_drop("DELETE FROM clique_links WHERE user_id = ?", (user_id,))
                .await?;

            tx.commit().await?;
        }

        match (left_opt, right_opt) {
            (Some(l), Some(r)) if l == r => {
                let cid = self.get_user_clique_id(l).await?;
                let mut conn = self.pool.get_conn().await?;
                conn.exec_drop("DELETE FROM clique_links    WHERE user_id = ?", (l,))
                    .await?;
                conn.exec_drop("DELETE FROM clique_snapshots WHERE clique_id = ?", (cid,))
                    .await?;
            }

            (Some(seed), _) | (_, Some(seed)) => {
                let cid = self.get_user_clique_id(seed).await?;
                let members = self.fetch_clique_via_cte(seed).await?;
                self.update_single_snapshot(cid, &members).await?;
            }

            (None, None) => { /* nothing to do */ }
        }
        Ok(())
    }
    pub async fn get_user_clique_id(&self, user_id: i64) -> Result<i64, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let row_opt: Option<(Option<i64>,)> = conn
            .exec_first(
                "SELECT clique_id FROM clique_links WHERE user_id = ?",
                (user_id,),
            )
            .await?;
        match row_opt.and_then(|(cid,)| cid) {
            Some(clique_id) => Ok(clique_id),
            None => Err(MysqlRepoError::NotInClique(user_id)),
        }
    }
    pub async fn update_single_snapshot(
        &self,
        clique_id: i64,
        clique_members: &[i64],
    ) -> Result<(), MysqlRepoError> {
        let json_str = json!(clique_members).to_string();
        let mut conn = self.pool.get_conn().await?;
        conn.exec_drop(
            r#"
        INSERT INTO clique_snapshots (clique_id, clique_members)
          VALUES (?, CAST(? AS JSON))
        ON DUPLICATE KEY UPDATE
          clique_members = CAST(? AS JSON)
        "#,
            (clique_id, json_str.clone(), json_str),
        )
            .await?;
        Ok(())
    }
    pub async fn get_clique_snapshot(&self, user_id: i64) -> Result<Vec<i64>, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let row: Option<(Option<i64>,)> = conn
            .exec_first(
                "SELECT clique_id FROM clique_links WHERE user_id = ?",
                (user_id,),
            )
            .await?;
        let clique_id = match row {
            Some((Some(cid),)) => cid,
            _ => return Ok(Vec::new()),
        };
        let row: Option<(String,)> = conn
            .exec_first(
                "SELECT clique_members FROM clique_snapshots WHERE clique_id = ?",
                (clique_id,),
            )
            .await?;
        let json_str = row
            .and_then(|(j,)| Some(j))
            .unwrap_or_else(|| "[]".to_string());
        let arr: Vec<i64> = serde_json::from_str::<serde_json::Value>(&json_str)?
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|v| v.as_i64())
            .collect();

        Ok(arr)
    }
    pub async fn fetch_clique_via_cte(
        &self,
        seed_user_id: i64,
    ) -> Result<Vec<i64>, MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let sql = r#"
            WITH RECURSIVE clique_ring AS (
                SELECT user_id, right_user_id
                FROM clique_links
                WHERE user_id = ?
              UNION ALL
                SELECT c.user_id, c.right_user_id
                FROM clique_links c
                JOIN clique_ring cr ON c.user_id = cr.right_user_id
                WHERE c.user_id != ?
            )
            SELECT user_id FROM clique_ring;
        "#;
        let rows: Vec<(i64,)> = conn.exec(sql, (seed_user_id, seed_user_id)).await?;

        // Map into Vec<i64>
        let members = rows.into_iter().map(|(uid,)| uid).collect();
        Ok(members)
    }
    pub async fn heal_open_chains_only(&self) -> Result<(), MysqlRepoError> {
        let mut conn = self.pool.get_conn().await?;
        let heads: Vec<i64> = conn
            .query(
                "SELECT user_id \
                    FROM clique_links \
                    WHERE left_user_id IS NULL \
                      AND right_user_id IS NOT NULL",
            )
            .await?;

        for head in heads {
            let tail_opt: Option<i64> = conn
                .exec_first(
                    r#"
                    WITH RECURSIVE cte AS (
                        SELECT user_id, right_user_id
                          FROM clique_links
                         WHERE user_id = ?
                        UNION ALL
                        SELECT cl.user_id, cl.right_user_id
                          FROM clique_links cl
                          JOIN cte ON cl.user_id = cte.right_user_id
                    )
                    SELECT user_id
                      FROM cte
                     WHERE right_user_id IS NULL
                     LIMIT 1
                    "#,
                    (head,),
                )
                .await?;

            if let Some(tail) = tail_opt {
                // 3) stitch them in a transaction
                let mut tx = conn.start_transaction(TxOpts::default()).await?;
                tx.exec_drop(
                    "UPDATE clique_links SET right_user_id = ? WHERE user_id = ?",
                    (head, tail),
                )
                .await?;
                tx.exec_drop(
                    "UPDATE clique_links SET left_user_id = ? WHERE user_id = ?",
                    (tail, head),
                )
                .await?;
                tx.commit().await?;
            }
        }
        let seeds: Vec<i64> = conn
            .query(
                r#"
            SELECT user_id
              FROM clique_links
             WHERE left_user_id  IS NOT NULL
               AND right_user_id IS NOT NULL
               AND clique_id     IS NULL
             LIMIT 1000
            "#,
            )
            .await?;
        may_print!("Seeds: {:?}", seeds);
        for seed in seeds {
            let members = self.fetch_clique_via_cte(seed).await?;
            let mut tx = conn.start_transaction(TxOpts::default()).await?;
            let json_str = serde_json::to_string(&members)?;
            tx.exec_drop(
                "INSERT INTO clique_snapshots (clique_members) VALUES (CAST(? AS JSON))",
                (json_str,),
            )
            .await?;
            let row_opt: Option<(i64,)> = tx.exec_first("SELECT LAST_INSERT_ID()", ()).await?;
            let (new_cid,) =
                row_opt.ok_or_else(|| MysqlRepoError::Unexpected("no last_insert_id".into()))?;
            let mut params: Vec<Value> = Vec::with_capacity(1 + members.len());
            params.push(new_cid.into());
            for &uid in &members {
                params.push(uid.into());
            }

            let placeholders = std::iter::repeat("?")
                .take(members.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "UPDATE clique_links SET clique_id = ? WHERE user_id IN ({})",
                placeholders
            );
            tx.exec_drop(sql, params).await?;

            tx.commit().await?;
        }
        Ok(())
    }
    pub async fn accept_clique_join(
        &self,
        new_user_id: i64,
        target_user_id: i64,
    ) -> Result<(), MysqlRepoError> {
        self.leave_clique_and_snapshot(new_user_id).await?;
        let mut conn = self.pool.get_conn().await?;
        let mut tx = conn.start_transaction(TxOpts::default()).await?;
        let right_neighbor: Option<i64> = tx
            .exec_first::<(Option<i64>,), _, _>(
                "SELECT right_user_id FROM clique_links WHERE user_id = ?",
                (target_user_id,),
            )
            .await?
            .and_then(|(r,)| r);

        if let Some(r) = right_neighbor {
            tx.exec_drop(
                "INSERT INTO clique_links (user_id, left_user_id, right_user_id) VALUES (?, ?, ?)",
                (new_user_id, target_user_id, r),
            )
            .await?;
            tx.exec_drop(
                "UPDATE clique_links SET right_user_id = ? WHERE user_id = ?",
                (new_user_id, target_user_id),
            )
            .await?;
            tx.exec_drop(
                "UPDATE clique_links SET left_user_id  = ? WHERE user_id = ?",
                (new_user_id, r),
            )
            .await?;
        } else {
            tx.exec_drop(
                "REPLACE INTO clique_links (user_id, left_user_id, right_user_id)
               VALUES (?, ?, ?)",
                (target_user_id, new_user_id, new_user_id),
            )
            .await?;
            tx.exec_drop(
                "INSERT INTO clique_links (user_id, left_user_id, right_user_id)
               VALUES (?, ?, ?)",
                (new_user_id, target_user_id, target_user_id),
            )
            .await?;
        }
        let cid: i64 = if let Some((cid_opt,)) = tx
            .exec_first::<(Option<i64>,), _, _>(
                "SELECT clique_id FROM clique_links WHERE user_id = ?",
                (target_user_id,),
            )
            .await?
        {
            match cid_opt {
                Some(existing) => existing,
                None => {
                    tx.exec_drop(
                        "INSERT INTO clique_snapshots (clique_members) VALUES (JSON_ARRAY(?))",
                        (target_user_id,),
                    )
                    .await?;
                    let (new_cid,) = tx
                        .exec_first::<(i64,), _, _>("SELECT LAST_INSERT_ID()", ())
                        .await?
                        .ok_or_else(|| MysqlRepoError::Unexpected("no last_insert_id".into()))?;
                    new_cid
                }
            }
        } else {
            return Err(MysqlRepoError::Unexpected(
                "failed to read or create clique_id".into(),
            ));
        };
        let mut members = vec![target_user_id, new_user_id];
        if let Some(r) = right_neighbor {
            members.push(r);
        }
        let params: Vec<Value> = std::iter::once(Value::from(cid))
            .chain(members.iter().map(|&u| Value::from(u)))
            .collect();
        let placeholders = std::iter::repeat("?")
            .take(members.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "UPDATE clique_links SET clique_id = ? WHERE user_id IN ({})",
            placeholders
        );
        may_print!("SQL: {sql:?}  PARAMS: {params:?}");
        tx.exec_drop(&sql, params).await?;
        tx.commit().await?;
        let full_members = self.fetch_clique_via_cte(target_user_id).await?;
        may_print!("full_members: {full_members:?}, cid: {cid}");
        self.update_single_snapshot(cid, &full_members).await?;
        Ok(())
    }
    pub async fn fetch_clique_members_data(
        &self,
        user_ids: Vec<i64>,
    ) -> Result<Vec<ForFetchClique>, MysqlRepoError> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut conn = self.pool.get_conn().await?;
        let placeholders = user_ids.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
        let query = format!(
            "SELECT user_id, full_name, isVerified, COALESCE(profile_picture, '') 
         FROM users 
         WHERE user_id IN ({})",
            placeholders
        );

        let rows: Vec<(i64, String, bool, String)> = conn.exec(query, user_ids).await?;

        let members = rows
            .into_iter()
            .map(|(user_id, name, is_verified, profile_picture)| ForFetchClique {
                user_id,
                name,
                is_verified,
                profile_picture,
            })
            .collect();

        Ok(members)
    }
}
fn generate_otp(phone_number: &str) -> String {
    let secret_key = "the_secret_key";
    let data = format!("{}{}", phone_number, secret_key);
    let mut hasher = Sha256::new();
    hasher.update(data.as_bytes());
    let hash = hasher.finalize();
    let otp = u64::from_be_bytes(hash[..8].try_into().unwrap()) % 1000000;
    format!("{:06}", otp)
}
fn generate_jwt(user_id: i64, duration: Option<i64>) -> Result<String, TokenError> {
    let new_duration = if duration == None {
        10
    } else {
        duration.unwrap()
    };
    let jwt_exp = Utc::now()
        .checked_add_signed(Duration::minutes(new_duration))
        .expect("Failed to calculate expiration")
        .timestamp();

    let claims = Claims {
        sub: user_id,
        exp: jwt_exp as usize,
    };

    let jwt_secret = env::var(JWT).expect("Provide a jwt secret");
    let jwt = jsonwebtoken::encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(jwt_secret.as_bytes()),
    )
    .map_err(|e| TokenError::TokenGenerationError(e.to_string()))?;

    Ok(jwt)
}
async fn fresh_repo() -> MysqlRepo {
    let url = env::var("MYSQL_URL").expect("set MYSQL_TEST_URL before running tests");
    let repo = MysqlRepo::new(&url).await.unwrap();
    let mut conn = repo.pool.get_conn().await.unwrap();
    conn.query_drop("DROP TABLE IF EXISTS clique_links")
        .await
        .unwrap();
    conn.query_drop("DROP TABLE IF EXISTS clique_snapshots")
        .await
        .unwrap();
    ensure_clique_snapshots_table(&repo.pool).await.unwrap();
    ensure_clique_links_table(&repo.pool).await.unwrap();
    repo
}

#[tokio::test]
async fn two_person_join_then_leave_dissolves() {
    dotenv().ok();
    let repo = fresh_repo().await;
    let mut conn: Conn = repo.pool.get_conn().await.unwrap();
    conn.query_drop(
        "INSERT IGNORE INTO users (user_id, phone_number) VALUES
         (101,'+10000000001'), (102,'+10000000002')",
    )
    .await
    .unwrap();
    repo.heal_open_chains_only().await.unwrap();
    match repo.accept_clique_join(101, 102).await {
        Ok(_) => (),
        Err(e) => panic!("Error: {:?}", e),
    };
    let mut snap = match repo.get_clique_snapshot(101).await {
        Ok(snap) => snap,
        Err(e) => panic!("Error: {:?}", e),
    };
    snap.sort_unstable();
    println!("snap: {:?}", snap);
    assert_eq!(snap, vec![101, 102]);
    repo.leave_clique_and_snapshot(101).await.unwrap();
    for uid in [101, 102] {
        let snap = repo.get_clique_snapshot(uid).await.unwrap();
        assert!(snap.is_empty(), "user {} still in clique {:?}", uid, snap);
    }
}

#[tokio::test]
async fn three_person_rotation() {
    dotenv().ok();
    let repo = fresh_repo().await;
    let mut conn = repo.pool.get_conn().await.unwrap();
    conn.query_drop(
        "INSERT IGNORE INTO users (user_id, phone_number) VALUES
         (201,'+20000000001'), (202,'+20000000002'), (203,'+20000000003')",
    )
    .await
    .unwrap();
    let _this = match repo.accept_clique_join(201, 202).await {
        Ok(t) => t,
        Err(e) => panic!("Error: {:?}", e),
    };
    let _this = match repo.accept_clique_join(203, 202).await {
        Ok(t) => t,
        Err(e) => panic!("Error: {:?}", e),
    };
    let snap = repo.get_clique_snapshot(202).await.unwrap();
    let mut want = vec![201, 202, 203];
    want.sort_unstable();
    let mut got = snap.clone();
    got.sort();
    assert_eq!(got, want);

    repo.leave_clique_and_snapshot(202).await.unwrap();
    let snap = repo.get_clique_snapshot(201).await.unwrap();
    assert_eq!(snap, vec![201, 203]);
}
