// src/api.rs

use crate::ai_repo::AiRepo;
use crate::models::{
    ApiInstruction, ChatRoomCategoryType, ClientConsumerGist, CommentReply, ConsumerGist,
    CreateAltGist, CustomRejectError, FetchCommentCount, FetchPpJson, Gist, GistComments, GistId,
    GistMessageType, GistMessages, LastGistPosts, MainComment, Replies, Role, StartGist,
    StartGistClient, StatusComment, StatusType, TypeField,
};
use crate::mongo_repo::fields::{LOWER_LIMIT, UPPER_LIMIT};
use crate::mongo_repo::{MongoRepo, MongoRepoError};
use crate::mysql_repo::{MysqlRepo, TokenError};
use crate::push_notifications::{truncate_with_ellipsis, MessageType, NotificationService};
use crate::storage::{MediaStorage, MimeType, StorageBranch};
use crate::structure_structs::GistChecker;
use crate::time::Instant;
use crate::websocket_endpoint::Generic;
use crate::websocket_endpoint::{ApiType, GenericJson};
use crate::websocket_endpoint::{StartGistWs, WsEndpoint};
use crate::{log_headers, may_print, KliqueStorage};
use bytes::Buf;
use chrono::{Datelike, NaiveDate, Utc};
use ffmpeg_next::{codec, format, frame, media, software};
use futures::{StreamExt, TryStreamExt};
use futures_util::stream::unfold;
use log::Level::Debug;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, DateTime};
use mongodb::error::Error;
use rand::prelude::{SliceRandom, StdRng};
use rand::{Rng, SeedableRng};
use reqwest::{Client, Response};
use seahash::hash;
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::convert::Infallible;
use std::fs::{self};
use std::io::Write;
use std::str::FromStr;
use std::sync::Arc;
use tempfile::{Builder, NamedTempFile};
use uuid::Uuid;
use warp::filters::multipart::FormData;
use warp::http::StatusCode;
use warp::reply::{self, with_status, Reply};
use warp::reply::{json, Json, WithStatus};
use crate::log_file::log_to_file;

macro_rules! unfold {
    ($expr:expr, $err_msg:expr) => {
        match $expr {
            Ok(val) => val,
            Err(_) => return return_error(Some($err_msg)),
        }
    };
    ($expr:expr) => {
        match $expr {
            Ok(val) => val,
            Err(_) => return return_error(None),
        }
    };
}
macro_rules! plain_unfold {
    ($expr:expr, $err_msg:expr) => {
        match $expr {
            Ok(val) => val,
            Err(_) => return Err($err_msg.to_string()),
        }
    };
}
macro_rules! unfurl {
    ($expr:expr) => {
        match $expr {
            Some(val) => val,
            None => return return_error(Some("None was found for this request")),
        }
    };
}
macro_rules! plain_unfurl {
    ($expr:expr) => {
        match $expr {
            Some(val) => val,
            None => return Err("None was found for this request".to_string()),
        }
    };
}
fn string_to_i64<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s: String = String::deserialize(deserializer)?;
    s.parse::<i64>().map_err(serde::de::Error::custom)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpvoteParams {
    pub comment_id: String,
    pub gist_id: String,
    #[serde(deserialize_with = "string_to_i64")]
    pub user_id: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchMyGistsRequest {
    pub user_id: i64,
    pub send_long: Option<bool>,
}
impl FetchMyGistsRequest {
    pub fn fetch_i64(&self) -> i64 {
        self.user_id
    }
}
#[derive(Debug, Serialize)]
pub struct FetchGistsResponse {
    pub success: bool,
    pub gists: Option<Vec<ConsumerGist>>,
    pub message: Option<String>,
}
#[derive(Debug, Serialize)]
pub struct GistsResponse {
    pub success: bool,
    pub gists: Option<Vec<ClientConsumerGist>>,
    pub message: Option<String>,
}

pub async fn handle_trending_gists(
    customer_request: FetchMyGistsRequest,
    mongo_repo: Arc<MongoRepo>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    // let customer_id = customer_request.user_id;
    // let spectated_user_ids = match mysql_repo.fetch_spectated_users(customer_id).await {
    //     Ok(ids) => ids,
    //     Err(_) => {
    //         return Ok(with_status(
    //             reply::json(&FetchGistsResponse {
    //                 success: false,
    //                 gists: None,
    //                 message: Some("Error fetching spectated users.".to_string()),
    //             }),
    //             StatusCode::INTERNAL_SERVER_ERROR,
    //         ));
    //     }
    // };
    //
    // let (gist_ids, candidate_list) = match mongo_repo
    //     .fetch_gists_by_user_ids_and_key(spectated_user_ids)
    //     .await
    // {
    //     Ok(result) => result,
    //     Err(_) => {
    //         return Ok(with_status(
    //             reply::json(&FetchGistsResponse {
    //                 success: false,
    //                 gists: None,
    //                 message: Some("Error fetching gists by user IDs.".to_string()),
    //             }),
    //             StatusCode::INTERNAL_SERVER_ERROR,
    //         ));
    //     }
    // };
    //
    // let key = match mongo_repo.fetch_latest_key().await {
    //     Ok(candidate_thing) => candidate_thing.key,
    //     Err(_e) => {
    //         return Ok(with_status(
    //             reply::json(&FetchGistsResponse {
    //                 success: false,
    //                 gists: None,
    //                 message: Some("Error fetching gists by user IDs.".to_string()),
    //             }),
    //             StatusCode::INTERNAL_SERVER_ERROR,
    //         ));
    //     }
    // };
    // let spacers = generate_personalized_spacers(customer_id, key);
    //
    // let mut selected_gists = Vec::new();
    // let mut index = 0;
    //
    // for &spacer in spacers.iter() {
    //     if index < candidate_list.len() {
    //         selected_gists.push(candidate_list[index].clone());
    //         index += spacer;
    //     } else {
    //         break;
    //     }
    // }
    //
    // let mut final_gists = selected_gists.clone();
    // let reversed_gist_ids: Vec<ObjectId> = gist_ids.into_iter().rev().collect();
    //
    // let mut insert_index = 0;
    // for gist_id in reversed_gist_ids {
    //     if insert_index < final_gists.len() {
    //         final_gists.insert(insert_index + 1, gist_id);
    //         insert_index += 2;
    //     } else {
    //         break;
    //     }
    // }
    //
    // let all_gist_ids: Vec<ObjectId> = final_gists.iter().cloned().collect();
    // let mut gists_response = Vec::new();
    //
    // if !all_gist_ids.is_empty() {
    //     match mongo_repo.fetch_gists_by_object_id(all_gist_ids).await {
    //         Ok(gists) => {
    //             match process_gist_processing(
    //                 mysql_repo,
    //                 customer_request.send_long,
    //                 gists,
    //                 mongo_repo,
    //                 &mut gists_response,
    //             )
    //             .await
    //             {
    //                 Ok(_) => {}
    //                 Err(e) => {
    //                     return Ok(with_status(
    //                         reply::json(&FetchGistsResponse {
    //                             success: false,
    //                             gists: None,
    //                             message: Some(e.to_string()),
    //                         }),
    //                         StatusCode::INTERNAL_SERVER_ERROR,
    //                     ));
    //                 }
    //             }
    //         }
    //         Err(_) => {
    //             return Ok(with_status(
    //                 reply::json(&FetchGistsResponse {
    //                     success: false,
    //                     gists: None,
    //                     message: Some("Error collecting gists.".to_string()),
    //                 }),
    //                 StatusCode::INTERNAL_SERVER_ERROR,
    //             ));
    //         }
    //     }
    // }
    //
    // if gists_response.len() > 50 {
    //     gists_response.truncate(50);
    // }
    // shuffle_gists(
    //     &mut gists_response,
    //     generate_seed_for_final_gist_shuffle(customer_id),
    // );
    //
    // Ok(with_status(
    //     reply::json(&json!({
    //         "success": true,
    //         "gists": gists_response,
    //         "message": null,
    //     })),
    //     StatusCode::OK,
    // ))
    // 1) Decide how many gists to fetch (default 50 if not provided)
    let limit = 50;

    // 2) Fetch the latest gists, sorted newest→oldest
    let gists = match mongo_repo.fetch_latest_gists(Some(limit as i64)).await {
        Ok(list) => list,
        Err(e) => {
            return Ok(with_status(
                reply::json(&FetchGistsResponse {
                    success: false,
                    gists: None,
                    message: Some("Error fetching latest gists.".to_string()),
                }),
                StatusCode::INTERNAL_SERVER_ERROR,
            ));
        }
    };
    
    let mut gists_response = Vec::new();
    if let Err(e) = process_gist_processing(
        mysql_repo.clone(),
        customer_request.send_long,
        gists,
        mongo_repo.clone(),
        &mut gists_response,
    )
        .await
    {
        return Ok(with_status(
            reply::json(&FetchGistsResponse {
                success: false,
                gists: None,
                message: Some(e.to_string()),
            }),
            StatusCode::INTERNAL_SERVER_ERROR,
        ));
    }

    if gists_response.len() > limit as usize {
        gists_response.truncate(limit as usize);
    }
    Ok(with_status(
        reply::json(&json!({
            "success": true,
            "gists": gists_response,
            "message": null,
        })),
        StatusCode::OK,
    ))
}

pub async fn handle_text_status(
    user_id: i64,
    json: Value,
    mongo_repo: Arc<MongoRepo>,
) -> Result<impl Reply, Infallible> {
    let text = json
        .get("theText")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if user_id == 0 || text.is_empty() {
        return Ok(warp::reply::with_status(
            "Invalid request: 'userId' is missing or invalid, or 'theText' is missing or empty",
            StatusCode::CONFLICT,
        ));
    }
    let timestamp = DateTime::now();
    let id = ObjectId::new();
    match mongo_repo
        .insert_status(
            user_id,
            text.to_string(),
            StatusType::Text,
            timestamp,
            id,
            None,
        )
        .await
    {
        Ok(_) => Ok(warp::reply::with_status(
            "Status inserted successfully",
            StatusCode::OK,
        )),
        Err(_) => Ok(warp::reply::with_status(
            "Status not inserted successfully",
            StatusCode::CONFLICT,
        )),
    }
}
pub async fn handle_image_status(
    user_id: i64,
    headers: warp::http::HeaderMap,
    mut form: FormData,
    mongo_repo: Arc<MongoRepo>,
    storage: Arc<KliqueStorage>,
) -> Result<impl warp::Reply, Infallible> {
    log_headers(headers);
    may_print!("Receiving multipart form data...");
    let mut byte_array = None;

    while let Some(part_result) = form.next().await {
        match part_result {
            Ok(part) => {
                may_print!("Received part: {}", part.name());
                match part.name() {
                    "userId" => {}
                    "file" => {
                        if let Ok(data) = part
                            .stream()
                            .try_fold(Vec::new(), |mut acc, chunk| async move {
                                acc.extend_from_slice(chunk.chunk());
                                Ok(acc)
                            })
                            .await
                        {
                            byte_array = Some(data);
                        }
                    }
                    _ => {}
                }
            }
            Err(e) => {
                may_print!("Error collecting form part: {}", e);
                return Ok(warp::reply::with_status(
                    "Invalid request: Failed to parse multipart data",
                    StatusCode::BAD_REQUEST,
                ));
            }
        }
    }

    if byte_array.is_none() {
        return Ok(with_status(
            "Invalid request: Missing 'userId' or 'file'",
            StatusCode::BAD_REQUEST,
        ));
    }
    let byte_array = byte_array.unwrap();

    may_print!("Byte array length: {}", byte_array.len());

    let timestamp = DateTime::now();
    let id = ObjectId::new();
    let file_name = format!("Status_{}_{}.jpg", id, timestamp.timestamp_millis());

    match storage
        .save(
            StorageBranch::StatusMedia,
            byte_array,
            &file_name,
            Some(MimeType::ImageJpeg),
        )
        .await
    {
        Ok(file_url) => {
            may_print!("File saved successfully at {}", file_url);

            match mongo_repo
                .insert_status(user_id, file_url, StatusType::Image, timestamp, id, None)
                .await
            {
                Ok(_) => Ok(warp::reply::with_status(
                    "Status inserted successfully",
                    warp::http::StatusCode::OK,
                )),
                Err(e) => {
                    may_print!("Failed to insert status into MongoDB: {:?}", e);
                    Ok(warp::reply::with_status(
                        "Status not inserted successfully",
                        warp::http::StatusCode::CONFLICT,
                    ))
                }
            }
        }
        Err(e) => {
            may_print!("Failed to save file to storage: {:?}", e);
            Ok(warp::reply::with_status(
                "Status not inserted successfully",
                warp::http::StatusCode::CONFLICT,
            ))
        }
    }
}
pub async fn handle_audio_status(
    user_id: i64,
    headers: warp::http::HeaderMap,
    mut form: FormData,
    mongo_repo: Arc<MongoRepo>,
    storage: Arc<KliqueStorage>,
) -> Result<impl warp::Reply, Infallible> {
    log_headers(headers);
    may_print!("Receiving multipart form data for audio...");
    let mut byte_array = None;

    while let Some(part_result) = form.next().await {
        match part_result {
            Ok(part) => {
                may_print!("Received part: {}", part.name());
                match part.name() {
                    "userId" => {}
                    "file" => {
                        if let Ok(data) = part
                            .stream()
                            .try_fold(Vec::new(), |mut acc, chunk| async move {
                                acc.extend_from_slice(chunk.chunk());
                                Ok(acc)
                            })
                            .await
                        {
                            byte_array = Some(data);
                        }
                    }
                    _ => {}
                }
            }
            Err(e) => {
                may_print!("Error collecting form part: {}", e);
                return Ok(warp::reply::with_status(
                    "Invalid request: Failed to parse multipart data",
                    StatusCode::BAD_REQUEST,
                ));
            }
        }
    }

    if byte_array.is_none() {
        return Ok(with_status(
            "Invalid request: Missing 'userId' or 'file'",
            StatusCode::BAD_REQUEST,
        ));
    }
    let byte_array = byte_array.unwrap();

    may_print!("Byte array length: {}", byte_array.len());

    let timestamp = DateTime::now();
    let id = ObjectId::new();
    let file_name = format!("Status_{}_{}.m4a", id, timestamp.timestamp_millis());

    // Save the file to storage
    if let Ok(file_url) = storage
        .save(
            StorageBranch::StatusMedia,
            byte_array,
            &file_name,
            Some(MimeType::AudioMp3),
        )
        .await
    {
        may_print!("Audio file saved successfully at {}", file_url);

        // Insert the status metadata into MongoDB
        match mongo_repo
            .insert_status(user_id, file_url, StatusType::Audio, timestamp, id, None)
            .await
        {
            Ok(_) => Ok(warp::reply::with_status(
                "Audio status inserted successfully",
                warp::http::StatusCode::OK,
            )),
            Err(_) => Ok(warp::reply::with_status(
                "Audio status not inserted successfully",
                warp::http::StatusCode::CONFLICT,
            )),
        }
    } else {
        may_print!("Failed to save audio file to storage");
        Ok(warp::reply::with_status(
            "Audio status not inserted successfully",
            warp::http::StatusCode::CONFLICT,
        ))
    }
}
pub async fn handle_video_status(
    user_id: i64,
    mut form: FormData,
    mongo_repo: Arc<MongoRepo>,
    storage: Arc<KliqueStorage>,
) -> Result<impl Reply, Infallible> {
    may_print!("Receiving multipart form data for video...");
    let mut byte_array = None;

    while let Some(part_result) = form.next().await {
        match part_result {
            Ok(part) => match part.name() {
                "userId" => {}
                "file" => {
                    if let Ok(data) = part
                        .stream()
                        .try_fold(Vec::new(), |mut acc, chunk| async move {
                            acc.extend_from_slice(chunk.chunk());
                            Ok(acc)
                        })
                        .await
                    {
                        byte_array = Some(data);
                    }
                }
                _ => {}
            },
            Err(_) => {
                return Ok(warp::reply::with_status(
                    "Invalid request: Failed to parse multipart data",
                    StatusCode::BAD_REQUEST,
                ));
            }
        }
    }

    let byte_array = match byte_array {
        Some(data) => data,
        None => {
            return Ok(warp::reply::with_status(
                "Missing 'file'",
                StatusCode::BAD_REQUEST,
            ));
        }
    };

    may_print!("Byte array length: {}", byte_array.len());

    let mut temp_video = NamedTempFile::new().expect("Failed to create temp video file");
    temp_video
        .write_all(&byte_array)
        .expect("Failed to write to temp video file");

    let temp_thumbnail = Builder::new()
        .suffix(".jpg")
        .tempfile()
        .expect("Failed to create temp thumbnail file");

    let thumbnail_path = temp_thumbnail.path().to_str().unwrap();

    if let Err(e) = extract_thumbnail(temp_video.path().to_str().unwrap(), thumbnail_path) {
        may_print!("Failed to generate thumbnail: {}", e);
        return Ok(warp::reply::with_status(
            "Failed to generate thumbnail",
            StatusCode::CONFLICT,
        ));
    }

    let thumbnail_bytes = match fs::read(temp_thumbnail.path()) {
        Ok(bytes) => bytes,
        Err(_) => {
            return Ok(warp::reply::with_status(
                "Failed to read generated thumbnail",
                StatusCode::CONFLICT,
            ));
        }
    };

    let timestamp = DateTime::now();
    let id = ObjectId::new();
    let file_name = format!("Status_{}_{}.mp4", id, timestamp.timestamp_millis());
    let thumbnail_file_name = format!("videoThumbnail_{}_{}.jpg", id, timestamp.timestamp_millis());

    let file_url = match storage
        .save(
            StorageBranch::StatusMedia,
            byte_array,
            &file_name,
            Some(MimeType::VideoMp4),
        )
        .await
    {
        Ok(url) => url,
        Err(_) => {
            return Ok(warp::reply::with_status(
                "Failed to save video file to storage",
                StatusCode::CONFLICT,
            ));
        }
    };

    let thumbnail_url = match storage
        .save(
            StorageBranch::StatusVideoThumbnail,
            thumbnail_bytes,
            &thumbnail_file_name,
            Some(MimeType::ImageJpeg),
        )
        .await
    {
        Ok(url) => url,
        Err(_) => {
            return Ok(warp::reply::with_status(
                "Failed to save thumbnail to storage",
                StatusCode::CONFLICT,
            ));
        }
    };

    may_print!(
        "Video file saved at {} and thumbnail at {}",
        file_url,
        thumbnail_url
    );

    match mongo_repo
        .insert_status(
            user_id,
            file_url,
            StatusType::Video,
            timestamp,
            id,
            Some(thumbnail_url),
        )
        .await
    {
        Ok(_) => Ok(warp::reply::with_status(
            "Video status inserted successfully",
            StatusCode::OK,
        )),
        Err(_) => Ok(warp::reply::with_status(
            "Failed to insert video status into database",
            StatusCode::CONFLICT,
        )),
    }
}

fn extract_thumbnail(
    video_path: &str,
    thumbnail_path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    ffmpeg_next::init()?;

    let mut ictx = format::input(video_path)?;

    let input = ictx
        .streams()
        .best(media::Type::Video)
        .ok_or("No video stream found")?;

    let video_stream_index = input.index();

    let mut decoder = codec::context::Context::from_parameters(input.parameters())?
        .decoder()
        .video()?;
    may_print!("Pixel Format: {:?}", decoder.format());
    let mut scaler = software::scaling::Context::get(
        decoder.format(),
        decoder.width(),
        decoder.height(),
        ffmpeg_next::format::Pixel::RGB24,
        decoder.width(),
        decoder.height(),
        software::scaling::flag::Flags::BICUBIC,
    )?;

    let mut frame = frame::Video::empty();
    for (stream, packet) in ictx.packets() {
        if stream.index() == video_stream_index {
            decoder.send_packet(&packet)?;

            while let Ok(_) = decoder.receive_frame(&mut frame) {
                let mut rgb_frame = frame::Video::empty();
                scaler.run(&frame, &mut rgb_frame)?;
                may_print!(
                    "Frame size: {}x{}, Data size: {}",
                    rgb_frame.width(),
                    rgb_frame.height(),
                    rgb_frame.data(0).len()
                );

                let image = image::RgbImage::from_raw(
                    rgb_frame.width(),
                    rgb_frame.height(),
                    rgb_frame.data(0).to_vec(),
                )
                .ok_or("Failed to create image")?;
                image.save(thumbnail_path)?;

                may_print!("Thumbnail saved successfully to {}", thumbnail_path);
                return Ok(());
            }
        }
    }

    // Flush the decoder to handle remaining frames
    decoder.send_eof()?;
    while decoder.receive_frame(&mut frame).is_ok() {
        may_print!("Processing remaining frames...")
    }

    Err("Failed to generate a thumbnail".into())
}
pub async fn handle_send_status_comment(
    user_id: i64,
    json: Value,
    mongo_repo: Arc<MongoRepo>,
    mysql_repo: Arc<MysqlRepo>,
    notification: Arc<NotificationService>,
) -> Result<impl Reply, Infallible> {
    let post_id = json
        .get("postId")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let replying_to_id = json.get("replyingToId").and_then(Value::as_i64);
    let replying_to = json
        .get("replyingTo")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let comment_text = json
        .get("commentText")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let my_name = match mysql_repo.fetch_full_name(user_id).await {
        Ok(Some(name)) => name,
        Ok(None) => {
            return Ok(warp::reply::with_status(
                "Failed to fetch full name",
                StatusCode::CONFLICT,
            ))
        }
        Err(_e) => {
            return Ok(warp::reply::with_status(
                "Failed to add comment because of error fetching name",
                StatusCode::CONFLICT,
            ))
        }
    };

    let new_comment = StatusComment {
        name: my_name.clone(),
        customer_id: user_id,
        text: comment_text.to_string(),
        created_at: DateTime::now(),
        replying_to_id,
        replying_to,
    };
    let result = mongo_repo.insert_status_comment(post_id, new_comment).await;

    match result {
        Ok(_) => {
            let notification_text =
                format!("{}: {}", &my_name, truncate_with_ellipsis(comment_text));
            if let Some(id) = replying_to_id {
                may_print!("This isn't being called???");
                notification
                    .send_notification(
                        id,
                        MessageType::DoingsCommentReply,
                        &notification_text,
                        None,
                    )
                    .await;
            } else {
                may_print!("else branch");
                let post_id_to_object = ObjectId::from_str(post_id).unwrap_or_else(|e| {
                    may_print!("Error converting post_id to object_id: {}", e);
                    ObjectId::new()
                });
                let bio_user = match mongo_repo
                    .fetch_user_id_by_status_post_id(post_id_to_object)
                    .await
                {
                    Ok(id) => {
                        may_print!("Some id");
                        id
                    }
                    Err(_) => {
                        may_print!("None");
                        None
                    }
                };
                if let Some(id) = bio_user {
                    may_print!("Some bio user");
                    notification
                        .send_notification(id, MessageType::DoingsComment, &notification_text, None)
                        .await;
                } else {
                    may_print!("No bio user");
                }
            }
            Ok(warp::reply::with_status(
                "Comment added successfully",
                StatusCode::OK,
            ))
        }
        Err(_) => Ok(warp::reply::with_status(
            "Failed to add comment",
            StatusCode::CONFLICT,
        )),
    }
}
pub async fn fetch_comments_handler(
    repo: &MongoRepo,
    post_id: String,
) -> Result<warp::reply::WithStatus<warp::reply::Json>, Infallible> {
    match repo.fetch_status_comments(&post_id).await {
        Ok(comments) => {
            let response = json!({
                "postId": post_id,
                "comments": comments
            });
            Ok(with_status(warp::reply::json(&response), StatusCode::OK))
        }
        Err(_) => {
            let error_response = json!({
                "error": "Failed to fetch comments"
            });
            Ok(with_status(
                warp::reply::json(&error_response),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn handle_my_gists(
    customer_id: FetchMyGistsRequest,
    mongo_repo: Arc<MongoRepo>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    match mongo_repo
        .find_my_gists(
            customer_id.fetch_i64(),
            mysql_repo,
            !customer_id.send_long.is_none(),
        )
        .await
    {
        Ok(gists) => Ok(with_status(
            reply::json(&GistsResponse {
                success: true,
                gists: Some(gists),
                message: None,
            }),
            StatusCode::OK,
        )),
        Err(_err) => Ok(with_status(
            reply::json(&FetchGistsResponse {
                success: false,
                gists: None,
                message: Some("Failed to fetch gists.".to_string()),
            }),
            StatusCode::INTERNAL_SERVER_ERROR,
        )),
    }
}
pub async fn handle_main_comment(
    user_id: i64,
    main_comment: MainComment,
    mongo_repo: Arc<MongoRepo>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let gist_id = match GistId::parse_str(&main_comment.gist_id.to_string()) {
        Ok(id) => id,
        Err(e) => {
            let error_message = format!("Invalid gist ID: {}", e);
            may_print!("{}", error_message); // Log the error
            return Ok(reply::with_status(
                reply::json(&serde_json::json!({ "error": error_message })),
                StatusCode::BAD_REQUEST,
            ));
        }
    };

    let new_comment = GistComments {
        comment_id: main_comment.comment_id.clone(),
        comment: main_comment.comment.clone(),
        gist_id,
        user_id,
        replies: Vec::new(),
        timestamp: DateTime::now(),
        up_votes: 0,
        upvoted_by: Vec::new(),
    };
    match mongo_repo.insert_gist_comment(new_comment).await {
        Ok(_) => Ok(reply::with_status(
            reply::json(&"Main comment added successfully"),
            StatusCode::OK,
        )),
        Err(e) => {
            let error_message = format!("Database error: {}", e);
            may_print!("{}", error_message); // Log the error
            Ok(reply::with_status(
                reply::json(&serde_json::json!({ "error": error_message })),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn handle_comment_reply(
    user_id: i64,
    comment_reply: CommentReply,
    mongo_repo: Arc<MongoRepo>,
    notification: Arc<NotificationService>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let reply_id = comment_reply
        .comment_reply_id
        .clone()
        .unwrap_or_else(generate_uuid);

    let gist_id = match GistId::parse_str(&comment_reply.gist_id) {
        Ok(id) => id,
        Err(e) => {
            let error_message = format!("Invalid gist ID: {}", e);
            may_print!("{}", error_message);
            return Ok(reply::with_status(
                reply::json(&serde_json::json!({ "error": error_message })),
                StatusCode::BAD_REQUEST,
            ));
        }
    };

    let reply = Replies {
        reply_id: reply_id.clone(),
        comment: comment_reply.comment.clone(),
        user_id,
        timestamp: DateTime::now(),
        gist_id: gist_id.clone(),
    };
    let original_comment = match mongo_repo
        .get_gist_comment_by_id(&comment_reply.comment_id, &gist_id)
        .await
    {
        Ok(Some(comment)) => comment,
        Ok(None) => {
            let error_message = "Original comment not found".to_string();
            may_print!("{}", error_message);
            return Ok(reply::with_status(
                reply::json(&serde_json::json!({ "error": error_message })),
                StatusCode::NOT_FOUND,
            ));
        }
        Err(e) => {
            let error_message = format!("Failed to fetch original comment: {}", e);
            may_print!("{}", error_message);
            return Ok(reply::with_status(
                reply::json(&serde_json::json!({ "error": error_message })),
                StatusCode::INTERNAL_SERVER_ERROR,
            ));
        }
    };
    let original_user_id = original_comment.user_id;
    match mongo_repo
        .add_reply_to_gist_comment(comment_reply.comment_id.clone(), reply, gist_id.clone())
        .await
    {
        Ok(_) => {
            let truncated_msg = truncate_with_ellipsis(&comment_reply.comment);
            notification
                .send_notification(
                    original_user_id,
                    MessageType::GistCommentReply {
                        reply_id: reply_id.clone(),
                        gist_id: gist_id.to_hex(),
                        comment_id: comment_reply.comment_id,
                    },
                    &truncated_msg,
                    None,
                )
                .await;
            Ok(reply::with_status(
                reply::json(&"Reply added successfully"),
                StatusCode::OK,
            ))
        }
        Err(e) => {
            let error_message = format!("Failed to add reply to comment: {}", e);
            may_print!("{}", error_message);
            Ok(reply::with_status(
                reply::json(&serde_json::json!({ "error": error_message })),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}

fn generate_uuid() -> String {
    let uuid = Uuid::new_v4();
    return uuid.to_string();
}
pub async fn handle_fetch_gist_comment(
    gist_id: String,
    mongo_repo: Arc<MongoRepo>,
    mysql_repo: Arc<MysqlRepo>,
    loading_more: bool,
    last_comment_id: Option<String>,
    user_id: i64,
) -> Result<impl warp::Reply, warp::Rejection> {
    let gist_id_object = match GistId::parse_str(&gist_id) {
        Ok(id) => id,
        Err(_) => {
            return Err(warp::reject::custom(CustomRejectError {
                _message: "Invalid gist ID".to_string(),
            }));
        }
    };

    let comments = match mongo_repo
        .fetch_recent_gist_comments_with_up_votes(
            &gist_id_object,
            user_id,
            loading_more,
            last_comment_id,
        )
        .await
    {
        Ok(comments) => comments,
        Err(e) => {
            return Err(warp::reject::custom(CustomRejectError {
                _message: format!("Failed to fetch gist comments: {}", e),
            }));
        }
    };

    let mut all_user_ids = Vec::new();
    for comment in &comments {
        all_user_ids.push(comment.comment.user_id);
        for reply in &comment.comment.replies {
            all_user_ids.push(reply.user_id);
        }
    }
    let full_names = match mysql_repo.fetch_full_names(all_user_ids).await {
        Ok(names) => names,
        Err(e) => {
            return Err(warp::reject::custom(CustomRejectError {
                _message: format!("Failed to fetch full names: {}", e),
            }));
        }
    };

    let comments_json: Vec<Value> = comments
        .into_iter()
        .map(|comment| {
            let replies_json: Vec<Value> = comment
                .comment
                .replies
                .into_iter()
                .map(|reply| {
                    json!({
                        "id": reply.reply_id,
                        "fullName": full_names.get(&reply.user_id).cloned().unwrap_or_default(),
                        "userId": reply.user_id,
                        "reply": reply.comment,
                    })
                })
                .collect();
            json!({
                "id": comment.comment.comment_id,
                "fullName": full_names.get(&comment.comment.user_id).cloned().unwrap_or_default(),
                "comment": comment.comment.comment,
                "userId": comment.comment.user_id,
                "replies": replies_json,
                "upVotes": comment.comment.up_votes,
                "upVotedByYou": comment.already_upvoted
            })
        })
        .collect();

    Ok(warp::reply::json(&comments_json))
}
pub async fn handle_new_upvote(
    user_id: i64,
    params: UpvoteParams,
    mongo_repo: Arc<MongoRepo>,
) -> Result<impl Reply, warp::Rejection> {
    match mongo_repo.toggle_up_votes(params, user_id).await {
        Ok(true) => {
            let response = reply::json(&"Upvotes successfully added true");
            Ok(with_status(response, StatusCode::OK))
        }
        Ok(false) => {
            let response = reply::json(&"Upvotes successfully de-added false");
            Ok(with_status(response, StatusCode::OK))
        }
        Err(e) => {
            may_print!("Error toggling upvotes: {}", e);
            let response = reply::json(&"Failed to toggle upvotes");
            Ok(with_status(response, StatusCode::INTERNAL_SERVER_ERROR))
        }
    }
}
pub async fn handle_fetch_chat_room_categories(
    query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl warp::Reply, Infallible> {
    print!("Chatroom Category called");
    if let Some(category_str) = query.get("category") {
        match ChatRoomCategoryType::from_str(category_str) {
            Some(category_type) => {
                match mysql_repo.fetch_chat_room_categories(category_type).await {
                    Ok(categories) => {
                        let json_response = warp::reply::json(&categories);
                        Ok(warp::reply::with_status(json_response, StatusCode::OK))
                    }
                    Err(_) => {
                        let error_message = warp::reply::json(&{
                            serde_json::json!({"error": "Failed to fetch categories"})
                        });
                        Ok(warp::reply::with_status(
                            error_message,
                            StatusCode::INTERNAL_SERVER_ERROR,
                        ))
                    }
                }
            }
            None => {
                let error_message = warp::reply::json(&{
                    serde_json::json!({"error": "Invalid category type provided"})
                });
                Ok(warp::reply::with_status(
                    error_message,
                    StatusCode::BAD_REQUEST,
                ))
            }
        }
    } else {
        let error_message = warp::reply::json(&{
            serde_json::json!({"error": "Missing 'category' query parameter"})
        });
        Ok(warp::reply::with_status(
            error_message,
            StatusCode::BAD_REQUEST,
        ))
    }
}
pub async fn handle_fetch_chat_room_options(
    mysql_repo: Arc<MysqlRepo>,
    category_id: i32,
) -> Result<impl warp::Reply, warp::Rejection> {
    match mysql_repo.fetch_chat_room_options(category_id).await {
        Ok(options) => {
            let json_response = warp::reply::json(&options);
            Ok(json_response)
        }
        Err(e) => Err(warp::reject::custom(CustomRejectError {
            _message: format!("Failed to fetch chat room options: {}", e),
        })),
    }
}
pub async fn fetch_profile(
    mysql_repo: Arc<MysqlRepo>,
    mongo_repo: Arc<MongoRepo>,
    bio_user_id: i64,
    spectator_user_id: i64,
) -> Result<impl Reply, Infallible> {
    may_print!("user: {}, celeb: {}", spectator_user_id, bio_user_id);
    let (seated_count, is_verified, class) = match mysql_repo
        .fetch_spectator_count_and_verification(bio_user_id)
        .await
    {
        Ok(res) => res,
        Err(_) => {
            return Ok(warp::reply::json(
                &json!({"error": "Failed to fetch spectator count"}),
            ))
        }
    };

    let is_spectator = match mysql_repo
        .is_spectator(bio_user_id, spectator_user_id)
        .await
    {
        Ok(res) => res,
        Err(_) => {
            return Ok(warp::reply::json(
                &json!({"error": "Failed to check spectator status"}),
            ))
        }
    };

    let bio_text = match mysql_repo.fetch_bio(bio_user_id).await {
        Ok(Some(bio)) => bio,
        Ok(None) => return Ok(warp::reply::json(&json!({"error": "User not found"}))),
        Err(_) => return Ok(warp::reply::json(&json!({"error": "Failed to fetch bio"}))),
    };

    let full_name = match mysql_repo.fetch_full_name(bio_user_id).await {
        Ok(Some(name)) => name,
        Ok(None) => return Ok(warp::reply::json(&json!({"error": "User not found"}))),
        Err(_) => {
            return Ok(warp::reply::json(
                &json!({"error": "Failed to fetch full name"}),
            ))
        }
    };
    let profile_picture = match mysql_repo.fetch_profile_picture(bio_user_id).await {
        Ok(Some(pic)) => pic,
        Ok(None) => "".to_string(),
        Err(_) => {
            return Ok(reply::json(
                &json!({"error": "Failed to fetch profile picture"}),
            ))
        }
    };

    let posts = match mongo_repo.fetch_posts(bio_user_id).await {
        Ok(posts) => posts
            .into_iter()
            .map(|post| {
                json!({
                    "id": post.id.to_string(),
                    "type": post.status_type.to_string(),
                    "content": post.content,
                    "thumbnail": post.thumbnail,
                    "topComments": post.comments.iter().rev().take(2).collect::<Vec<_>>(),
                    "totalComments": post.total_comments,
                    "kcLikesCount": 0
                })
            })
            .collect::<Vec<_>>(),
        Err(_) => {
            return Ok(warp::reply::json(
                &json!({"error": "Failed to fetch posts"}),
            ))
        }
    };

    let profile = json!({
        "userId": bio_user_id,
        "bioImage": profile_picture,
        "fullName": full_name,
        "bioText": bio_text,
        "posts": posts,
        "classSection": format!("Class {}", class),
        "isSpectator": is_spectator,
        "seatedCount": seated_count,
        "isVerified": is_verified
    });
    Ok(warp::reply::json(&profile))
}
pub async fn handle_leave_seat(
    user_id: i64,
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let spectator_user_id = json
        .get("enemyId")
        .and_then(Value::as_i64)
        .unwrap_or_default();

    match mysql_repo
        .remove_spectator(spectator_user_id, user_id)
        .await
    {
        Ok(_) => {
            let response = warp::reply::json(&serde_json::json!({
                "status": "success",
                "message": "Spectator removed successfully."
            }));
            Ok(with_status(response, StatusCode::OK))
        }
        Err(err) => {
            let response = warp::reply::json(&serde_json::json!({
                "status": "error",
                "message": format!("Failed to remove spectator: {}", err)
            }));
            Ok(with_status(response, StatusCode::INTERNAL_SERVER_ERROR))
        }
    }
}
pub async fn handle_take_seat(
    user_id: i64,
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let spectator_user_id = json
        .get("enemyId")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    may_print!("userId: {}, original user id: {}", spectator_user_id, user_id);

    if user_id == spectator_user_id {
        let response = warp::reply::json(&serde_json::json!({
            "status": "error",
            "message": "A user cannot follow themselves."
        }));
        return Ok(with_status(response, StatusCode::BAD_REQUEST));
    }
    
    match mysql_repo.add_spectator(spectator_user_id, user_id).await {
        Ok(_) => {
            let response = warp::reply::json(&serde_json::json!({
                "status": "success",
                "message": "Spectator added successfully."
            }));
            Ok(with_status(response, StatusCode::OK))
        }
        Err(err) => {
            let response = warp::reply::json(&serde_json::json!({
                "status": "error",
                "message": format!("Failed to add spectator: {}", err)
            }));
            Ok(with_status(response, StatusCode::INTERNAL_SERVER_ERROR))
        }
    }
}
fn generate_personalized_spacers(customer_id: i64, key: i64) -> Vec<usize> {
    let combined_seed = (customer_id ^ key) as u64;
    let mut rng = rand::rngs::StdRng::from_seed(seed_from_u64(combined_seed));
    (0..500).map(|_| rng.gen_range(1..=5)).collect()
}
fn seed_from_u64(seed: u64) -> [u8; 32] {
    let mut seed_bytes = [0u8; 32];
    seed_bytes[0..8].copy_from_slice(&seed.to_le_bytes());
    seed_bytes
}
pub async fn handle_phone_verification(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    may_print!("incoming request");
    let phone_number = json
        .get("number")
        .and_then(Value::as_str)
        .unwrap_or_default();

    let is_new = match mysql_repo.check_and_send_otp(phone_number).await {
        Ok(the_bool) => the_bool,
        Err(e) => {
            may_print!("error: {}", e);
            return Ok(with_status(
                reply::html("Error sending OTP"),
                StatusCode::BAD_GATEWAY,
            ));
        }
    };

    let response = if is_new {
        "Welcome to Klique. I can see you're a new user. Please enter the 6 digit code sent to your number below"
    } else {
        "Welcome back to Klique, enter the 6 digit code below"
    };

    Ok(with_status(reply::html(response), StatusCode::OK))
}
pub async fn check_verification_code(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let code = json.get("code").and_then(Value::as_str).unwrap_or_default();
    let number = json
        .get("phoneNumber")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if let Ok(false) = mysql_repo.verify_otp(number, code).await {
        return Ok(with_status(
            reply::html("The token was incorrect or expired"),
            StatusCode::UNAUTHORIZED,
        ));
    } else {
        Ok(with_status(reply::html("Nice!"), StatusCode::OK))
    }
}
pub async fn handle_name_check(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let name = json.get("name").and_then(Value::as_str).unwrap_or_default();
    let is_disallowed = match mysql_repo.is_disallowed_name(name).await {
        Ok(boolean) => boolean,
        Err(_e) => {
            return Ok(with_status(
                reply::html("Error verifying if name is ok"),
                StatusCode::BAD_GATEWAY,
            ))
        }
    };
    let status_code = if is_disallowed {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::OK
    };
    let response = if is_disallowed {
        "Try a different name, this name isn't allowed"
    } else {
        ""
    };
    Ok(with_status(reply::html(response), status_code))
}
pub async fn handle_complete_registration(
    json_data: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let phone_number = json_data
        .get("phoneNumber")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let name = json_data
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let gender = json_data
        .get("gender")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let birthday = json_data
        .get("birthday")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let birthday = NaiveDate::parse_from_str(birthday, "%Y-%m-%d")
        .unwrap_or(NaiveDate::from_ymd_opt(1970, 1, 1).expect("no reason"));
    let platform = json_data
        .get("platform")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let country = json_data
        .get("country")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let normalized_platform = match platform.to_lowercase().as_str() {
        "ios" => "iOS",
        "android" => "Android",
        _ => {
            let response = json!({
                "success": false,
                "message": "Invalid platform value. Accepted values are 'iOS' or 'Android'."
            });
            return Ok(with_status(reply::json(&response), StatusCode::BAD_REQUEST));
        }
    };

    let result = mysql_repo
        .get_or_create_user(
            phone_number,
            name,
            "",
            "https://storage.googleapis.com/kliquebucket/sysFiles/pink700.jpg",
            gender,
            &birthday.to_string(),
            &normalized_platform,
            country,
        )
        .await;

    match result {
        Ok((user_id, access_token, refresh_token)) => {
            let response = json!({
                "success": true,
                "message": "Registration complete",
                "userId": user_id,
                "accessToken": access_token,
                "refreshToken": refresh_token,
                "name": name
            });
            Ok(with_status(reply::json(&response), StatusCode::OK))
        }
        Err(e) => {
            may_print!("registration failure: {}", e);
            let response = json!({
                "success": false,
                "message": "Probably a glitch. Registration failed",
            });
            Ok(with_status(reply::json(&response), StatusCode::BAD_REQUEST))
        }
    }
}
pub async fn handle_bio_image_upload(
    user_id: i64,
    mut form: FormData,
    storage: Arc<KliqueStorage>,
    mysql_repo: Arc<MysqlRepo>,
    mongo_repo: Arc<MongoRepo>,
) -> Result<impl Reply, Infallible> {
    may_print!("called");
    let mut image_byte_array = None;
    let mut chat_participants: Vec<i64> = Vec::new();
    while let Some(part_result) = form.next().await {
        match part_result {
            Ok(part) => match part.name() {
                "image" => {
                    if let Ok(data) = part
                        .stream()
                        .try_fold(Vec::new(), |mut acc, chunk| async move {
                            acc.extend_from_slice(chunk.chunk());
                            Ok(acc)
                        })
                        .await
                    {
                        image_byte_array = Some(data);
                    }
                }
                "userId" => {}
                "chatParticipantIds" => {
                    if let Ok(data) = part
                        .stream()
                        .try_fold(Vec::new(), |mut acc, chunk| async move {
                            acc.extend_from_slice(chunk.chunk());
                            Ok(acc)
                        })
                        .await
                    {
                        if let Ok(ids) = String::from_utf8(data) {
                            chat_participants = ids
                                .split(',')
                                .filter_map(|id| id.trim().parse::<i64>().ok())
                                .collect();
                        }
                    }
                }
                _ => {}
            },
            Err(e) => {
                may_print!("Error collecting form part: {}", e);
                return Ok(StatusCode::BAD_REQUEST);
            }
        }
    }

    let image_byte_array = match image_byte_array {
        Some(bytes) => bytes,
        None => return Ok(StatusCode::BAD_REQUEST),
    };

    let existing_profile_picture_url = match mysql_repo.fetch_profile_picture(user_id).await {
        Ok(Some(url)) => url,
        Ok(None) => "".to_string(),
        Err(e) => {
            may_print!("Error fetching existing profile picture URL: {}", e);
            return Ok(StatusCode::BAD_GATEWAY);
        }
    };
    if !existing_profile_picture_url.is_empty() {
        if let Err(e) = storage.delete(&existing_profile_picture_url).await {
            may_print!("Error deleting existing profile picture: {}", e);
        }
    }

    let file_name = format!("{}_{}_profile_photo.jpg", user_id, Uuid::new_v4());
    let url = match storage
        .save(
            StorageBranch::ProfilePhoto,
            image_byte_array,
            &file_name,
            Some(MimeType::ImageJpeg),
        )
        .await
    {
        Ok(url) => url,
        Err(e) => {
            may_print!("Error saving new profile photo: {}", e);
            return Ok(StatusCode::BAD_GATEWAY);
        }
    };

    if let Err(e) = mongo_repo
        .add_pending_profile_updates_batch(chat_participants, user_id)
        .await
    {
        may_print!("Error adding pending profile updates: {}", e);
    }

    match mysql_repo.update_user_profile_image(user_id, &url).await {
        Ok(()) => Ok(StatusCode::OK),
        Err(e) => {
            may_print!("Error updating user profile image in database: {}", e);
            Ok(StatusCode::BAD_GATEWAY)
        }
    }
}
pub async fn handle_bio_text_upload(
    user_id: i64,
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let text = json.get("text").and_then(Value::as_str).unwrap_or_default();
    match mysql_repo.update_user_bio(user_id, text).await {
        Ok(()) => Ok(StatusCode::OK),
        Err(_e) => Ok(StatusCode::BAD_GATEWAY),
    }
}
pub async fn handle_fetch_user_full_name(
    query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let user_id = match query.get("userId") {
        Some(id) => id.parse::<i64>().ok(),
        None => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({})),
                StatusCode::BAD_REQUEST,
            ))
        }
    };

    match user_id {
        Some(user_id) => {
            if let Ok(Some(full_name)) = mysql_repo.fetch_full_name(user_id).await {
                Ok(warp::reply::with_status(
                    warp::reply::json(&json!({ "name": full_name })),
                    StatusCode::OK,
                ))
            } else {
                Ok(warp::reply::with_status(
                    warp::reply::json(&json!({})),
                    StatusCode::CONFLICT,
                ))
            }
        }
        None => Ok(warp::reply::with_status(
            warp::reply::json(&json!({})),
            StatusCode::BAD_REQUEST,
        )),
    }
}
pub async fn handle_fetch_chat_room_option_details(
    query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    // Attempt to extract and parse the `option_id` as i32 from the query parameters
    let option_id = match query
        .get("chatRoomId")
        .and_then(|id| id.parse::<i32>().ok())
    {
        Some(id) => id,
        None => {
            return Ok(warp::reply::with_status(
                json(&json!({ "error": "Invalid or missing `option_id` parameter" })),
                StatusCode::BAD_REQUEST,
            ));
        }
    };

    match mysql_repo.get_chat_room_option_by_id(option_id).await {
        Ok(Some(chat_room_option)) => Ok(with_status(json(&chat_room_option), StatusCode::OK)),
        Ok(None) => Ok(with_status(
            json(&serde_json::json!({ "error": "Chat room option not found" })),
            StatusCode::NOT_FOUND,
        )),
        Err(e) => {
            may_print!("Database error: {}", e);
            Ok(with_status(
                json(&serde_json::json!({ "error": "Internal server error" })),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn fetch_enriched_dm_list(
    user_id: i64,
    _query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
    mongo_repo: Arc<MongoRepo>,
) -> Result<impl warp::Reply, Infallible> {
    may_print!("user id {}", user_id);

    let dm_list = match mongo_repo.fetch_dm_list(user_id).await {
        Ok(dm_list) => dm_list,
        Err(_) => {
            return Ok(with_status(
                json(&json!({"error": "Failed to fetch DM list"})),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };

    let opposite_user_ids: Vec<i64> = dm_list
        .iter()
        .map(|entry| {
            if entry.user_a_id == user_id {
                entry.user_b_id
            } else {
                entry.user_a_id
            }
        })
        .collect();
    let full_names_map = match mysql_repo.fetch_full_names(opposite_user_ids.clone()).await {
        Ok(full_names) => full_names,
        Err(_) => {
            return Ok(with_status(
                json(&json!({"error": "Failed to fetch full names"})),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };

    let profile_pictures_map = match mysql_repo.fetch_profile_pictures(opposite_user_ids).await {
        Ok(profile_pictures) => profile_pictures,
        Err(_) => {
            return Ok(with_status(
                json(&json!({"error": "Failed to fetch profile pictures"})),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };

    let enriched_dm_list: Vec<Value> = dm_list
        .into_iter()
        .map(|entry| {
            let enemy_id = if entry.user_a_id == user_id {
                entry.user_b_id
            } else {
                entry.user_a_id
            };

            let full_name = full_names_map.get(&enemy_id).cloned().unwrap_or_default();
            let image_link = profile_pictures_map
                .get(&enemy_id)
                .cloned()
                .unwrap_or_default();
            let last_message_type = entry.last_message_type.as_str().to_string();
            let last_message_content = entry.last_message_content.clone();

            json!({
                "imageLink": image_link,
                "fullName": full_name,
                "enemyId": enemy_id,
                "lastMessageType": last_message_type,
                "lastMessageContent": last_message_content
            })
        })
        .collect();

    Ok(with_status(json(&enriched_dm_list), StatusCode::OK))
}
pub async fn update_gist_description_handler(
    _user_id: i64,
    json: Value,
    mongo_repo: Arc<MongoRepo>,
) -> Result<impl Reply, Infallible> {
    may_print!("called");
    let gist_id = match json.get("gistId").and_then(|id| id.as_str()) {
        Some(id) => id,
        None => {
            return Ok(warp::reply::with_status(
                "Missing 'gist_id' field",
                StatusCode::BAD_REQUEST,
            ))
        }
    };

    let description = match json.get("descriptionUpdate").and_then(|desc| desc.as_str()) {
        Some(desc) => desc.to_string(),
        None => {
            return Ok(warp::reply::with_status(
                "Missing 'description' field",
                StatusCode::BAD_REQUEST,
            ))
        }
    };
    let gist_id = match ObjectId::parse_str(gist_id) {
        Ok(id) => id,
        Err(_) => {
            return Ok(warp::reply::with_status(
                "Invalid 'gist_id' format",
                StatusCode::BAD_REQUEST,
            ))
        }
    };
    match mongo_repo
        .update_gist_description(gist_id, description)
        .await
    {
        Ok(_) => {
            may_print!("updated successfully");
            Ok(with_status(
                "Description updated successfully",
                StatusCode::OK,
            ))
        }
        Err(MongoRepoError::DocumentNotFoundError) => {
            may_print!("updated unsuccessfully");
            Ok(with_status(
                "No Gist found with the provided ID",
                StatusCode::NOT_FOUND,
            ))
        }
        Err(e) => {
            may_print!("updated unsuccessfully because of error: {}", e);
            Ok(with_status(
                "Internal Server Error",
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn search_user(
    query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let search_string = match query.get("query") {
        Some(q) => q.clone(),
        None => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({"error": "Missing 'query' parameter"})),
                StatusCode::BAD_REQUEST,
            ));
        }
    };
    match mysql_repo.fetch_users(search_string).await {
        Ok(users_json) => Ok(warp::reply::with_status(
            warp::reply::json(&users_json),
            StatusCode::OK,
        )),
        Err(e) => {
            may_print!("Error fetching users: {}", e);
            Ok(warp::reply::with_status(
                warp::reply::json(&json!({"error": "Failed to fetch users"})),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn fetch_user_details(
    user_id: i64,
    _query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    may_print!("called fetch user details called");
    let name = match mysql_repo.fetch_full_name(user_id).await {
        Ok(Some(name)) => name,
        Ok(None) => {
            return Ok(with_status(
                reply::json(&json!({ "error": "User not found" })),
                StatusCode::NOT_FOUND,
            ))
        }
        Err(_) => {
            return Ok(with_status(
                reply::json(&json!({ "error": "Database error" })),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };
    let kc_balance = match mysql_repo.fetch_klique_coin_balance(user_id).await {
        Ok(Some(balance)) => balance,
        Ok(None) => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({ "error": "No balance" })),
                warp::http::StatusCode::NOT_FOUND,
            ))
        }
        Err(_) => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({ "error": "Database error" })),
                warp::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };
    let bio = match mysql_repo.fetch_bio(user_id).await {
        Ok(Some(the_bio)) => the_bio,
        Ok(None) => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({ "error": "No bio" })),
                warp::http::StatusCode::NOT_FOUND,
            ))
        }
        Err(_) => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({ "error": "Database error" })),
                warp::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };
    let profile_image = match mysql_repo.fetch_profile_picture(user_id).await {
        Ok(Some(url)) => url,
        Ok(None) => "".to_string(),
        Err(_) => {
            return Ok(with_status(
                reply::json(&json!({ "error": "Database error" })),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };
    let phone_number = match mysql_repo.fetch_phone_number(user_id).await {
        Ok(Some(url)) => url,
        Ok(None) => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({ "error": "No number" })),
                warp::http::StatusCode::NOT_FOUND,
            ))
        }
        Err(_) => {
            return Ok(warp::reply::with_status(
                warp::reply::json(&json!({ "error": "Database error" })),
                warp::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };

    let response = json!({
        "name": name,
        "profileUrl": profile_image,
        "bio": bio,
        "kcBalance": kc_balance,
        "phoneNumber": phone_number
    });

    Ok(warp::reply::with_status(
        warp::reply::json(&response),
        warp::http::StatusCode::OK,
    ))
}
pub async fn fetch_users_by_numbers(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let numbers = json.get("numbers").and_then(|x| x.as_array()).map(|arr| {
        arr.iter()
            .filter_map(|item| item.as_str().map(|s| s.to_string())) // Convert to Vec<String>
            .collect::<Vec<String>>()
    });
    let phone_numbers = match numbers {
        Some(nums) => nums,
        None => {
            let error_response = reply::json(&serde_json::json!({
                "error": "Invalid or missing 'numbers' key"
            }));
            return Ok(with_status(error_response, StatusCode::BAD_REQUEST));
        }
    };

    match mysql_repo.get_users_by_phone_numbers(phone_numbers).await {
        Ok(users) => {
            let success_response = reply::json(&users);
            Ok(with_status(success_response, StatusCode::OK))
        }
        Err(err) => {
            let error_response = reply::json(&serde_json::json!({
                "error": "Database query failed",
                "details": err.to_string()
            }));
            Ok(with_status(
                error_response,
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn refresh_token(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    may_print!("called!");
    let user_id = json
        .get("userId")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    let provided_refresh_token = json.get("refreshToken").and_then(Value::as_str);
    may_print!(
        "provided refresh token: {}",
        provided_refresh_token.unwrap_or_default()
    );

    match mysql_repo
        .generate_tokens(user_id, provided_refresh_token)
        .await
    {
        Ok((jwt, refresh_token)) => {
            let response = json!({
                "accessToken": jwt,
                "refreshToken": refresh_token
            });
            may_print!("new refresh token: {}", refresh_token);
            Ok(warp::reply::with_status(
                warp::reply::json(&response),
                StatusCode::OK,
            ))
        }
        Err(TokenError::InvalidRefreshToken) => {
            may_print!("Invalid refresh token");
            let now = Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
            log_to_file(&format!("invalid_refresh_token, timestamp: {} : {}", now, json.to_string()));
            Ok(warp::reply::with_status(
                warp::reply::json(&"Invalid refresh token".to_string()),
                StatusCode::FORBIDDEN,
            ))
        }
        Err(TokenError::RefreshTokenNotFound) => {
            may_print!("Refresh token not found");
            Ok(warp::reply::with_status(
                warp::reply::json(&"Refresh token not found".to_string()),
                StatusCode::NOT_FOUND,
            ))
        }
        Err(TokenError::DatabaseError(err)) => {
            may_print!("Database error: {}", err);
            Ok(warp::reply::with_status(
                warp::reply::json(&format!("Database error: {}", err)),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
        Err(TokenError::TokenGenerationError(err)) => {
            may_print!("Token generation error: {}", err);
            Ok(warp::reply::with_status(
                warp::reply::json(&format!("Token generation error: {}", err)),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn get_platform_version(
    query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    may_print!("getting platform version called");
    if let Some(platform) = query.get("platform") {
        match mysql_repo.fetch_platform_version(platform).await {
            Ok(Some((minimum_version, expiration_date))) => {
                let response = serde_json::json!({
                    "minimumVersion": minimum_version,
                    "expirationDate": expiration_date
                });
                may_print!("platform {}", platform);
                Ok(warp::reply::with_status(json(&response), StatusCode::OK))
            }
            Ok(None) => {
                let response = serde_json::json!({
                    "error": "Platform not found",
                    "platform": platform
                });
                Ok(warp::reply::with_status(
                    json(&response),
                    StatusCode::NOT_FOUND,
                ))
            }
            Err(err) => {
                let response = serde_json::json!({
                    "error": "Failed to fetch platform version",
                    "details": err.to_string()
                });
                Ok(warp::reply::with_status(
                    json(&response),
                    StatusCode::INTERNAL_SERVER_ERROR,
                ))
            }
        }
    } else {
        let response = serde_json::json!({
            "error": "Missing 'platform' query parameter"
        });
        Ok(warp::reply::with_status(
            json(&response),
            StatusCode::BAD_REQUEST,
        ))
    }
}
pub async fn delete_user(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    if let Some(user_id) = json.get("userId").and_then(|id| id.as_i64()) {
        match mysql_repo.soft_delete_user(user_id).await {
            Ok(_) => {
                let response = serde_json::json!({
                    "status": "success",
                    "message": "User successfully soft deleted"
                });
                Ok(warp::reply::json(&response))
            }
            Err(e) => {
                // Handle the error
                let response = serde_json::json!({
                    "status": "error",
                    "message": format!("Failed to delete user: {}", e)
                });
                Ok(warp::reply::json(&response))
            }
        }
    } else {
        let response = serde_json::json!({
            "status": "error",
            "message": "Invalid or missing userId"
        });
        Ok(warp::reply::json(&response))
    }
}
pub async fn update_device_token(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    may_print!("device update json Value: {}", json);
    let user_id = json
        .get("userId")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    let device_token = json
        .get("token")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match mysql_repo.update_device_token(user_id, device_token).await {
        Ok(_) => Ok(with_status(reply::reply(), StatusCode::OK)),
        Err(_) => Ok(with_status(reply::reply(), StatusCode::BAD_REQUEST)),
    }
}
pub async fn get_ai_resources(
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    let ai_branch = AiRepo::return_enum(json);
    let action_result = match ai_branch.perform_action(mysql_repo).await {
        Ok(action_result) => action_result,
        Err(err) => {
            return Ok(with_status(
                reply::json(&json!(err.to_string())),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };
    Ok(action_result)
}
fn return_consumer_gist(
    gist: Gist,
    image_url: Option<String>,
    last_gist_post: Vec<LastGistPosts>,
) -> ConsumerGist {
    ConsumerGist {
        id: GistId::from(gist.id),
        topic: gist.topic,
        description: gist.description,
        started_by: gist.started_by,
        started_at: gist.started_at,
        gist_type: gist.gist_type,
        active_spectators: gist.active_spectators,
        image_url,
        last_gist_posts: Some(last_gist_post),
        post_image: gist.post_image,
        post_video: gist.post_video,
    }
}
pub async fn return_last_posts(
    gist: &GistId,
    mongo_repo: &MongoRepo,
    send_more: bool,
) -> Result<Vec<LastGistPosts>, Error> {
    let limit = if send_more { UPPER_LIMIT } else { LOWER_LIMIT };
    let result = match mongo_repo.find_previous_messages(gist, limit).await {
        Ok(result) => result,
        Err(e) => return Err(e),
    };
    let another_result = match result.try_collect::<Vec<GistMessages>>().await {
        Ok(result) => result,
        Err(e) => return Err(e),
    };
    let new_result = transform_gist_messages_to_last_posts(another_result);
    Ok(new_result)
}
pub async fn handle_interacted_posts(
    user_id: FetchMyGistsRequest,
    mongo_repo: Arc<MongoRepo>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<impl Reply, Infallible> {
    match mongo_repo
        .find_interacted_gists(user_id.user_id, mysql_repo, !user_id.send_long.is_none())
        .await
    {
        Ok(mut the_vector) => {
            the_vector.reverse();
            return_gists_response(true, Some(the_vector), None, StatusCode::OK)
        }
        Err(_e) => return_gists_response(
            false,
            None,
            Some("Failed to fetch gists".to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    }
}
fn return_gists_response(
    success: bool,
    gists: Option<Vec<ClientConsumerGist>>,
    message: Option<String>,
    status: StatusCode,
) -> Result<impl Reply, Infallible> {
    Ok(with_status(
        reply::json(&GistsResponse {
            success,
            gists,
            message,
        }),
        status,
    ))
}
fn transform_gist_messages_to_last_posts(gist_messages: Vec<GistMessages>) -> Vec<LastGistPosts> {
    let mut new_result = Vec::new();
    for gist_message in gist_messages {
        let content = match gist_message.message_type {
            GistMessageType::KText => gist_message.content,
            GistMessageType::KImage => "posted an image".to_string(),
            GistMessageType::KAudio => "posted an audio".to_string(),
            GistMessageType::KVideo => "posted a video".to_string(),
        };
        let the_instance = LastGistPosts {
            message_id: gist_message.message_id,
            name: gist_message.sender_name,
            user_id: gist_message.sender_id,
            message: content,
        };
        new_result.push(the_instance)
    }
    new_result.reverse();
    new_result
}
pub async fn new_gist_creation(
    _user_id: i64,
    instruction: ApiInstruction<StartGistClient>,
    client: Arc<Client>,
) -> Result<WithStatus<Json>, Infallible> {
    let post = instruction.data.post.clone();
    let mut response: (String, String) = fallback_topic_and_description(&post);
    process_response(&client, post, &mut response).await;
    let inner_json = StartGist {
        topic: response.0,
        description: response.1,
        post: instruction.data.post,
        gist_type: instruction.data.gist_type,
        message_id: instruction.data.message_id,
        sender_name: instruction.data.sender_name,
        invite_id: None,
        member_user_id: None,
    };
    let json_for_socket = ApiInstruction {
        r#type: instruction.r#type,
        user_id: instruction.user_id,
        data: inner_json,
    };
    let the_websocket = StartGistWs {};
    let (code, message) = unfold!(
        the_websocket
            .send_and_receive(&client, json_for_socket)
            .await
    );
    may_print!("Final response: {} {}", code, message);
    Ok(with_status(reply::json(&message), code))
}

pub async fn new_alt_creation(
    _user_id: i64,
    instruction: CreateAltGist,
    mongo_repo: Arc<MongoRepo>,
    client: Arc<Client>,
) -> Result<WithStatus<Json>, Infallible> {
    may_print!("alt creation started again");
    let post = instruction.data.post.clone();
    let mut response: (String, String) = fallback_topic_and_description(&post);

    let gist_exists = match mongo_repo
        .find_gist_by_invite(&instruction.data.invite_id)
        .await
    {
        Ok(Some(_existing_gist)) => true,
        _ => false,
    };

    if !gist_exists {
        process_response(&client, post, &mut response).await;
    } else {
        may_print!(
            "Gist already exists for invite_id, defaulting to fallback topic and description."
        );
    }

    let inner_json = StartGist {
        topic: response.0,
        description: response.1,
        post: instruction.data.post,
        gist_type: instruction.data.gist_type,
        message_id: instruction.data.message_id,
        sender_name: "sender name".to_string(),
        invite_id: Some(instruction.data.invite_id),
        member_user_id: Some(instruction.member_user_id),
    };

    let json_for_socket = ApiInstruction {
        r#type: "startAltGist".to_string(),
        user_id: instruction.user_id,
        data: inner_json,
    };
    let the_websocket = StartGistWs {};
    let (code, message) = unfold!(
        the_websocket
            .send_and_receive(&client, json_for_socket)
            .await
    );
    Ok(with_status(reply::json(&message), code))
}
pub async fn enter_gist(
    user_id: i64,
    client: Arc<Client>,
    json: Value,
) -> Result<WithStatus<Json>, Infallible> {
    may_print!("received");
    let enter_json = GenericJson {
        r#type: ApiType::EnterGist.to_string(),
        user_id,
        payload: json,
    };
    let the_websocket = Generic {};
    let (code, message) = unfold!(the_websocket.send_and_receive(&client, enter_json).await);
    Ok(with_status(reply::json(&message), code))
}
pub async fn fetch_undelivered(
    user_id: i64,
    client: Arc<Client>,
) -> Result<WithStatus<Json>, Infallible> {
    may_print!("undelivered request received");
    let fetch_json = GenericJson {
        r#type: ApiType::FetchUndeliveredPersonalMessages.to_string(),
        user_id,
        payload: json!({"empty":""}),
    };
    let the_websocket = Generic {};
    let (code, message) = unfold!(
        the_websocket.send_and_receive(&client, fetch_json).await,
        "Error"
    );
    Ok(with_status(reply::json(&message), code))
}
pub async fn acknowledgement(
    user_id: i64,
    client: Arc<Client>,
    json: Value,
) -> Result<WithStatus<Json>, Infallible> {
    may_print!("acknowledgement received");
    let ack_json = GenericJson {
        r#type: ApiType::ReceiveMessageAck.to_string(),
        user_id,
        payload: json,
    };
    let the_websocket = Generic {};
    let (code, message) = unfold!(the_websocket.send_and_receive(&client, ack_json).await);
    Ok(with_status(reply::json(&message), code))
}
async fn return_client_result(
    client: Client,
    url: String,
    json_for_socket: ApiInstruction<StartGist>,
) -> Result<Response, WithStatus<Json>> {
    match client.post(url).json(&json_for_socket).send().await {
        Ok(resp) => Ok(resp),
        Err(e) => Err(with_status(
            reply::json(&e.to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
        )),
    }
}
async fn process_client_result(
    client: Client,
    url: String,
    json_for_socket: ApiInstruction<StartGist>,
) -> Result<(StatusCode, Value), WithStatus<Json>> {
    let resp = return_client_result(client, url, json_for_socket)
        .await
        .map_err(|e| e)?;
    let code = StatusCode::from_u16(resp.status().as_u16()).unwrap();
    let message = resp.json::<Value>().await.unwrap();
    Ok((code, message))
}
/// Generates a default topic (first 4 words of the post) and uses the post as the description.
fn fallback_topic_and_description(post: &str) -> (String, String) {
    let topic = post
        .split_whitespace()
        .take(4)
        .collect::<Vec<_>>()
        .join(" ");
    let topic = if topic.is_empty() {
        "Untitled Post".to_string()
    } else {
        topic
    };
    (topic, post.to_string())
}
async fn process_response(client: &Client, post: String, response: &mut (String, String)) {
    let api_response = client
        .post("https://api.groq.com/openai/v1/chat/completions")
        .json(&json!({
            "model": "llama3-8b-8192",
            "messages": [{
                "role": "system",
                "content": "You are to extract a short topic and a medium-length description from user posts.
                The description should be roughly one or two sentences, catchy, and keep the original intent.
                If it's a question, retain the question format; if it's a statement, keep it as a statement.
                Never insert details that don't exist in the original text.
                Use a casual social media tone, not a newspaper-style tone.

                Examples:

                **Example 1 (Casual post):**
                User: \"Man, today was wild! Almost lost my phone at the beach.\"
                AI: {\"topic\": \"Close Call at the Beach\", \"description\": \"A near disaster at the beach—almost lost my phone!\"}

                **Example 2 (Question post):**
                User: \"Where can I get the best jollof rice in Lagos?\"
                AI: {\"topic\": \"Best Jollof in Lagos?\", \"description\": \"Trying to find the best jollof rice in Lagos. Any recommendations?\"}

                **Example 3 (Opinion post):**
                User: \"Electric cars are cool, but charging stations need to be everywhere.\"
                AI: {\"topic\": \"Electric Cars Need More Charging Stations\", \"description\": \"EVs are great, but we need more charging stations to make them practical everywhere.\"}

                **Example 4 (Casual Statement):**
                User: \"I can't believe how fast this year is going by.\"
                AI: {\"topic\": \"Time Flies!\", \"description\": \"This year is zooming by—can't believe how fast it's moving.\"}

                **Now process the following post in the same style. Only return valid JSON.**"
            },
            {
                "role": "user",
                "content": post
            }],
            "temperature": 1
        }))
        .bearer_auth(std::env::var("GROQ_API_KEY").unwrap_or_default())
        .send()
        .await;

    if let Ok(api_response) = api_response {
        if let Ok(json_str) = api_response.text().await {
            may_print!("json string: {}", json_str);
            if let Ok(parsed_json) = serde_json::from_str::<Value>(&json_str) {
                if let Some(ai_content_str) = parsed_json
                    .get("choices")
                    .and_then(|choices| choices.get(0))
                    .and_then(|choice| choice.get("message"))
                    .and_then(|message| message.get("content"))
                    .and_then(Value::as_str)
                {
                    if let Ok(ai_json) = serde_json::from_str::<Value>(ai_content_str) {
                        let topic = ai_json
                            .get("topic")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        let _description = ai_json
                            .get("description")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();

                        if !topic.is_empty() {
                            *response = (topic, response.1.clone());
                        } else {
                            may_print!("AI json: {}", ai_json.to_string())
                        }
                    }
                }
            }
        }
    } else {
        may_print!("there was no response");
    }
}
fn generate_seed_for_final_gist_shuffle(user_id: i64) -> u64 {
    let day_of_month = Utc::now().day();
    let seed_str = format!("{}{}", user_id, day_of_month);
    hash(seed_str.as_bytes())
}
fn shuffle_gists<T>(gists: &mut Vec<T>, seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    gists.shuffle(&mut rng);
}
pub async fn check_if_user_gist_eligible_handler(
    the_id: GistChecker,
    repo: Arc<MongoRepo>,
) -> Result<WithStatus<Json>, Infallible> {
    let user_id = the_id.user_id;
    match repo.count_user_owned_gists(user_id).await {
        Ok(count) => {
            if count >= 5 {
                let error_body = json!({
                    "error": "User has exceeded gist ownership limit. Go to My Gists or Me and hold your gists to float them so that you can make room for a new gist"
                });
                Ok(with_status(
                    json(&error_body),
                    StatusCode::UNPROCESSABLE_ENTITY,
                ))
            } else {
                let success_body = json!({
                    "eligible": true,
                    "owned_gists": count
                });
                Ok(with_status(json(&success_body), StatusCode::OK))
            }
        }
        Err(e) => {
            may_print!("Error counting user gists: {:?}", e);
            let error_body = json!({
                "error": "Internal Server Error"
            });
            Ok(with_status(
                json(&error_body),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
pub async fn handle_multi_purpose(
    incoming_json: Value,
    mongo_repo: Arc<MongoRepo>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<WithStatus<Json>, Infallible> {
    let the_type_field = incoming_json
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let the_match = match TypeField::from_str(the_type_field) {
        Ok(t) => t,
        Err(_) => return return_error(Some("type field is not valid")),
    };
    match the_match {
        TypeField::FetchUserPP => process_fetch_users_pp(incoming_json, mysql_repo).await,
        TypeField::FetchCommentsCount => {
            process_fetch_comment_count(incoming_json, mongo_repo).await
        }
    }
}
async fn process_fetch_users_pp(
    incoming_json: Value,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<WithStatus<Json>, Infallible> {
    let the_value = unfold!(serde_json::from_value::<FetchPpJson>(incoming_json));
    let the_list = unfold!(mysql_repo.fetch_profile_pictures(the_value.user_ids).await);
    let return_json = unfold!(serde_json::to_value(the_list));
    Ok(with_status(reply::json(&return_json), StatusCode::OK))
}
async fn process_fetch_comment_count(
    incoming_json: Value,
    mongo_repo: Arc<MongoRepo>,
) -> Result<WithStatus<Json>, Infallible> {
    let the_value = unfold!(serde_json::from_value::<FetchCommentCount>(incoming_json));
    let gist_id = unfold!(GistId::parse_str(&the_value.gist_id));
    let the_count = unfold!(mongo_repo.fetch_gist_comment_count(&gist_id).await);
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ReturnJson {
        comments_count: u64,
    }
    let the_return = ReturnJson {
        comments_count: the_count,
    };
    let the_json = unfold!(serde_json::to_value(the_return));
    Ok(with_status(reply::json(&the_json), StatusCode::OK))
}
fn return_error(return_value: Option<&str>) -> Result<WithStatus<Json>, Infallible> {
    may_print!("type field is wrong");
    let response = return_value.unwrap_or("Internal Server Error");
    let error_body = json!({
        "error": response
    });
    Ok(with_status(
        reply::json(&error_body),
        StatusCode::BAD_REQUEST,
    ))
}
pub async fn set_gist_background(
    user_id: i64,
    json: Value,
    mongo_repo: Arc<MongoRepo>,
) -> Result<WithStatus<Json>, Infallible> {
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct BackgroundJson {
        message_id: String,
        gist_id: String,
    }
    let json_to_struct = unfold!(serde_json::from_value::<BackgroundJson>(json));
    let role = unfurl!(unfold!(
        mongo_repo
            .find_gist_member_role(
                user_id,
                unfold!(&GistId::parse_str(&json_to_struct.gist_id))
            )
            .await
    ));
    if role == Role::Owner {
        let _gist_object = unfurl!(unfold!(
            mongo_repo
                .get_gist_by_id(unfold!(&GistId::parse_str(&json_to_struct.gist_id)))
                .await
        ));
        match mongo_repo
            .update_gist_media_from_message(&json_to_struct.message_id)
            .await
        {
            Ok(_) => Ok(with_status(reply::json(&json!({})), StatusCode::OK)),
            Err(_) => return_error(Some("error updating gist_media from message")),
        }
    } else {
        let error_body = json!({
            "error": "Internal Server Error"
        });
        Ok(with_status(
            reply::json(&error_body),
            StatusCode::INTERNAL_SERVER_ERROR,
        ))
    }
}
pub async fn process_gist_processing(
    mysql_repo: Arc<MysqlRepo>,
    customer_request: Option<bool>,
    gists: Vec<Gist>,
    mongo_repo: Arc<MongoRepo>,
    gists_response: &mut Vec<ClientConsumerGist>,
) -> Result<(), String> {
    let limit = if !customer_request.is_none() {
        UPPER_LIMIT
    } else {
        LOWER_LIMIT
    };
    let profile_photos = plain_unfold!(
        mysql_repo
            .fetch_profile_pictures(gists.clone().iter().map(|gist| gist.started_by).collect())
            .await,
        "failed to fetch profile pictures"
    );
    let gist_ids = gists
        .clone()
        .into_iter()
        .map(|gist| GistId::from(gist.id))
        .collect();
    let previous_messages = plain_unfold!(
        mongo_repo
            .fetch_multiple_previous_messages(gist_ids, limit, mysql_repo)
            .await,
        "Error fetching previous messages for the gist"
    );
    for gist in gists {
        let image_url = profile_photos.get(&gist.started_by).cloned();
        let each_gist = match previous_messages.get(&GistId::from(gist.id)).cloned() {
            Some(g) => g,
            None => continue,
        };
        let last_gist_post: Vec<LastGistPosts> = transform_gist_messages_to_last_posts(each_gist);
        let consumer_gist = return_consumer_gist(gist, image_url, last_gist_post);
        gists_response.push(ClientConsumerGist::from(consumer_gist));
    }
    Ok(())
}

pub async fn get_top_gists(
    mongo_repo: Arc<MongoRepo>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<WithStatus<Json>, Infallible> {
    let gists = unfold!(mongo_repo.fetch_top_10_gists().await);
    let mut gist_responses = Vec::new();
    let the_bool = Some(true);
    let _result =
        match process_gist_processing(mysql_repo, the_bool, gists, mongo_repo, &mut gist_responses)
            .await
        {
            Ok(_) => {}
            Err(e) => {
                return Ok(with_status(
                    reply::json(&FetchGistsResponse {
                        success: false,
                        gists: None,
                        message: Some(e.to_string()),
                    }),
                    StatusCode::INTERNAL_SERVER_ERROR,
                ));
            }
        };
    let fetch_gists_response = GistsResponse {
        success: true,
        gists: Some(gist_responses),
        message: None,
    };
    let the_final_json = serde_json::to_value(&fetch_gists_response).unwrap();
    Ok(with_status(
        warp::reply::json(&the_final_json),
        StatusCode::OK,
    ))
}
pub async fn fetch_clique_members(
    query: HashMap<String, String>,
    mysql_repo: Arc<MysqlRepo>,
) -> Result<WithStatus<Json>, Infallible> {
    let the_user = unfurl!(query.get("enemyId"));
    let the_integer = unfold!(the_user.parse::<i64>());
    let the_friends_user_ids = unfold!(
        mysql_repo.get_clique_snapshot(the_integer).await,
        "unable to get clique snapshot"
    );
    let the_struct_list = unfold!(
        mysql_repo
            .fetch_clique_members_data(the_friends_user_ids)
            .await,
        "unable to fetch clique members my repo"
    );
    let final_json = unfold!(serde_json::to_value(&the_struct_list));
    Ok(with_status(warp::reply::json(&final_json), StatusCode::OK))
}
pub async fn accept_clique_join_request(
    user_id: i64,
    json: Value,
    mysql_repo: Arc<MysqlRepo>,
    mongo_repo: Arc<MongoRepo>
) -> Result<WithStatus<Json>, Infallible> {
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct IncomingJoinRequest {
        the_user_id: i64,
    }
    let join_user_id: IncomingJoinRequest = unfold!(serde_json::from_value(json));
    let _result = unfold!(
        mysql_repo
            .accept_clique_join(join_user_id.the_user_id, user_id)
            .await,
        "issues for mysql accepting join request"
    );
    let _result = unfold!(mongo_repo.delete_clique_request(user_id, join_user_id.the_user_id).await);
    Ok(with_status(warp::reply::json(&json!({})), StatusCode::OK))
}
pub async fn request_join_clique(
    user_id: i64,
    the_json: Value,
    client: Arc<Client>,
) -> Result<WithStatus<Json>, Infallible> {
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct IncomingJson {
        user_id: i64,
    }
    let the_incoming_user_id = unfold!(serde_json::from_value::<IncomingJson>(the_json));
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct TheJson {
        to_user_id: i64,
        from_user_id: i64,
    }
    let the_outgoing_json = TheJson {
        to_user_id: the_incoming_user_id.user_id,
        from_user_id: user_id,
    };
    let the_final_json = unfold!(serde_json::to_value(&the_outgoing_json));
    let the_json = GenericJson {
        r#type: ApiType::JoinRequest.to_string(),
        user_id,
        payload: the_final_json,
    };
    let generic = Generic {};

    let (code, status) = unfold!(generic.send_and_receive(&client, the_json).await);
    Ok(with_status(warp::reply::json(&status), code))
}
#[cfg(test)]
mod api_test {
    use crate::api::new_gist_creation;
    use crate::may_print;
    use crate::models::{ApiInstruction, StartGistClient};
    use crate::Arc;
    use reqwest::Client;
    use std::time::{SystemTime, UNIX_EPOCH};
    use warp::http::StatusCode;
    use warp::hyper::body::to_bytes;
    use warp::Reply;

    #[tokio::test]
    pub async fn test_the_function() {
        dotenv::dotenv().ok();
        let inner = StartGistClient {
            gist_type: "public".to_string(),
            post: "Beautiful, sunny day in Nigeria".to_string(),
            message_id: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis()
                .to_string(),
            sender_name: "May".to_string(),
        };
        let outer = ApiInstruction {
            r#type: "startGist".to_string(),
            user_id: 3,
            data: inner,
        };
        let client = Arc::new(Client::new());
        let result = new_gist_creation(3, outer, client).await.unwrap();
        let response = result.into_response();
        let code = response.status();
        let body_bytes = to_bytes(response.into_body()).await.unwrap();
        may_print!("Raw bytes: {:?}", body_bytes);
        // Convert bytes to string
        let json_str = std::str::from_utf8(&body_bytes).unwrap();
        may_print!("Outer: {}", json_str);
        assert_eq!(StatusCode::OK, code);
    }
}
