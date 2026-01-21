#![recursion_limit = "256"]
mod ai_repo;
mod api;
mod log_file;
mod models;
mod mongo_repo;
mod mysql_repo;
mod push_notifications;
mod storage;
mod structure_structs;
mod websocket_endpoint;

use crate::api::{
    accept_clique_join_request, acknowledgement, check_if_user_gist_eligible_handler, enter_gist,
    fetch_clique_members, fetch_undelivered, get_ai_resources, get_top_gists,
    handle_interacted_posts, handle_multi_purpose, new_alt_creation, new_gist_creation,
    request_join_clique, set_gist_background,
};
use crate::models::{ApiInstruction, CreateAltGist, Gist, StartGistClient};
use crate::push_notifications::MessageType;
use api::{
    check_verification_code, delete_user, fetch_comments_handler, fetch_enriched_dm_list,
    fetch_profile, fetch_user_details, fetch_users_by_numbers, get_platform_version,
    handle_audio_status, handle_bio_image_upload, handle_bio_text_upload, handle_comment_reply,
    handle_complete_registration, handle_fetch_chat_room_categories,
    handle_fetch_chat_room_option_details, handle_fetch_chat_room_options,
    handle_fetch_gist_comment, handle_fetch_user_full_name, handle_image_status, handle_leave_seat,
    handle_main_comment, handle_my_gists, handle_name_check, handle_new_upvote,
    handle_phone_verification, handle_send_status_comment, handle_take_seat, handle_text_status,
    handle_trending_gists, handle_video_status, refresh_token, search_user, update_device_token,
    update_gist_description_handler,
};
use chrono::{Duration as ChronoDuration, Local, NaiveTime, TimeZone, Utc};
use dotenv::dotenv;
use futures::StreamExt;
use jsonwebtoken::{decode, DecodingKey, Validation};
use log::info;
use models::CustomRejectError;
use mongo_repo::MongoRepo;
use mongodb::bson::{doc, DateTime as BsonDateTime};
use mysql_async::prelude::Queryable;
use mysql_async::Pool;
use mysql_repo::{fields::JWT, Claims, MysqlRepo};
use push_notifications::{FcmApnsNotificationRepo, NotificationService};
use reqwest::Client;
use serde_json::{json, Value};
use std::env;
use std::{
    collections::HashMap, convert::Infallible, future::Future, pin::Pin, sync::Arc, time::Duration,
};
use chrono_tz::Africa::Lagos;
use chrono_tz::Tz;
use rand::prelude::SliceRandom;
use rand::thread_rng;
use storage::{MediaStorage, StorageType};
use tokio::sync::Mutex;
use tokio::time;
use warp::{http::HeaderMap, query, reject::Rejection};
use warp::{
    reply::{with_status, Reply},
    Filter,
};

type KliqueStorage = StorageType;
#[macro_export]
macro_rules! may_print {
    ($($arg:tt)*) => {
        {
            #[cfg(debug_assertions)]
            {
                println!($($arg)*);
            }
        }
    }
}
#[derive(Debug)]
enum AuthError {
    ExpiredToken,
    InvalidToken,
    MissingOrInvalidHeader,
}

impl warp::reject::Reject for AuthError {}
#[tokio::main]
async fn main() {
    dotenv().ok();
    env_logger::init();
    let mongo_uri = env::var("MONGO_URL").expect("provide Mongo url");
    let use_s3 = cfg!(not(debug_assertions));
    let the_storage = if use_s3 {
        Arc::new(StorageType::GCS(
            storage::GCSStorage::new("kliquebucket").await,
        ))
    } else {
        Arc::new(StorageType::Local(storage::LocalStorage::new(
            "http://127.0.0.1:8081",
        )))
    };
    let db_name = "klique".to_string();
    let port: u16 = 8080;
    let mysql_url = env::var("MYSQL_URL").expect("mysql must be set");
    let mongo_repo = match MongoRepo::new(&mongo_uri, &db_name).await {
        Ok(repo) => Arc::new(repo),
        Err(e) => {
            may_print!(
                "error is being returned from initializing mongo repo: {}",
                e
            );
            return;
        }
    };
    let _ = mongo_repo
        .clone()
        .create_gist_messages_timestamp_index()
        .await;
    let _ = mongo_repo.clone().create_dm_latest_messages_index().await;
    let mysql_repo = match MysqlRepo::new(&mysql_url).await {
        Ok(repo) => Arc::new(repo),
        Err(e) => {
            may_print!("Error initializing MysqlRepo: {}", e);
            return;
        }
    };
    let _ = mysql_repo.heal_open_chains_only().await;
    ensure_clique_snapshots_table(&mysql_repo.pool)
        .await
        .expect("mysql repo creation failed");
    ensure_clique_links_table(&mysql_repo.pool)
        .await
        .expect("mysql repo creation failed");
    let client = Arc::new(Client::new());
    let notification_service = NotificationService::new(
        mysql_repo.clone(),
        Arc::new(Mutex::new(FcmApnsNotificationRepo::new())),
    );
    let mongo_repo_clone = mongo_repo.clone();
    let mysql_repo_clone = mysql_repo.clone();
    let mongo_repo_2clone = mongo_repo.clone();
    let notification_service_clone = notification_service.clone();
    let jwt_env_string = env::var(JWT).expect("provide a jwt string");
    let jwt_secret = Arc::new(jwt_env_string);
    tokio::spawn(async move {
        if let Err(e) = mongo_repo_clone.generate_seed_and_fetch_candidates().await {
            may_print!("Error calling some_method on mongo_repo: {}", e);
        }
        let mut interval = time::interval(Duration::from_secs(60 * 15));
        loop {
            interval.tick().await;
            if let Err(e) = mongo_repo_clone.generate_seed_and_fetch_candidates().await {
                may_print!("Error calling some_method on mongo_repo: {}", e);
            }
        }
    });
    let storage_clone = the_storage.clone();
    let mongo_clone_repo = mongo_repo.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            if let Err(e) =
                cleanup_expired_statuses(mongo_clone_repo.clone(), storage_clone.clone()).await
            {
                may_print!("Error during cleanup: {}", e);
            }
        }
    });
    tokio::spawn(async move {
        let timezone: Tz = Lagos;
        let (hour, minute, second) = if(cfg!(debug_assertions)) { (23, 45, 0) } else {
            (20, 30, 0)
        };

        loop {
            let now_utc = Utc::now();
            let now_lagos = now_utc.with_timezone(&timezone);

            let target_time = NaiveTime::from_hms_opt(hour, minute, second).unwrap();

            // Build today's target datetime in Lagos
            let today_naive = now_lagos.date_naive().and_time(target_time);
            let today_target = timezone.from_local_datetime(&today_naive).unwrap();

            // Determine if we missed today's run time
            let next_run_at = if now_lagos.time() < target_time {
                today_target
            } else {
                let tomorrow_naive = (now_lagos + ChronoDuration::days(1))
                    .date_naive()
                    .and_time(target_time);
                timezone.from_local_datetime(&tomorrow_naive).unwrap()
            };

            let next_run_at_utc = next_run_at.with_timezone(&Utc);
            let delay = (next_run_at_utc - Utc::now()).to_std().unwrap();

            may_print!("will run in: {:?}", delay);

            let sleeper = time::sleep(delay);
            tokio::pin!(sleeper);

            tokio::select! {
            _ = &mut sleeper => {
                run_your_job(
                    notification_service_clone.clone(),
                    mysql_repo_clone.clone(),
                    mongo_repo_2clone.clone()
                ).await;
            }
            _ = tokio::signal::ctrl_c() => {
                eprintln!("👋 Stopping nightly‐job loop");
                break;
            }
        }
        }
    });
    let gists = warp::path("gists");
    let my_gists_route = gists
        .and(warp::path("my"))
        .and(warp::get())
        .and(warp::query::<api::FetchMyGistsRequest>())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_my_gists);
    let trending_gists_route = gists
        .and(warp::path("trending"))
        .and(warp::get())
        .and(warp::query::<api::FetchMyGistsRequest>())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_trending_gists);
    let main_comment_route = warp::path("mainComment")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(handle_main_comment);
    let comment_reply_route = warp::path("commentReply")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_notification(notification_service.clone()))
        .and_then(handle_comment_reply);
    let fetch_gist_comments = warp::path("fetchGistComments")
        .and(warp::get())
        .and(warp::query::<HashMap<String, String>>())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(
            |params: HashMap<String, String>,
             mongo_repo: Arc<MongoRepo>,
             mysql_repo: Arc<MysqlRepo>| async move {
                // Extract `gistId` parameter
                let gist_id = match params.get("gistId") {
                    Some(gist_id) => gist_id.to_string(),
                    None => {
                        return Err(warp::reject::custom(CustomRejectError {
                            _message: "Missing gistId parameter".to_string(),
                        }));
                    }
                };
                let loading_more = params
                    .get("loadingMore")
                    .map(|loading| loading == "true")
                    .unwrap_or(false);
                let last_comment_id = params.get("lastCommentId").cloned();
                let user_id = match params.get("userId") {
                    Some(user_id_str) => match user_id_str.parse::<i64>() {
                        Ok(user_id) => user_id,
                        Err(_) => {
                            return Err(warp::reject::custom(CustomRejectError {
                                _message: "Invalid userId parameter".to_string(),
                            }));
                        }
                    },
                    None => {
                        return Err(warp::reject::custom(CustomRejectError {
                            _message: "Missing userId parameter".to_string(),
                        }));
                    }
                };
                handle_fetch_gist_comment(
                    gist_id,
                    mongo_repo,
                    mysql_repo,
                    loading_more,
                    last_comment_id,
                    user_id,
                )
                .await
            },
        );
    let add_upvoted = warp::path("addUpVotes")
        .and(warp::get())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::query::<api::UpvoteParams>())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(handle_new_upvote);
    let fetch_chat_room_categories_route = warp::path("fetchChatRoomCategories")
        .and(warp::get())
        .and(warp::query::<HashMap<String, String>>())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_fetch_chat_room_categories);
    let fetch_chat_room_options_route = warp::path("fetchChatRoomOptions")
        .and(warp::get())
        .and(warp::query::<HashMap<String, String>>())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(
            |params: HashMap<String, String>, mysql_repo: Arc<MysqlRepo>| async move {
                let category_id = match params
                    .get("categoryId")
                    .and_then(|id| id.parse::<i32>().ok())
                {
                    Some(id) => id,
                    None => {
                        return Err(warp::reject::custom(CustomRejectError {
                            _message: "Missing or invalid categoryId parameter".to_string(),
                        }))
                    }
                };
                handle_fetch_chat_room_options(mysql_repo, category_id).await
            },
        );
    let text_status_route = warp::path("sendTextStatus")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(handle_text_status);
    let image_status_route = warp::path("sendImageStatus")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::header::headers_cloned())
        .and(warp::multipart::form().max_length(2 * 1024 * 1024))
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_storage(the_storage.clone()))
        .and_then(handle_image_status);
    let audio_status_route = warp::path("sendAudioStatus")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::header::headers_cloned())
        .and(warp::multipart::form().max_length(3 * 1024 * 1024))
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_storage(the_storage.clone()))
        .and_then(handle_audio_status);
    let video_status_route = warp::path("sendVideoStatus")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::multipart::form().max_length(5 * 1024 * 1024))
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_storage(the_storage.clone()))
        .and_then(handle_video_status);
    let send_status_comment = warp::path("sendStatusComment")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and(with_notification(notification_service.clone()))
        .and_then(handle_send_status_comment);
    let fetch_profile_route = warp::path("fetchProfile")
        .and(warp::get())
        .and(warp::query::<HashMap<String, String>>())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(|query: HashMap<String, String>, mysql_repo, mongo_repo| {
            let bio_user_id = query
                .get("bioUserId")
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            let spectator_user_id = query
                .get("spectatorUserId")
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);

            fetch_profile(mysql_repo, mongo_repo, bio_user_id, spectator_user_id)
        });
    let fetch_comments_route = warp::path("fetchStatusPostComments")
        .and(warp::get())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(warp::query::<HashMap<String, String>>())
        .and_then(
            |mongo_repo: Arc<MongoRepo>, query: HashMap<String, String>| {
                if let Some(post_id) = query.get("postId") {
                    let post_id = post_id.to_string();
                    Box::pin(async move { fetch_comments_handler(&mongo_repo, post_id).await })
                        as Pin<
                            Box<
                                dyn Future<
                                        Output = Result<
                                            warp::reply::WithStatus<warp::reply::Json>,
                                            Infallible,
                                        >,
                                    > + Send,
                            >,
                        >
                } else {
                    Box::pin(async {
                        let error_response = warp::reply::json(&json!({
                            "error": "Missing required query parameter: postId"
                        }));
                        Ok(with_status(
                            error_response,
                            warp::http::StatusCode::BAD_REQUEST,
                        ))
                    })
                        as Pin<
                            Box<
                                dyn Future<
                                        Output = Result<
                                            warp::reply::WithStatus<warp::reply::Json>,
                                            Infallible,
                                        >,
                                    > + Send,
                            >,
                        >
                }
            },
        );
    let leave_seat = warp::path("leaveSeat")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_leave_seat);
    let take_seat = warp::path("takeSeat")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_take_seat);
    let phone_number_verification = warp::path("verifyPhone")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_phone_verification);
    let verify_otp = warp::path("confirmationCode")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(check_verification_code);
    let name_verification = warp::path("nameSubmission")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_name_check);
    let final_registration = warp::path("finalizeRegistration")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_complete_registration);
    let update_bio_image = warp::path("uploadBioImage")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::multipart::form())
        .and(with_storage(the_storage.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(handle_bio_image_upload);
    let update_bio_text = warp::path("updateBioText")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_bio_text_upload);
    let fetch_the_user_full_name = warp::path("fetchUserName")
        .and(warp::get())
        .and(warp::query())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_fetch_user_full_name);
    let fetch_chatroom_details = warp::path("chatRoomDetails")
        .and(warp::get())
        .and(warp::query())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_fetch_chat_room_option_details);
    let fetch_dm_list = warp::path("fetchDmList")
        .and(warp::get())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::query())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(fetch_enriched_dm_list);
    let update_gist_description = warp::path("updateGistDescription")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(update_gist_description_handler);
    let search_klique_user = warp::path("searchUser")
        .and(warp::get())
        .and(warp::query())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(search_user);
    let fetch_user_details = warp::path("fetchUserDetails")
        .and(warp::get())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::query())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(fetch_user_details);
    let fetch_contacts = warp::path("fetchContacts")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(fetch_users_by_numbers);
    let refresh_token = warp::path("refreshToken")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(refresh_token);
    let fetch_required_version = warp::path("fetchRequiredVersion")
        .and(warp::get())
        .and(warp::query())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(get_platform_version);
    let delete_user = warp::path("deleteMyAccount")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(delete_user);
    let update_device_token = warp::path("updateDeviceToken")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(update_device_token);
    let ai_route = warp::path("ps_endpoint")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(get_ai_resources);
    let create_gist = warp::path("createGist")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json::<ApiInstruction<StartGistClient>>())
        .and(with_client(client.clone()))
        .and_then(new_gist_creation);
    let new_alt_creation = warp::path("createAltGist")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json::<CreateAltGist>())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_client(client.clone()))
        .and_then(new_alt_creation);
    let fetch_last_interacted_gists = warp::path("interactedGists")
        .and(warp::get())
        .and(warp::query::<api::FetchMyGistsRequest>())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_interacted_posts);
    let check_if_user_has_too_much_gists = warp::path("checkIfUserGistEligible")
        .and(warp::get())
        .and(warp::query::<structure_structs::GistChecker>())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(check_if_user_gist_eligible_handler);
    let multi_purpose = warp::path("multipurpose")
        .and(warp::post())
        .and(warp::body::json())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(handle_multi_purpose);
    let set_gist_background = warp::path("setGistBackground")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(set_gist_background);
    let get_top_ten = warp::path("topGists")
        .and(warp::get())
        .and(with_mongo_repo(mongo_repo.clone()))
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(get_top_gists);
    let enter_gist = warp::path("enterGist")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(with_client(client.clone()))
        .and(warp::body::json::<Value>())
        .and_then(enter_gist);
    let fetch_undelivered_messages = warp::path("fetchUndeliveredMessages")
        .and(warp::get())
        .and(with_auth(jwt_secret.clone()))
        .and(with_client(client.clone()))
        .and_then(fetch_undelivered);
    let send_acknowledgements = warp::path("acknowledgeMessages")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(with_client(client.clone()))
        .and(warp::body::json())
        .and_then(acknowledgement);
    let fetch_clique_members = warp::path("fetchCliqueMembers")
        .and(warp::get())
        .and(warp::query::<HashMap<String, String>>())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and_then(fetch_clique_members);
    let accept_join_request = warp::path("acceptJoinRequest")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_mysql_repo(mysql_repo.clone()))
        .and(with_mongo_repo(mongo_repo.clone()))
        .and_then(accept_clique_join_request);
    let send_join_clique_request = warp::path("sendJoinCliqueRequest")
        .and(warp::post())
        .and(with_auth(jwt_secret.clone()))
        .and(warp::body::json())
        .and(with_client(client.clone()))
        .and_then(request_join_clique);
    let routes = my_gists_route
        .or(trending_gists_route)
        .or(main_comment_route)
        .or(comment_reply_route)
        .or(fetch_gist_comments)
        .or(add_upvoted)
        .or(fetch_chat_room_categories_route)
        .or(fetch_chat_room_options_route)
        .or(fetch_profile_route)
        .or(fetch_comments_route)
        .or(leave_seat)
        .or(take_seat)
        .or(phone_number_verification)
        .or(name_verification)
        .or(final_registration)
        .or(update_bio_image)
        .or(update_bio_text)
        .or(fetch_the_user_full_name)
        .or(fetch_chatroom_details)
        .or(fetch_dm_list)
        .or(update_gist_description)
        .or(search_klique_user)
        .or(fetch_user_details)
        .or(verify_otp)
        .or(fetch_contacts)
        .or(refresh_token)
        .or(fetch_required_version)
        .or(delete_user)
        .or(update_device_token)
        .or(ai_route)
        .or(create_gist)
        .or(new_alt_creation)
        .or(fetch_last_interacted_gists)
        .or(check_if_user_has_too_much_gists)
        .or(multi_purpose)
        .or(enter_gist)
        .or(set_gist_background)
        .or(get_top_ten)
        .or(fetch_undelivered_messages)
        .or(fetch_clique_members)
        .or(send_acknowledgements)
        .or(accept_join_request)
        .or(send_join_clique_request)
        .or(text_status_route)
        .or(image_status_route)
        .or(audio_status_route)
        .or(video_status_route)
        .or(send_status_comment)
        .recover(handle_rejection)
        .with(warp::log::custom(|log_info| {
            let headers = log_info
                .request_headers()
                .iter()
                .map(|(k, v)| format!("{}: {:?}", k, v))
                .collect::<Vec<_>>()
                .join(", ");
            info!(
                "Received request: {} {} | Headers: {}",
                log_info.method(),
                log_info.path(),
                headers
            );
            info!(
                "Received request: {} {}",
                log_info.method(),
                log_info.path()
            );
        }));
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
fn with_mongo_repo(
    repo: Arc<MongoRepo>,
) -> impl Filter<Extract = (Arc<MongoRepo>,), Error = Infallible> + Clone {
    warp::any().map(move || repo.clone())
}
fn with_mysql_repo(
    repo: Arc<MysqlRepo>,
) -> impl Filter<Extract = (Arc<MysqlRepo>,), Error = Infallible> + Clone {
    warp::any().map(move || repo.clone())
}
fn with_storage(
    repo: Arc<KliqueStorage>,
) -> impl Filter<Extract = (Arc<KliqueStorage>,), Error = Infallible> + Clone {
    warp::any().map(move || repo.clone())
}
fn with_notification(
    manager: Arc<NotificationService>,
) -> impl Filter<Extract = (Arc<NotificationService>,), Error = Infallible> + Clone {
    warp::any().map(move || manager.clone())
}
pub fn with_client(
    client: Arc<Client>,
) -> impl Filter<Extract = (Arc<Client>,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || client.clone())
}
pub fn respond_with_status(
    message: &str,
    status: warp::http::StatusCode,
) -> Result<impl Reply, Infallible> {
    Ok(with_status(message.to_string(), status))
}
pub fn log_headers(headers: HeaderMap) {
    may_print!("Incoming headers:");
    for (key, value) in headers.iter() {
        may_print!("{}: {}", key, value.to_str().unwrap_or("<invalid>"));
    }
}
fn with_auth(jwt_secret: Arc<String>) -> impl Filter<Extract = (i64,), Error = Rejection> + Clone {
    warp::header::optional::<String>("authorization").and_then(
        move |auth_header: Option<String>| {
            let jwt_secret = jwt_secret.clone();
            async move {
                if let Some(header) = auth_header {
                    if let Some(token) = header.strip_prefix("Bearer ") {
                        // Validate and extract customer id from token
                        let customer_id =
                            validate_jwt(token, &jwt_secret).map_err(warp::reject::custom)?;
                        return Ok(customer_id);
                    }
                }
                Err(warp::reject::custom(AuthError::MissingOrInvalidHeader))
            }
        },
    )
}
fn validate_jwt(token: &str, jwt_secret: &str) -> Result<i64, AuthError> {
    let validation = Validation::default();
    match decode::<Claims>(
        token,
        &DecodingKey::from_secret(jwt_secret.as_bytes()),
        &validation,
    ) {
        Ok(token_data) => {
            let claims = token_data.claims;
            // Return the customer id from the "sub" field
            Ok(claims.sub)
        }
        Err(err) => match err.kind() {
            jsonwebtoken::errors::ErrorKind::ExpiredSignature => Err(AuthError::ExpiredToken),
            _ => Err(AuthError::InvalidToken),
        },
    }
}
async fn handle_rejection(err: Rejection) -> Result<impl Reply, Infallible> {
    if let Some(auth_error) = err.find::<AuthError>() {
        let (status, message) = match auth_error {
            AuthError::ExpiredToken => (warp::http::StatusCode::UNAUTHORIZED, "Token has expired"),
            AuthError::InvalidToken => (warp::http::StatusCode::FORBIDDEN, "Invalid token"),
            AuthError::MissingOrInvalidHeader => (
                warp::http::StatusCode::BAD_REQUEST,
                "Missing or invalid Authorization header",
            ),
        };
        let json = warp::reply::json(&json!({
            "error": status.as_u16(),
            "message": message
        }));
        return Ok(with_status(json, status));
    }

    let json = warp::reply::json(&json!({
        "error": "Internal Server Error",
        "message": "An unexpected error occurred"
    }));
    Ok(with_status(
        json,
        warp::http::StatusCode::INTERNAL_SERVER_ERROR,
    ))
}
pub async fn cleanup_expired_statuses(
    mongo_repo: Arc<MongoRepo>,
    storage: Arc<KliqueStorage>,
) -> Result<(), Box<dyn std::error::Error>> {
    let current_time_millis = Utc::now().timestamp_millis();
    let cutoff_time_millis = current_time_millis - chrono::Duration::hours(24).num_milliseconds();
    let bson_cutoff_time = BsonDateTime::from_millis(cutoff_time_millis);

    let expired_statuses = mongo_repo
        .status_collection
        .find(doc! { "created_at": { "$lt": bson_cutoff_time } })
        .await?;

    let mut expired_statuses_cursor = expired_statuses;

    while let Some(status) = expired_statuses_cursor.next().await {
        if let Ok(status) = status {
            {
                if let Err(e) = storage.delete(&status.content).await {
                    may_print!("Failed to delete file from storage: {}", e);
                }
            }
            if let Some(ref thumbnail) = status.thumbnail {
                if let Err(e) = storage.delete(thumbnail).await {
                    may_print!("Failed to delete thumbnail file from storage: {}", e);
                }
            }

            if let Err(e) = mongo_repo
                .status_collection
                .delete_one(doc! { "_id": status.id })
                .await
            {
                may_print!("Failed to delete status from MongoDB: {}", e);
            }
        }
    }

    may_print!("Cleanup of expired statuses completed.");
    Ok(())
}
pub async fn ensure_clique_links_table(pool: &Pool) -> Result<(), mysql_async::Error> {
    let mut conn = pool.get_conn().await?;
    let query = r#"
        CREATE TABLE IF NOT EXISTS clique_links (
            user_id       INT           PRIMARY KEY,
            left_user_id  INT  DEFAULT NULL,
            right_user_id INT  DEFAULT NULL,
            clique_id     INT  DEFAULT NULL,
            FOREIGN KEY (user_id)       REFERENCES users(user_id)       ON DELETE CASCADE,
            FOREIGN KEY (left_user_id)  REFERENCES users(user_id)       ON DELETE SET NULL,
            FOREIGN KEY (right_user_id) REFERENCES users(user_id)       ON DELETE SET NULL,
            FOREIGN KEY (clique_id)     REFERENCES clique_snapshots(clique_id) ON DELETE SET NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
    "#;
    conn.query_drop(query).await?;
    Ok(())
}

pub async fn ensure_clique_snapshots_table(pool: &Pool) -> Result<(), mysql_async::Error> {
    let mut conn = pool.get_conn().await?;
    let query = r#"
        CREATE TABLE IF NOT EXISTS clique_snapshots (
            clique_id      INT AUTO_INCREMENT  PRIMARY KEY,
            clique_members JSON               NOT NULL,
            updated_at     DATETIME DEFAULT CURRENT_TIMESTAMP 
                                            ON UPDATE CURRENT_TIMESTAMP
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
    "#;
    conn.query_drop(query).await?;
    Ok(())
}
pub async fn run_your_job(
    notification_service: Arc<NotificationService>,
    mysql_repo: Arc<MysqlRepo>,
    mongo_repo: Arc<MongoRepo>,
) {
    // Step 1: Fetch user IDs
    let user_ids = match mysql_repo.fetch_all_user_ids().await {
        Ok(ids) => ids,
        Err(_) => return,
    };
    let filtered_list: Vec<i64> = user_ids.into_iter().filter(|&id| id != 1).collect();

    // Step 2: Fetch top 10 gists
    let gists = match mongo_repo.fetch_top_10_gists().await {
        Ok(gists) => gists,
        Err(_) => return,
    };

    // Step 3: Pick a random gist early, before any .await
    let random_gist = {
        let mut rng = thread_rng();
        gists.choose(&mut rng).cloned()
    };

    let random_gist = match random_gist {
        Some(gist) => {
            may_print!("the gist is: {}", gist.clone().description.unwrap_or("".to_owned()));
            gist},
        None => {
            may_print!("No top gists found.");
            return;
        }
    };

    // Step 4: Build message components (async starts here)
    let message_type = MessageType::GistMessage {
        gist_id: random_gist.id.to_hex(),
    };

    let gist_description = match random_gist.description.clone() {
        Some(desc) => desc,
        None => return,
    };

    let default_header = "Check out this popular gist".to_string();
    let notif_header = match mysql_repo.fetch_full_name(random_gist.started_by.clone()).await {
        Ok(Some(name)) => format!("{}'s gist is trending", name),
        _ => default_header,
    };

    // Step 5: Send the notification
    notification_service
        .send_notifications_bulk(
            filtered_list,
            message_type,
            &gist_description,
            Some(&notif_header),
        )
        .await;

    may_print!("job now fucking ran");
}