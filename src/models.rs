use std::fmt::{self, write, Display};

use bson::oid::ObjectId;
use mongodb::bson::{self, DateTime};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use warp::reject::Reject;

macro_rules! enum_str {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $($variant:ident => $str:expr),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis enum $name {
            $($variant),*
        }

        // impl $name {
        //     pub fn as_str(&self) -> &'static str {
        //         match self {
        //             $(Self::$variant => $str),*
        //         }
        //     }
        // }

        impl std::str::FromStr for $name {
            type Err = String;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s {
                    $($str => Ok(Self::$variant),)*
                    _ => Err(format!("Invalid {}: {}", stringify!($name), s)),
                }
            }
        }
    }
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Gist {
    #[serde(rename = "_id")]
    pub id: ObjectId,
    pub topic: String,
    pub description: Option<String>,
    pub started_by: i64,
    pub started_at: DateTime,
    pub gist_type: String,
    pub active_spectators: i64,
    pub invite_id: Option<String>,
    pub post_image: Option<String>,
    pub post_video: Option<String>
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct GistMember {
    pub user_id: i64,
    pub gist_id: ObjectId,
    pub role: Role,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Owner,
    Speaker,
    Spectator,
}
impl Role {
    pub fn get_role_str(&self) -> &str {
        match self {
            Role::Owner => "owner",
            Role::Speaker => "speaker",
            Role::Spectator => "spectator",
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MainComment {
    pub comment: String,
    pub gist_id: GistId,
    pub user_id: i64,
    pub comment_id: String
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentReply {
    pub comment: String,
    pub comment_id: String,
    pub user_id: i64,
    pub gist_id: String,
    pub comment_reply_id: Option<String>
}
#[derive(Serialize, Deserialize, Debug)]
pub struct GistComments {
    pub comment_id: String,
    pub comment: String,
    pub gist_id: GistId,
    pub user_id: i64,
    pub replies: Vec<Replies>,
    pub timestamp: DateTime,
    pub up_votes: i64,
    pub upvoted_by: Vec<i64>
}
#[derive(Serialize, Debug)]
pub struct GistCommentWithUpvote {
    pub comment: GistComments,
    pub already_upvoted: bool,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Replies {
    pub reply_id: String,
    pub comment: String,
    pub user_id: i64,
    pub timestamp: DateTime,
    pub gist_id: GistId
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ConsumerGist {
    #[serde(rename = "_id")]
    pub id: GistId,
    pub topic: String,
    pub description: Option<String>,
    pub started_by: i64,
    pub started_at: bson::DateTime,
    pub gist_type: String,
    pub active_spectators: i64,
    pub image_url: Option<String>,
    pub last_gist_posts: Option<Vec<LastGistPosts>>,
    pub post_image: Option<String>,
    pub post_video: Option<String>,
}
#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct LastGistPosts {
    pub message_id: String,
    pub name: String,
    pub user_id: i64,
    pub message: String,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientConsumerGist {
    pub id: String,
    pub topic: String,
    pub description: Option<String>,
    pub started_by: i64,
    pub started_at: DateTime,
    pub gist_type: String,
    pub active_spectators: i64,
    pub image_url: Option<String>,
    pub last_gist_posts: Option<Vec<LastGistPosts>>,
    pub post_image: Option<String>,
    pub post_video: Option<String>,
}

impl From<ConsumerGist> for ClientConsumerGist {
    fn from(consumer_gist: ConsumerGist) -> Self {
        ClientConsumerGist {
            id: GistId::to_hex(&consumer_gist.id),
            topic: consumer_gist.topic,
            description: consumer_gist.description,
            started_by: consumer_gist.started_by,
            started_at: consumer_gist.started_at,
            gist_type: consumer_gist.gist_type,
            active_spectators: consumer_gist.active_spectators,
            image_url: consumer_gist.image_url,
            last_gist_posts: consumer_gist.last_gist_posts,
            post_video: consumer_gist.post_video,
            post_image: consumer_gist.post_image
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GistId(pub ObjectId);

impl GistId {
    pub fn parse_str(s: &str) -> Result<Self, bson::oid::Error> {
        Ok(GistId(ObjectId::parse_str(s)?))
    }
    pub fn to_hex(&self) -> String {
        self.0.to_hex()
    }
}
impl Display for GistId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        std::fmt::Display::fmt(&self.to_hex(), f)
    }
}
impl From<ObjectId> for GistId {
    fn from(oid: ObjectId) -> Self {
        GistId(oid)
    }
}
impl AsRef<ObjectId> for GistId {
    fn as_ref(&self) -> &ObjectId {
        &self.0
    }
}
pub struct CustomRejectError {
    pub _message: String
}
impl Reject for CustomRejectError{}
impl Debug for CustomRejectError{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let argument = format_args!("Error");
        write(f, argument)
    }
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatRoomCategory {
    pub category_id: i32,
    pub category_name: String,
    pub category_image: String,
    pub category_type: String,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatRoomOption {
    pub option_id: i32,
    pub option_name: String,
    pub option_image: String,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum StatusType {
    Text,
    Image,
    Video,
    Audio,
}
impl Display for StatusType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let str = serde_json::to_string(self)
            .unwrap()
            .trim_matches('"')
            .to_string();
        write!(f, "{}", str)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StatusComment {
    pub name: String,
    pub customer_id: i64,
    pub text: String,
    pub created_at: DateTime,
    pub replying_to_id: Option<i64>,
    pub replying_to: Option<String>
}
#[derive(Debug, Serialize, Deserialize)]
pub struct StatusPost {
    #[serde(rename = "_id")]
    pub id: ObjectId,
    pub user_id: i64,
    pub status_type: StatusType,
    pub content: String,
    pub created_at: DateTime,
    pub comments: Vec<StatusComment>,
    pub total_comments: u32,
    pub thumbnail: Option<String>,
    pub marked_for_deletion: bool
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CandidateListAndSeedEntry {
    pub key: i64,
    pub generated_at: DateTime,
    pub candidate_list: Vec<ObjectId>
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ProfileUpdateTracking {
    #[serde(rename = "_id")]
    pub id: ObjectId,
    pub user_id: i64,
    pub pending_updates: Vec<i64>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct DmItem {
    pub image_link: String,
    pub full_name: String,
    pub enemy_id: i64,
    pub last_message: LastMessage,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "content")]
pub enum LastMessage {
    Text(String),
    Photo,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct DmRoomMessage {
    pub message_type: DmRoomMessageType,
    pub message_id: String,
    pub message: String,
    pub sender_id: i64,
    pub recipient_id: i64,
    pub external_url: Option<String>,
    pub timestamp: DateTime,
}
#[derive(Debug, Serialize, Deserialize)]
pub enum DmRoomMessageType {
    DText,
    DImage,
    DGistCreation
}
impl DmRoomMessageType {
    pub fn as_str(&self) -> &str {
        match self {
            DmRoomMessageType::DText => "DText",
            DmRoomMessageType::DImage => "DImage",
            DmRoomMessageType::DGistCreation => "DGistCreation"
        }
    }
}

impl Display for DmRoomMessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let str = match self {
            DmRoomMessageType::DText => "DText".to_string(),
            DmRoomMessageType::DImage => "DImage".to_string(),
            DmRoomMessageType::DGistCreation => "DGistCreation".to_string()
        };
        write!(f, "{}", str)
    }
}

impl From<String> for DmRoomMessageType {
    fn from(s: String) -> Self {
        match s.as_str() {
            "DText" => DmRoomMessageType::DText,
            "DImage" => DmRoomMessageType::DImage,
            "DGistCreation" => DmRoomMessageType::DGistCreation,
            _ => DmRoomMessageType::DText,
        }
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub struct DmLatestMessage {
    #[serde(rename = "_id")]
    pub id: ObjectId,
    pub user_a_id: i64,
    pub user_b_id: i64,
    pub last_message_type: DmRoomMessageType,
    pub last_message_content: String,
    pub timestamp: DateTime,
}
#[derive(Debug)]
pub enum ChatRoomCategoryType {
    Campus,
    Interest,
}

impl ChatRoomCategoryType {
    pub fn as_str(&self) -> &str {
        match self {
            &ChatRoomCategoryType::Campus => "Campus",
            &ChatRoomCategoryType::Interest => "Interest",
        }
    }
    pub fn from_str(value: &str) -> Option<Self> {
        match value.to_lowercase().as_str() {
            "campuses" => Some(ChatRoomCategoryType::Campus),
            "interests" => Some(ChatRoomCategoryType::Interest),
            _ => None,
        }
    }
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct GistMessages {
    pub message_id: String,
    pub gist_id: GistId,
    pub sender_id: i64,
    pub sender_name: String,
    pub content: String,
    pub message_type: GistMessageType,
    pub timestamp: DateTime,
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum GistMessageType {
    KText,
    KAudio,
    KVideo,
    KImage,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiInstruction<T> {
    pub r#type: String,
    pub user_id: i64,
    pub data: T,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartGist {
    pub topic: String,
    pub description: String,
    pub gist_type: String,
    pub post: String,
    pub message_id: String,
    pub sender_name: String,
    pub invite_id: Option<String>,
    pub member_user_id: Option<i64>,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartGistClient {
    pub gist_type: String,
    pub post: String,
    pub message_id: String,
    pub sender_name: String,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateAltGist{
    pub user_id: i64,
    pub member_user_id: i64,
    pub data: CreateAltGistData
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateAltGistData {
    pub gist_type: String,
    pub post: String,
    pub message_id: String,
    pub invite_id: String
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchPpJson {
    r#type: String,
    pub(crate) user_ids: Vec<i64>,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchCommentCount {
    r#type: String,
    pub(crate) gist_id: String,
}

enum_str! {
    #[derive(Debug, PartialEq)]
    pub enum TypeField {
        FetchUserPP => "fetchUsersPP",
        FetchCommentsCount => "fetchCommentsCount",
    }
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForFetchClique {
    pub(crate) user_id: i64,
    pub(crate) name: String,
    pub(crate) is_verified: bool,
    pub(crate) profile_picture: String
}
#[derive(Debug, Serialize, Deserialize)]
pub struct CliqueRequests {
    user_id: i64,
    pub(crate) users_request: Vec<i64>,
    date: DateTime
}