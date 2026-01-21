use crate::api::{process_gist_processing, FetchGistsResponse};
use crate::models::{CandidateListAndSeedEntry, ClientConsumerGist, CliqueRequests, DmLatestMessage, Gist, GistCommentWithUpvote, GistComments, GistId, GistMember, GistMessageType, GistMessages, ProfileUpdateTracking, Replies, Role, StatusComment, StatusPost, StatusType};
use crate::mongo_repo::fields::{POST_IMAGE, POST_VIDEO};
use crate::mysql_repo::MysqlRepo;
use crate::{api, may_print};
use futures::FutureExt;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use mongodb::bson::{self, to_bson, Bson, DateTime};
use mongodb::bson::{doc, oid::ObjectId};
use mongodb::error::Error as MongoDbError;
use mongodb::options::{
    AggregateOptions, FindOptions, IndexOptions, ReplaceOptions, UpdateOptions,
};
use mongodb::IndexModel;
use mongodb::{options::ClientOptions, Client, Collection};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::IntoFuture;
use std::sync::Arc;
use thiserror::Error;
use warp::http::StatusCode;
use warp::reject::Reject;
use warp::reply;
use warp::reply::{with_status, Json, WithStatus};

#[derive(Error, Debug)]
pub enum MongoRepoError {
    #[error("MongoDB error: {0}")]
    MongoError(#[from] mongodb::error::Error),
    #[error("ObjectId parse error: {0}")]
    ObjectIdError(#[from] bson::oid::Error),
    #[error("No document found with the provided ID.")]
    DocumentNotFoundError,
}
#[derive(Debug)]
pub enum CustomError {
    MongoDbError(MongoDbError),
    SerializationError(String),
}

impl Reject for CustomError {}
impl fmt::Display for CustomError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CustomError::MongoDbError(e) => write!(f, "MongoDB error: {}", e),
            CustomError::SerializationError(msg) => write!(f, "Serialization error: {}", msg),
        }
    }
}

impl From<MongoDbError> for CustomError {
    fn from(error: MongoDbError) -> Self {
        CustomError::MongoDbError(error)
    }
}
pub mod fields {
    pub const USER_ID: &str = "user_id";
    pub const GIST_ID: &str = "gist_id";
    pub const ROLE: &str = "role";
    pub const TIMESTAMP: &str = "timestamp";
    pub const COMMENT_ID: &str = "comment_id";
    pub const REPLIES: &str = "replies";
    pub const UP_VOTES: &str = "up_votes";
    pub const GISTS: &str = "gists";
    pub const GIST_MEMBERS: &str = "gist_members";
    pub const GIST_COMMENTS: &str = "gist_comments";
    pub const UPVOTED_BY: &str = "upvoted_by";
    pub const STATUS: &str = "status";
    pub const SEED_ENTRY: &str = "candidates_list_and_seed_entry";
    pub const PROFILE_UPDATES: &str = "profile_updates";
    pub const _DEFAULT_IMAGE_URL: &str = "127.0.0.1:8081/files/k2.png";
    pub const DM_LATEST_MESSAGES: &str = "dm_latest_messages";
    pub const GIST_MESSAGES: &str = "gist_messages";
    pub const POST_IMAGE: &str = "post_image";
    pub const POST_VIDEO: &str = "post_video";
    pub const UPPER_LIMIT: i64 = 20;
    pub const LOWER_LIMIT: i64 = 3;
    pub const CLIQUE_REQUESTS: &str = "clique_requests";
}
#[derive(Clone)]
pub struct MongoRepo {
    pub gist_collection: Collection<Gist>,
    pub member_collection: Collection<GistMember>,
    pub comment_collection: Collection<GistComments>,
    pub status_collection: Collection<StatusPost>,
    pub candidates_list_and_seed_collection: Collection<CandidateListAndSeedEntry>,
    pub profile_update_collection: Collection<ProfileUpdateTracking>,
    pub dm_latest_messages_collection: Collection<DmLatestMessage>,
    pub gist_messages_collection: Collection<GistMessages>,
    pub clique_requests: Collection<CliqueRequests>,
}
impl MongoRepo {
    pub async fn new(uri: &str, db_name: &str) -> Result<Self, MongoRepoError> {
        let mut client_options = ClientOptions::parse(uri).await?;
        client_options.app_name = Some("KliqueApp".to_string());

        let client = Client::with_options(client_options)?;
        let db = client.database(db_name);

        Ok(MongoRepo {
            gist_collection: db.collection::<Gist>(fields::GISTS),
            member_collection: db.collection::<GistMember>(fields::GIST_MEMBERS),
            comment_collection: db.collection::<GistComments>(fields::GIST_COMMENTS),
            status_collection: db.collection::<StatusPost>(fields::STATUS),
            candidates_list_and_seed_collection: db
                .collection::<CandidateListAndSeedEntry>(fields::SEED_ENTRY),
            profile_update_collection: db
                .collection::<ProfileUpdateTracking>(fields::PROFILE_UPDATES),
            dm_latest_messages_collection: db
                .collection::<DmLatestMessage>(fields::DM_LATEST_MESSAGES),
            gist_messages_collection: db.collection::<GistMessages>(fields::GIST_MESSAGES),
            clique_requests: db.collection(fields::CLIQUE_REQUESTS),
        })
    }
    pub async fn create_gist_messages_timestamp_index(&self) -> Result<(), MongoDbError> {
        let index_model = IndexModel::builder()
            .keys(doc! { "timestamp": -1 })
            .options(IndexOptions::builder().build())
            .build();

        self.gist_messages_collection
            .create_index(index_model)
            .await?;

        Ok(())
    }
    pub async fn create_dm_latest_messages_index(&self) -> Result<(), MongoDbError> {
        let index_model = IndexModel::builder()
            .keys(doc! { "user_a_id": 1, "user_b_id": 1 })
            .options(IndexOptions::builder().unique(true).build())
            .build();

        self.dm_latest_messages_collection
            .create_index(index_model)
            .await?;

        Ok(())
    }
    pub async fn fetch_latest_gists(
        &self,
        limit: Option<i64>,
    ) -> Result<Vec<Gist>, mongodb::error::Error> {
        let find_options = FindOptions::builder()
            .limit(limit.unwrap_or(50))
            .sort(doc! { "started_at": -1 }) // Sort by newest first
            .build();

        let mut cursor = self
            .gist_collection
            .find(doc! {})
            .with_options(find_options)
            .await?;

        let gists: Vec<Gist> = cursor.try_collect().await?;
        Ok(gists)
    }
    pub async fn generate_seed_and_fetch_candidates(&self) -> Result<(), mongodb::error::Error> {
        let seed: i64 = rand::thread_rng().gen_range(1..=1_000_000);
        let generated_at = DateTime::now();

        let mut candidate_list: Vec<ObjectId> = {
            let cursor = self
                .gist_collection
                .find(doc! {})
                .with_options(
                    FindOptions::builder()
                        .limit(500)
                        .sort(doc! { "active_spectators": -1, "started_at": -1 })
                        .build(),
                )
                .await?;

            cursor.map_ok(|gist| gist.id).try_collect().await?
        };
        let mut rng = StdRng::from_entropy();
        candidate_list.shuffle(&mut rng);

        let seed_entry = CandidateListAndSeedEntry {
            key: seed,
            generated_at,
            candidate_list,
        };

        self.candidates_list_and_seed_collection
            .replace_one(doc! {}, seed_entry)
            .with_options(ReplaceOptions::builder().upsert(true).build())
            .await?;

        Ok(())
    }
    pub async fn fetch_top_10_gists(&self) -> Result<Vec<Gist>, mongodb::error::Error> {
        let find_options = FindOptions::builder()
            .limit(10)
            .sort(doc! { "active_spectators": -1, "started_at": -1 })
            .build();

        let mut cursor = self
            .gist_collection
            .find(doc! {})
            .with_options(find_options)
            .await?;
        let gists: Vec<Gist> = cursor.try_collect().await?;

        Ok(gists)
    }
    pub async fn fetch_gists_by_object_id(
        &self,
        object_id: Vec<ObjectId>,
    ) -> Result<Vec<Gist>, mongodb::error::Error> {
        let result = match self
            .gist_collection
            .find(doc! { "_id": { "$in": object_id } })
            .await
        {
            Ok(cursor) => cursor.try_collect::<Vec<Gist>>().await,
            Err(e) => return Err(e),
        };
        result
    }

    pub async fn insert_status(
        &self,
        user_id: i64,
        content: String,
        status_type: StatusType,
        timestamp: DateTime,
        id: ObjectId,
        thumbnail: Option<String>,
    ) -> Result<(), mongodb::error::Error> {
        let new_status = StatusPost {
            id,
            user_id,
            status_type,
            content,
            created_at: timestamp,
            marked_for_deletion: false,
            comments: Vec::new(),
            total_comments: 0,
            thumbnail,
        };

        let insert_result = self.status_collection.insert_one(new_status).await?;

        may_print!("Inserted Status with id: {}", insert_result.inserted_id);

        Ok(())
    }
    pub async fn find_gist_member_role(
        &self,
        user_id: i64,
        gist_id: &GistId,
    ) -> Result<Option<Role>, mongodb::error::Error> {
        let member = self
            .member_collection
            .find_one(doc! {
                fields::USER_ID: user_id,
                fields::GIST_ID: gist_id.as_ref(),
            })
            .await?;
        Ok(member.map(|m| m.role))
    }
    pub async fn fetch_gists_by_user_ids_and_key(
        &self,
        user_ids_of_spectated: Vec<i64>,
    ) -> Result<(Vec<ObjectId>, Vec<ObjectId>), mongodb::error::Error> {
        let latest_key = self.fetch_latest_key().await?;

        let filter = doc! {
            "started_by": { "$in": user_ids_of_spectated },
            "started_at": { "$lt": latest_key.generated_at }
        };

        let find_options = FindOptions::builder()
            .limit(50)
            .sort(doc! { "started_at": -1 })
            .build();

        let cursor = self
            .gist_collection
            .find(filter)
            .with_options(find_options)
            .await?;

        let gist_ids: Vec<ObjectId> = cursor.map_ok(|gist| gist.id).try_collect().await?;

        Ok((gist_ids, latest_key.candidate_list))
    }
    pub async fn fetch_latest_key(
        &self,
    ) -> Result<CandidateListAndSeedEntry, mongodb::error::Error> {
        let filter = doc! {};
        let find_options = FindOptions::builder()
            .sort(doc! { "generated_at": -1 })
            .limit(1)
            .build();

        let mut cursor = self
            .candidates_list_and_seed_collection
            .find(filter)
            .with_options(find_options)
            .await?;

        if let Some(latest_entry) = cursor.try_next().await? {
            Ok(latest_entry)
        } else {
            Err(mongodb::error::Error::from(mongodb::error::Error::custom(
                "not found",
            )))
        }
    }
    pub async fn insert_status_comment(
        &self,
        post_id: &str,
        comment: StatusComment,
    ) -> Result<(), mongodb::error::Error> {
        let status_object_id = ObjectId::parse_str(post_id).map_err(|e| {
            mongodb::error::Error::from(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Failed to convert status_id to ObjectId: {}", e),
            ))
        })?;

        let comment_bson = to_bson(&comment).map_err(|e| {
            mongodb::error::Error::from(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Failed to convert comment to BSON: {}", e),
            ))
        })?;

        let comment_doc = comment_bson.as_document().ok_or_else(|| {
            mongodb::error::Error::from(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Failed to convert comment to BSON document",
            ))
        })?;

        let update = doc! {
            "$push": { "comments": comment_doc },
            "$inc": { "total_comments": 1 }
        };

        let filter = doc! { "_id": status_object_id };

        self.status_collection.update_one(filter, update).await?;

        may_print!("Inserted comment into status with id: {}", post_id);

        Ok(())
    }
    pub async fn fetch_status_comments(
        &self,
        post_id: &str,
    ) -> Result<Vec<StatusComment>, mongodb::error::Error> {
        let status_object_id = ObjectId::parse_str(post_id).map_err(|e| {
            mongodb::error::Error::from(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Failed to convert post_id to ObjectId: {}", e),
            ))
        })?;

        let filter = doc! { "_id": status_object_id };

        let status_post: Option<StatusPost> = self.status_collection.find_one(filter).await?;
        if let Some(status_post) = status_post {
            Ok(status_post.comments)
        } else {
            Ok(vec![])
        }
    }
    fn return_mongo_error(
        &self,
        e: mongodb::error::Error,
    ) -> Result<Vec<ClientConsumerGist>, WithStatus<Json>> {
        Err(with_status(
            reply::json(&FetchGistsResponse {
                success: false,
                gists: None,
                message: Some(format!("Error collecting gists: {}", e)),
            }),
            StatusCode::INTERNAL_SERVER_ERROR,
        ))
    }

    pub async fn find_my_gists(
        &self,
        customer_id: i64,
        mysql_repo: Arc<MysqlRepo>,
        send_more: bool,
    ) -> Result<Vec<ClientConsumerGist>, WithStatus<Json>> {
        let owner_members_cursor = match self
            .member_collection
            .find(doc! { fields::USER_ID: customer_id, fields::ROLE: Role::Owner.get_role_str() })
            .await
        {
            Ok(cursor) => cursor,
            Err(e) => return self.return_mongo_error(e),
        };
        let owner_members: Vec<GistMember> = match owner_members_cursor.try_collect().await {
            Ok(members) => members,
            Err(e) => return self.return_mongo_error(e),
        };
        let gist_ids: Vec<ObjectId> = owner_members.iter().map(|m| m.gist_id.clone()).collect();

        self.fetch_and_convert_gists(gist_ids, mysql_repo, send_more)
            .await
    }
    async fn fetch_and_convert_gists(
        &self,
        gist_ids: Vec<ObjectId>,
        mysql_repo: Arc<MysqlRepo>,
        send_more: bool,
    ) -> Result<Vec<ClientConsumerGist>, WithStatus<Json>> {
        if gist_ids.is_empty() {
            return Ok(Vec::new());
        }
        may_print!("Fetching gists: {:?}", gist_ids);
        let gists_cursor = match self
            .gist_collection
            .find(doc! { "_id": { "$in": &gist_ids } })
            .await
        {
            Ok(cursor) => cursor,
            Err(e) => return self.return_mongo_error(e),
        };

        let gists: Vec<Gist> = match gists_cursor.try_collect().await {
            Ok(gists) => gists,
            Err(e) => return self.return_mongo_error(e),
        };
        may_print!("Found the gists: {:?}", gists);
        let gists_map: HashMap<ObjectId, Gist> = gists
            .clone()
            .into_iter()
            .map(|gist| (gist.id.clone(), gist))
            .collect();

        let mut consumer_gists = Vec::new();
        may_print!("Map keys: {:?}", gists_map.keys().collect::<Vec<_>>());
        may_print!("Expected order: {:?}", gist_ids);
        let new_send_more = if send_more { Some(true) } else { None };
        if let Err(e) = process_gist_processing(
            mysql_repo,
            new_send_more,
            gists,
            Arc::from(self.clone()),
            &mut consumer_gists,
        )
        .await
        {
            return Err(with_status(
                reply::json(&FetchGistsResponse {
                    success: false,
                    gists: None,
                    message: Some("Error collecting gists.".to_string()),
                }),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
        Ok(consumer_gists)
    }
    pub async fn insert_gist_comment(&self, comment: GistComments) -> Result<(), MongoDbError> {
        self.comment_collection.insert_one(comment).await?;
        Ok(())
    }
    pub async fn add_reply_to_gist_comment(
        &self,
        comment_id: String,
        reply: Replies,
        gist_id: GistId,
    ) -> Result<(), CustomError> {
        let reply_bson = to_bson(&reply).map_err(|e| {
            CustomError::SerializationError(format!("Failed to serialize reply to BSON: {}", e))
        })?;
        let reply_doc = reply_bson.as_document().ok_or_else(|| {
            CustomError::SerializationError("Failed to convert reply to BSON document".to_string())
        })?;
        self.comment_collection
            .update_one(
                doc! { fields::COMMENT_ID: comment_id, fields::GIST_ID: gist_id.as_ref() },
                doc! { "$push": { fields::REPLIES: reply_doc.clone() } },
            )
            .await
            .map_err(CustomError::from)?;
        Ok(())
    }
    pub async fn fetch_gist_comment_count(&self, gist_id: &GistId) -> Result<u64, MongoDbError> {
        let filter = doc! { fields::GIST_ID: gist_id.as_ref() };
        let count = self
            .comment_collection
            .count_documents(filter)
            .await
            .map_err(|e| MongoDbError::custom(format!("Error counting comments: {}", e)))?;
        Ok(count)
    }
    pub async fn fetch_recent_gist_comments_with_up_votes(
        &self,
        gist_id: &GistId,
        user_id: i64,
        loading_more: bool,
        last_comment_id: Option<String>,
    ) -> Result<Vec<GistCommentWithUpvote>, MongoDbError> {
        may_print!("Is loading more: {}", loading_more);
        let filter = if loading_more {
            match last_comment_id {
                Some(ref last_id) => {
                    may_print!("Last comment ID: {}", last_id);
                    let last_comment = self.fetch_comment_by_id(last_id).await?;
                    doc! {
                        fields::GIST_ID: gist_id.as_ref(),
                        fields::COMMENT_ID: { "$ne": last_id },
                        "$or": [
                            { fields::UP_VOTES: { "$lt": last_comment.up_votes } },
                            {
                                fields::UP_VOTES: last_comment.up_votes,
                                fields::TIMESTAMP: { "$lt": last_comment.timestamp }
                            }
                        ]
                    }
                }
                None => {
                    return Err(MongoDbError::custom(
                        "Missing last comment ID for pagination",
                    ));
                }
            }
        } else {
            doc! { fields::GIST_ID: gist_id.as_ref() }
        };

        let mut cursor = self
            .comment_collection
            .find(filter)
            .sort(doc! { fields::TIMESTAMP: -1 })
            .limit(20)
            .await
            .map_err(|e| MongoDbError::custom(format!("Error finding comments: {}", e)))?;
        let mut comments_with_up_votes: Vec<GistCommentWithUpvote> = Vec::new();
        while let Some(comment_doc) = cursor.next().await {
            match comment_doc {
                Ok(comment) => {
                    // Check if the user has already upvoted this comment
                    let already_upvoted = comment.upvoted_by.contains(&user_id);

                    // Wrap the comment with upvote information
                    comments_with_up_votes.push(GistCommentWithUpvote {
                        comment,
                        already_upvoted,
                    });
                }
                Err(e) => {
                    return Err(MongoDbError::custom(format!(
                        "Error reading comment: {}",
                        e
                    )));
                }
            }
        }
        Ok(comments_with_up_votes)
    }
    pub async fn fetch_comment_by_id(
        &self,
        comment_id: &String,
    ) -> Result<GistComments, MongoDbError> {
        let filter = doc! { fields::COMMENT_ID: comment_id };
        let comment_doc = self
            .comment_collection
            .find_one(filter)
            .await
            .map_err(|e| MongoDbError::custom(format!("Error finding comment: {}", e)))?;
        match comment_doc {
            Some(doc) => Ok(doc),
            None => Err(MongoDbError::custom("Comment not found")),
        }
    }
    pub async fn toggle_up_votes(
        &self,
        params: api::UpvoteParams,
        user_id: i64,
    ) -> Result<bool, MongoDbError> {
        let gist_id = match ObjectId::parse_str(&params.gist_id) {
            Ok(id) => id,
            Err(e) => return Err(MongoDbError::custom(e)),
        };
        let filter = doc! {
            fields::COMMENT_ID: &params.comment_id,
            fields::GIST_ID: &gist_id,
            fields::UPVOTED_BY: user_id
        };

        let already_up_voted = self.comment_collection.find_one(filter).await?.is_some();

        if already_up_voted {
            self.comment_collection
                .update_one(
                    doc! {fields::COMMENT_ID: &params.comment_id, fields::GIST_ID: &gist_id},
                    doc! {
                        "$inc": {fields::UP_VOTES: -1},
                        "$pull": {fields::UPVOTED_BY: bson::Bson::Int64(user_id)}
                    },
                )
                .await?;
            Ok(false)
        } else {
            self.comment_collection
                .update_one(
                    doc! {fields::COMMENT_ID: &params.comment_id, fields::GIST_ID: &gist_id},
                    doc! {
                        "$inc": {fields::UP_VOTES: 1},
                        "$addToSet": {fields::UPVOTED_BY: bson::Bson::Int64(user_id)}
                    },
                )
                .await?;
            Ok(true)
        }
    }
    pub async fn fetch_posts(
        &self,
        user_id: i64,
    ) -> Result<Vec<StatusPost>, mongodb::error::Error> {
        let mut cursor = self
            .status_collection
            .find(doc! { "user_id": user_id })
            .await?;

        let mut posts: Vec<StatusPost> = Vec::new();

        while let Some(result) = cursor.next().await {
            match result {
                Ok(doc) => {
                    posts.push(doc);
                }
                Err(e) => return Err(e),
            }
        }
        posts.reverse();
        Ok(posts)
    }
    pub async fn add_pending_profile_updates_batch(
        &self,
        contacts: Vec<i64>,
        updated_user_id: i64,
    ) -> Result<(), MongoRepoError> {
        let filter = doc! { "user_id": { "$in": contacts } };
        let update = doc! { "$addToSet": { "pending_updates": updated_user_id } };
        let options = UpdateOptions::builder().upsert(true).build();

        self.profile_update_collection
            .update_many(filter, update)
            .with_options(options)
            .await
            .map_err(|e| MongoRepoError::from(e))?;

        Ok(())
    }
    pub async fn fetch_dm_list(&self, user_id: i64) -> Result<Vec<DmLatestMessage>, MongoDbError> {
        let filter = doc! {
            "$or": [
                { "user_a_id": user_id },
                { "user_b_id": user_id }
            ]
        };

        let find_options = FindOptions::builder()
            .sort(doc! { "timestamp": -1 })
            .build();

        let mut cursor = self
            .dm_latest_messages_collection
            .find(filter)
            .with_options(find_options)
            .await?;

        let mut dm_list = Vec::new();

        while let Some(message) = cursor.try_next().await? {
            dm_list.push(message);
        }

        Ok(dm_list)
    }
    pub async fn update_gist_description(
        &self,
        gist_id: ObjectId,
        description: String,
    ) -> Result<(), MongoRepoError> {
        let filter = doc! { "_id": gist_id };
        let update = doc! { "$set": { "description": description } };

        let update_result = self.gist_collection.update_one(filter, update).await?;
        if update_result.matched_count == 0 {
            return Err(MongoRepoError::DocumentNotFoundError);
        }

        Ok(())
    }
    pub async fn get_gist_comment_by_id(
        &self,
        comment_id: &str,
        gist_id: &GistId,
    ) -> Result<Option<GistComments>, CustomError> {
        let filter = doc! {
            fields::COMMENT_ID: comment_id,
            fields::GIST_ID: gist_id.as_ref(),
        };

        let comment = self
            .comment_collection
            .find_one(filter)
            .await
            .map_err(CustomError::from)?;

        Ok(comment)
    }
    pub async fn fetch_user_id_by_status_post_id(
        &self,
        post_id: ObjectId,
    ) -> Result<Option<i64>, mongodb::error::Error> {
        may_print!("Post ID: {}", post_id);

        let filter = doc! { "_id": post_id };

        let result = self.status_collection.find_one(filter).await?;

        Ok(result.map(|the_id| the_id.user_id))
    }
    pub async fn find_previous_messages(
        &self,
        gist_id: &GistId,
        limit: i64,
    ) -> Result<mongodb::Cursor<GistMessages>, mongodb::error::Error> {
        let find_options = mongodb::options::FindOptions::builder()
            .sort(doc! { fields::TIMESTAMP: -1 })
            .limit(limit)
            .build();

        self.gist_messages_collection
            .find(doc! { fields::GIST_ID: gist_id.as_ref() })
            .with_options(find_options)
            .await
    }
    pub async fn fetch_multiple_previous_messages(
        &self,
        gist_ids: Vec<GistId>,
        limit: i64,
        mysql_repo: Arc<MysqlRepo>
    ) -> Result<HashMap<GistId, Vec<GistMessages>>, mongodb::error::Error> {
        let gist_ids_bson: Vec<Bson> = gist_ids
            .iter()
            .map(|gid| bson::to_bson(gid).expect("Failed to convert GistId to BSON"))
            .collect();
        let pipeline = vec![
            doc! { "$match": { fields::GIST_ID: { "$in": gist_ids_bson } } },
            doc! { "$sort": { fields::TIMESTAMP: -1 } },
            doc! { "$group": {
                "_id": format!("${}", fields::GIST_ID),
                "messages": { "$push": "$$ROOT" }
            } },
            doc! { "$project": { "messages": { "$slice": ["$messages", limit] } } },
        ];
        let aggregate_options = AggregateOptions::builder().build();
        let mut cursor = self
            .gist_messages_collection
            .aggregate(pipeline)
            .with_options(aggregate_options)
            .await?;
        let mut result_map = HashMap::new();
        #[derive(serde::Deserialize)]
        struct AggregatedMessages {
            #[serde(rename = "_id")]
            gist_id: Bson,
            messages: Vec<GistMessages>,
        }
        while let Some(doc) = cursor.try_next().await? {
            let agg: AggregatedMessages = bson::from_document(doc)?;
            let gist_id = match agg.gist_id {
                Bson::ObjectId(oid) => GistId::from(oid),
                other => {
                    return Err(mongodb::error::Error::from(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("Expected ObjectId, got {:?}", other),
                    )));
                }
            };
            result_map.insert(gist_id, agg.messages);
        }
        let mut sender_ids_set: HashSet<i64> = HashSet::new();
        for messages in result_map.values() {
            for msg in messages {
                sender_ids_set.insert(msg.sender_id);
            }
        }
        let sender_ids: Vec<i64> = sender_ids_set.into_iter().collect();
        if let Ok(full_names_map) = mysql_repo.fetch_full_names(sender_ids).await {
            for messages in result_map.values_mut() {
                for msg in messages.iter_mut() {
                    if let Some(updated_name) = full_names_map.get(&msg.sender_id) {
                        msg.sender_name = updated_name.clone();
                    }
                }
            }
        } else {
            may_print!("Warning: Failed to update sender names using MySQL repo");
        }
        Ok(result_map)
    }
    pub async fn fetch_latest_user_non_owner_gist_ids(
        &self,
        user_id: i64,
    ) -> Result<Vec<ObjectId>, MongoDbError> {
        let pipeline = vec![
            doc! { "$match": { "sender_id": user_id } },
            doc! { "$sort": { "timestamp": -1 } },
            doc! { "$lookup": {
                "from": "gist_members",
                "localField": "gist_id",
                "foreignField": "gist_id",
                "as": "gist_ownership"
            }},
            doc! { "$match": {
                "gist_ownership": { "$not": { "$elemMatch": { "user_id": user_id, "role": "owner" } } }
            }},
            doc! { "$group": {
                 "_id": "$gist_id",
                 "latest": { "$first": "$timestamp" }
            }},
            doc! { "$sort": { "latest": -1 } },
            doc! { "$limit": 10 },
        ];

        let cursor = self.gist_messages_collection.aggregate(pipeline).await?;

        let results: Vec<ObjectId> = cursor
            .map(|doc| {
                let gist_id = doc.unwrap().get_object_id("_id").unwrap().clone();
                gist_id
            })
            .collect::<Vec<_>>()
            .await;

        Ok(results)
    }
    pub async fn find_interacted_gists(
        &self,
        customer_id: i64,
        mysql_repo: Arc<MysqlRepo>,
        send_more: bool,
    ) -> Result<Vec<ClientConsumerGist>, WithStatus<Json>> {
        let gist_ids = match self.fetch_latest_user_non_owner_gist_ids(customer_id).await {
            Ok(gist_ids) => gist_ids,
            Err(e) => return self.return_mongo_error(e),
        };
        self.fetch_and_convert_gists(gist_ids, mysql_repo, send_more)
            .await
    }
    pub async fn count_user_owned_gists(&self, user_id: i64) -> Result<u64, MongoRepoError> {
        let filter = doc! {
            fields::USER_ID: user_id,
            fields::ROLE: Role::Owner.get_role_str(),
        };
        let count = self.member_collection.count_documents(filter).await?;
        Ok(count)
    }
    pub async fn find_gist_by_invite(
        &self,
        invite_id: &str,
    ) -> Result<Option<Gist>, mongodb::error::Error> {
        let filter = doc! { "invite_id": invite_id };
        self.gist_collection.find_one(filter).await
    }
    pub async fn get_gist_by_id(
        &self,
        gist_id: &GistId,
    ) -> Result<Option<Gist>, mongodb::error::Error> {
        let filter = doc! { "_id": gist_id.as_ref() };
        self.gist_collection.find_one(filter).await
    }
    pub async fn update_gist_media_from_message(
        &self,
        message_id: &str,
    ) -> Result<(), mongodb::error::Error> {
        let filter = doc! { "message_id": message_id };
        let message: Option<GistMessages> =
            match self.gist_messages_collection.find_one(filter).await {
                Ok(gist_message) => gist_message,
                Err(e) => {
                    return Err(e);
                }
            };

        if let Some(msg) = message {
            let (target_field, content_value) = match msg.message_type {
                GistMessageType::KImage => (POST_IMAGE, msg.content),
                GistMessageType::KVideo => (POST_VIDEO, msg.content),
                _ => {
                    return Err(mongodb::error::Error::custom(
                        "Only KImage and KVideo message types can be used for gist media.",
                    ));
                }
            };

            let gist_filter = doc! { "_id": msg.gist_id.as_ref() };
            let clear_update = doc! {
                "$set": {
                    POST_IMAGE: Bson::Null,
                    POST_VIDEO: Bson::Null,
                }
            };
            if let Err(e) = self
                .gist_collection
                .update_one(gist_filter.clone(), clear_update)
                .await
            {
                return Err(mongodb::error::Error::custom(e));
            }
            let set_update = doc! {
                "$set": {
                    target_field: content_value
                }
            };
            if let Err(e) = self
                .gist_collection
                .update_one(gist_filter, set_update)
                .await
            {
                return Err(mongodb::error::Error::custom(e));
            }

            Ok(())
        } else {
            Err(mongodb::error::Error::custom("Message not found"))
        }
    }
    pub async fn delete_clique_request(
        &self,
        to_user_id: i64,
        from_user_id: i64,
    ) -> Result<(), mongodb::error::Error> {
        let filter = doc! { "userId": to_user_id };
        let update = doc! {
            "$pull": { "usersRequest": from_user_id }
        };
        self.clique_requests
            .update_one(filter, update)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod mongo_repo_tests {
    use super::*;
    use mongodb::error::Error as MongoError;
    use tokio::sync::OnceCell;

    // Global OnceCell to store the MongoRepo instance.
    static GLOBAL_MONGO_REPO: OnceCell<MongoRepo> = OnceCell::const_new();

    /// Returns a reference to the global MongoRepo instance.
    async fn get_global_repo() -> &'static MongoRepo {
        GLOBAL_MONGO_REPO
            .get_or_init(|| async {
                // Use a test-specific database to avoid conflicts.
                let mongo_uri = "mongodb://localhost:27017";
                let db_name = "klique";
                MongoRepo::new(mongo_uri, db_name)
                    .await
                    .expect("Failed to initialize MongoRepo")
            })
            .await
    }

    #[tokio::test]
    async fn test_fetch_latest_non_owner_gist_ids() -> Result<(), MongoError> {
        let repo = get_global_repo().await;
        let user_id = 3;

        let gist_ids = repo.fetch_latest_user_non_owner_gist_ids(user_id).await?;
        may_print!(
            "✅ Test Passed: Found {} non-owner gist IDs for user_id {}",
            gist_ids.len(),
            user_id
        );
        for (i, gist_id) in gist_ids.iter().enumerate() {
            may_print!("{}. Gist ID: {}", i + 1, gist_id.to_hex());
        }
        Ok(())
    }
    #[tokio::test]
    async fn test_update_gist_media_from_message() -> Result<(), MongoError> {
        let repo = get_global_repo().await;
        let gist_id = GistId::parse_str("67214db24e91253a6f4a4204").expect("");
        log(repo, &gist_id).await;
        let action = match repo
            .update_gist_media_from_message("d3aa70f2-cae3-4854-955c-cafb32c954bf")
            .await
        {
            Ok(_) => {}
            Err(e) => panic!("{:?}", e),
        };
        log(repo, &gist_id).await;
        Ok(())
    }
    async fn log(repo: &MongoRepo, gist_id: &GistId) -> Result<(), MongoError> {
        let gist = match repo.get_gist_by_id(gist_id).await {
            Ok(Some(g)) => g,
            Ok(None) => return Ok(()),
            Err(e) => return Err(e),
        };
        may_print!("Post Image: {:?}", gist.post_image);
        Ok(())
    }
}
