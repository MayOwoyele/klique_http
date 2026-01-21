

use async_trait::async_trait;
use google_cloud_storage::http::object_access_controls::{PredefinedObjectAcl, Projection};
use google_cloud_storage::http::objects::delete::DeleteObjectRequest;
use google_cloud_storage::http::objects::get::GetObjectRequest;
use google_cloud_storage::http::objects::upload::{Media, UploadObjectRequest, UploadType};
use reqwest::multipart::{Form, Part};
use reqwest::Client;
use google_cloud_storage::client::{Client as GCPClient, ClientConfig};
use crate::may_print;

#[async_trait]
pub trait MediaStorage {
    async fn save(&self, branch: StorageBranch, data: Vec<u8>, file_name: &str, mime_type: Option<MimeType>,) -> Result<String, String>;
    async fn fetch(&self, branch: StorageBranch, file_name: &str) -> Result<String, String>;
    async fn delete(&self, file_url: &str) -> Result<(), String>;
}
#[derive(Clone)]
pub struct LocalStorage {
    base_url: String,
    client: Client,
}
#[derive(Clone)]
pub enum StorageType {
    Local(LocalStorage),
    GCS(GCSStorage),
}
pub enum StorageMode {
    Temporary,
    LongTerm
}
impl StorageMode {
    pub fn get_string(&self) -> &str {
        match self {
            Self::Temporary => "temporary",
            Self::LongTerm => "longTerm"
        }
    }
}
pub enum StorageBranch {
    ChatRoomMedia,
    GistRoomMedia,
    ProfilePhoto,
    PersonalChatMedia,
    DMRoomMedia,
    StatusMedia,
    StatusVideoThumbnail
}
impl StorageBranch {
    pub fn get_string(&self) -> &str {
        match self {
            Self::ChatRoomMedia => StorageMode::Temporary.get_string(),
            Self::DMRoomMedia => StorageMode::LongTerm.get_string(),
            Self::GistRoomMedia => StorageMode::LongTerm.get_string(),
            Self::PersonalChatMedia => StorageMode::Temporary.get_string(),
            Self::StatusMedia => StorageMode::Temporary.get_string(),
            Self::ProfilePhoto => StorageMode::LongTerm.get_string(),
            Self::StatusVideoThumbnail => StorageMode::Temporary.get_string()
        }
    }
}

impl LocalStorage {
    pub fn new(base_url: &str) -> Self {
        Self {
            base_url: base_url.to_string(),
            client: Client::new(),
        }
    }
}
#[async_trait]
impl MediaStorage for StorageType {
    async fn save(&self, branch: StorageBranch, data: Vec<u8>, file_name: &str, mime_type: Option<MimeType>) -> Result<String, String> {
        match self {
            StorageType::Local(local_storage) => local_storage.save(branch, data, file_name, mime_type).await,
            StorageType::GCS(s3_storage) => s3_storage.save(branch, data, file_name, mime_type).await,
        }
    }

    async fn fetch(&self, branch: StorageBranch, file_name: &str) -> Result<String, String> {
        match self {
            StorageType::Local(local_storage) => local_storage.fetch(branch, file_name).await,
            StorageType::GCS(s3_storage) => s3_storage.fetch(branch, file_name).await,
        }
    }

    async fn delete(&self, file_url: &str) -> Result<(), String> {
        match self {
            StorageType::Local(local_storage) => local_storage.delete(&file_url).await,
            StorageType::GCS(s3_storage) => s3_storage.delete(&file_url).await,
        }
    }
}

#[async_trait]
impl MediaStorage for LocalStorage {
    async fn save(&self, branch: StorageBranch, data: Vec<u8>, file_name: &str, _mime_type: Option<MimeType>) -> Result<String, String> {
        let mode = branch.get_string();

        let url = format!("{}/upload/{}/{}", self.base_url, mode, file_name);
        may_print!("url is {}", url);

        let part = Part::bytes(data).file_name(file_name.to_string());
        let form = Form::new().part("file", part);

        let res = self.client.post(&url).multipart(form).send().await;

        match res {
            Ok(response) => {
                if response.status().is_success() {
                    Ok(format!("{}/files/{}/{}", self.base_url, mode, file_name))
                } else {
                    Err(format!("Failed to upload file: {}", response.status()))
                }
            }
            Err(e) => Err(format!("HTTP request failed: {}", e)),
        }
    }

    async fn fetch(&self, branch: StorageBranch, file_name: &str) -> Result<String, String> {
        let mode = branch.get_string();
        Ok(format!("{}/files/{}/{}", self.base_url, mode, file_name))
    }

    async fn delete(&self, file_url: &str) -> Result<(), String> {
        let parts: Vec<&str> = file_url.split('/').collect();
        if parts.len() < 2 {
            return Err("Invalid file URL format".to_string());
        }

        let mode = parts[parts.len() - 2];
        let file_name = parts.last().unwrap();

        let delete_url = format!("{}/delete/{}/{}", self.base_url, mode, file_name);
        may_print!("Attempting to delete file at URL: {}", delete_url);

        let res = self.client.delete(&delete_url).send().await;

        match res {
            Ok(response) => {
                if response.status().is_success() {
                    may_print!("Successfully deleted file: {}", delete_url);
                    Ok(())
                } else {
                    may_print!(
                        "Failed to delete file at {}: Received status code {}",
                        delete_url,
                        response.status()
                    );
                    Err(format!("Failed to delete file: {}", response.status()))
                }
            }
            Err(e) => {
                may_print!("HTTP request failed for URL {}: {}", delete_url, e);
                Err(format!("HTTP request failed: {}", e))
            }
        }
    }
}

#[derive(Clone)]
pub struct GCSStorage {
    bucket: String,
    client: GCPClient,
}

impl GCSStorage {
    pub async fn new(bucket: &str) -> Self {
        let config = match ClientConfig::default().with_auth().await {
            Ok(config) => config,
            Err(e) => {
                may_print!("Failed to authenticate: {}", e);
                std::process::exit(1);
            }
        };

        let client = GCPClient::new(config);
        Self {
            bucket: bucket.to_string(),
            client,
        }
    }
}

#[async_trait]
impl MediaStorage for GCSStorage {
    async fn save(
        &self,
        branch: StorageBranch,
        data: Vec<u8>,
        file_name: &str,
        mime_type: Option<MimeType>,
    ) -> Result<String, String> {
        let mode = branch.get_string();
        let object_name = format!("{}/{}", mode, file_name);

        let content_type = mime_type
            .map(|mime| mime.as_str().to_string())
            .unwrap_or_else(|| "application/octet-stream".to_string());

        let request = UploadObjectRequest {
            bucket: self.bucket.clone(),
            projection: Some(Projection::Full),
            predefined_acl: Some(PredefinedObjectAcl::PublicRead),
            ..Default::default()
        };

        let media = Media {
            name: object_name.to_string().into(),
            content_type: content_type.into(),
            content_length: Some(data.len() as u64),
        };

        match self
            .client
            .upload_object(&request, data, &UploadType::Simple(media))
            .await
        {
            Ok(_) => Ok(format!(
                "https://storage.googleapis.com/{}/{}",
                self.bucket, object_name
            )),
            Err(e) => Err(format!("Failed to save file: {}", e)),
        }
    }

    async fn fetch(&self, branch: StorageBranch, file_name: &str) -> Result<String, String> {
        let mode = branch.get_string();
        let object_name = format!("{}/{}", mode, file_name);

        let request = GetObjectRequest {
            bucket: self.bucket.clone(),
            object: object_name.clone(),
            generation: None,
            if_generation_match: None,
            if_generation_not_match: None,
            if_metageneration_match: None,
            if_metageneration_not_match: None,
            projection: None,
            encryption: None,
        };

        match self.client.get_object(&request).await {
            Ok(_) => Ok(format!(
                "https://storage.googleapis.com/{}/{}",
                self.bucket, object_name
            )),
            Err(e) => Err(format!("Failed to fetch file: {}", e)),
        }
    }

    async fn delete(&self, file_url: &str) -> Result<(), String> {
        let (bucket, object_name) = match extract_bucket_and_object_name(file_url) {
            Some(values) => values,
            None => return Err("Invalid file URL".to_string()),
        };

        let request = DeleteObjectRequest {
            bucket,
            object: object_name,
            ..Default::default()
        };

        match self.client.delete_object(&request).await {
            Ok(_) => Ok(()),
            Err(e) => Err(format!("Failed to delete file: {}", e)),
        }
    }
}

fn extract_bucket_and_object_name(url: &str) -> Option<(String, String)> {
    let url_parts: Vec<&str> = url.trim_start_matches("https://").split('/').collect();

    if url_parts.len() < 3 {
        return None;
    }

    let bucket = url_parts[1].to_string();
    let object_name = url_parts[2..].join("/");
    Some((bucket, object_name))
}
pub enum MimeType {
    ImageJpeg,
    VideoMp4,
    AudioMp3,
}

impl MimeType {
    pub fn as_str(&self) -> &str {
        match self {
            MimeType::ImageJpeg => "image/jpeg",
            MimeType::VideoMp4 => "video/mp4",
            MimeType::AudioMp3 => "audio/mpeg",
        }
    }
}