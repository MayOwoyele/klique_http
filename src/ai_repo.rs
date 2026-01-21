use crate::mysql_repo::MysqlRepo;
use serde_json::{json, Value};
use std::error::Error;
use std::io::Error as IoError;
use std::io::ErrorKind;
use std::sync::Arc;
use warp::reply::{Json, WithStatus};
use warp::reply;
use crate::may_print;

pub enum AiRepo {
    AccessToken,
    UserFullName(Value),
    None,
}
impl AiRepo {
    pub fn return_enum(json: Value) -> AiRepo {
        let the_type = json.get("type").unwrap().as_str().unwrap();
        may_print!("{}", json);
        match the_type {
            "accessToken" => { 
                may_print!("the type: {}", the_type);
                Self::AccessToken }
            "userFullName" => {
                Self::UserFullName(json) 
            }
            _ => { 
                may_print!("None: the type: {}", the_type);
                AiRepo::None },
        }
    }
    pub async fn perform_action(
        &self,
        mysql_repo: Arc<MysqlRepo>,
    ) -> Result<WithStatus<Json>, impl Error> {
        match self {
            Self::AccessToken => {
                let token = mysql_repo.generate_token_for_user1().await;
                
                may_print!("hey: {:?}", token);
                match token {
                    Ok(the_token) => {
                        let token_json = json!({
                            "token": the_token,
                        });
                        Ok(reply::with_status(
                            reply::json(&json!(token_json)),
                            warp::http::StatusCode::OK,
                        ))
                    },
                    Err(err) => Err(IoError::new(ErrorKind::Other, err)),
                }
            }
            Self::UserFullName(the_json) => {
                let user_id = the_json.get("userId").unwrap().as_i64().unwrap();
                may_print!("user id: {}", user_id);
                let name = match mysql_repo.fetch_full_name(user_id).await{
                    Ok(Some(the_name)) => the_name,
                    Ok(None) => return Err(IoError::new(ErrorKind::NotFound, "no such user with a name")),
                    Err(err) => { 
                        let error_message = err.to_string();
                        return Err(IoError::new(ErrorKind::NotFound, &*error_message)); },
                };
                let gender = match mysql_repo.get_user_gender(user_id).await{
                    Ok(Some(the_gender)) => the_gender,
                    Ok(None) => return Err(IoError::new(ErrorKind::NotFound, "no such user with gender")),
                    Err(e) => {
                        let error_message = e.to_string();
                        return Err(IoError::new(ErrorKind::NotFound, &*error_message)); 
                    }
                };
                let json = json!({
                    "name": name,
                    "gender": gender
                });
                Ok(reply::with_status(reply::json(&json), warp::http::StatusCode::OK))
            }
            Self::None => { 
                may_print!("None");
                Err(IoError::new(ErrorKind::InvalidInput, "invalid")) },
        }
    }
}
