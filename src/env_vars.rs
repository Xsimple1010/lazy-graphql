use crate::env_util::{optional_env, required_env};

pub fn get_db_address() -> String {
    required_env("DATABASE_ADDRESS")
}
pub fn get_db_username() -> String {
    required_env("DATABASE_USERNAME")
}
pub fn get_db_password() -> String {
    required_env("DATABASE_PASSWORD")
}
pub fn get_db_use_ns() -> String {
    required_env("DATABASE_NS")
}
pub fn get_db_use_db() -> String {
    required_env("DATABASE_DB")
}

pub fn get_aws_region() -> String {
    required_env("AWS_REGION")
}
pub fn get_aws_s3_bucket_name() -> String {
    required_env("AWS_S3_BUCKET_NAME")
}
pub fn get_azure_client_id() -> String {
    required_env("AZURE_CLIENT_ID")
}
pub fn get_azure_client_secret() -> String {
    required_env("AZURE_CLIENT_SECRET")
}
pub fn get_azure_tenant_id() -> String {
    required_env("AZURE_TENANT_ID")
}
pub fn get_azure_vault_url() -> String {
    required_env("AZURE_VAULT_URL")
}
pub fn get_redis_url() -> String {
    required_env("REDIS_URL")
}

pub fn get_hmac_secrets() -> Vec<Vec<u8>> {
    let mut secrets = vec![required_env("HMAC_SECRET").into_bytes()];

    if let Some(next) = optional_env("HMAC_SECRET_NEXT") {
        secrets.push(next.into_bytes());
    }

    secrets
}
