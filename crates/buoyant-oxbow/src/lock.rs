///
/// THe lock module contains some simple helpers for handling table locks in DynamoDB. This is
/// something required of deltalake 0.16.x and earlier.
///
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::types::AttributeValue;
use deltalake::DeltaTableBuilder;
use tracing::log::*;
use url::Url;
use uuid::Uuid;

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

///
///Wrapper aroudn [deltalake::open_table] which will open the table with the appropriate storage
///options needed for locking
pub async fn open_table(table_uri: &str) -> deltalake::DeltaResult<deltalake::DeltaTable> {
    let table_url = Url::parse(table_uri).expect("Fatal error trying to parse a table URL");
    DeltaTableBuilder::from_url(table_url)?
        .with_storage_options(storage_options(table_uri))
        .load()
        .await
}

/// Default storage options for using with `deltalake` calls
pub fn storage_options(table_uri: &str) -> HashMap<String, String> {
    let mut storage_options: HashMap<String, String> = HashMap::default();
    // Ensure that the DeltaTable we get back uses the table-name as a partition key
    // when locking in DynamoDb: <https://github.com/buoyant-data/oxbow/issues/9>
    //
    // Without this setting each Lambda invocation will use the same default key `delta-rs`
    // when locking in DynamoDb.
    storage_options.insert(
        "DYNAMO_LOCK_PARTITION_KEY_VALUE".into(),
        format!("{table_uri}:delta"),
    );
    storage_options
}

/// Lock item layout, identical to the one written by the `dynamodb_lock` 0.6.1 crate this module
/// replaces, so existing lock tables keep working without a migration:
///
/// - partition key `key` (S): the table URI the lock guards
/// - `ownerName` (S), `recordVersionNumber` (S), `data` (S, optional)
/// - `leaseDuration` (N): absolute epoch seconds, written as a number
/// - `isReleased` / `isNonAcquirable`: presence of the attribute marks the flag
const LEASE_SECONDS: u64 = 60;
const PARTITION_KEY: &str = "key";
const OWNER_NAME: &str = "ownerName";
const RECORD_VERSION_NUMBER: &str = "recordVersionNumber";
const IS_RELEASED: &str = "isReleased";
const LEASE_DURATION: &str = "leaseDuration";
const IS_NON_ACQUIRABLE: &str = "isNonAcquirable";
const DATA: &str = "data";

/// Errors returned by [`LockClient`]
#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error("DynamoDB request failed: {0}")]
    Dynamo(String),
    #[error("DynamoDB lock item has an invalid schema")]
    InvalidItemSchema,
    #[error("The existing lock in DynamoDB is non-acquirable")]
    NonAcquirable,
}

/// A lock that has been acquired, or read from DynamoDB
#[derive(Clone, Debug)]
pub struct LockItem {
    pub owner_name: String,
    pub record_version_number: String,
    pub is_released: bool,
    pub data: Option<String>,
    pub is_non_acquirable: bool,
}

/// DynamoDB-backed distributed lock; replaces `dynamodb_lock::DynamoDbLockClient`.
///
/// Configuration mirrors the `DYNAMO_LOCK_*` environment variables read by `dynamodb_lock`:
/// `DYNAMO_LOCK_TABLE_NAME` (default `delta_rs_lock_table`), `DYNAMO_LOCK_OWNER_NAME` (default a
/// random UUID) and `DYNAMO_LOCK_REFRESH_PERIOD_MILLIS` (default 10000). The partition key value
/// is the table URI passed to [`client_for`].
#[derive(Clone)]
pub struct LockClient {
    client: aws_sdk_dynamodb::Client,
    table_name: String,
    partition_key_value: String,
    owner_name: String,
    refresh_period: Duration,
}

impl std::fmt::Debug for LockClient {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(fmt, "LockClient {{ table: {:?} }}", self.table_name)
    }
}

impl LockClient {
    /// Build a client for `partition_key_value` using the default AWS configuration chain
    pub async fn new(partition_key_value: &str) -> Self {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        Self {
            client: aws_sdk_dynamodb::Client::new(&config),
            table_name: env_or("DYNAMO_LOCK_TABLE_NAME", "delta_rs_lock_table"),
            partition_key_value: partition_key_value.into(),
            owner_name: env_or("DYNAMO_LOCK_OWNER_NAME", &Uuid::new_v4().to_string()),
            refresh_period: Duration::from_millis(env_u64(
                "DYNAMO_LOCK_REFRESH_PERIOD_MILLIS",
                10_000,
            )),
        }
    }

    /// Read the current lock record, if any, using a consistent read
    async fn get_lock(&self) -> Result<Option<LockItem>, LockError> {
        let output = self
            .client
            .get_item()
            .table_name(&self.table_name)
            .key(PARTITION_KEY, s_attr(&self.partition_key_value))
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| LockError::Dynamo(format!("{e:?}")))?;

        let Some(item) = output.item() else {
            return Ok(None);
        };
        Ok(Some(LockItem {
            owner_name: get_string(item.get(OWNER_NAME))?,
            record_version_number: get_string(item.get(RECORD_VERSION_NUMBER))?,
            is_released: item.contains_key(IS_RELEASED),
            data: item.get(DATA).and_then(|v| v.as_s().ok()).cloned(),
            is_non_acquirable: item.contains_key(IS_NON_ACQUIRABLE),
        }))
    }

    /// Write a lock record. Returns `Ok(None)` when the condition check fails, meaning another
    /// writer got there first.
    async fn put_lock(
        &self,
        data: &str,
        condition: &str,
        names: &[(&str, &str)],
        values: &[(&str, AttributeValue)],
    ) -> Result<Option<LockItem>, LockError> {
        let rvn = Uuid::new_v4().to_string();
        let lease_until = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            + LEASE_SECONDS;

        let mut request = self
            .client
            .put_item()
            .table_name(&self.table_name)
            .item(PARTITION_KEY, s_attr(&self.partition_key_value))
            .item(OWNER_NAME, s_attr(&self.owner_name))
            .item(RECORD_VERSION_NUMBER, s_attr(&rvn))
            .item(LEASE_DURATION, AttributeValue::N(lease_until.to_string()))
            .item(DATA, s_attr(data))
            .condition_expression(condition);
        for (name, value) in names {
            request = request.expression_attribute_names(*name, *value);
        }
        for (name, value) in values {
            request = request.expression_attribute_values(*name, value.clone());
        }

        match request.send().await {
            Ok(_) => Ok(Some(LockItem {
                owner_name: self.owner_name.clone(),
                record_version_number: rvn,
                is_released: false,
                data: Some(data.to_string()),
                is_non_acquirable: false,
            })),
            Err(SdkError::ServiceError(err))
                if err.err().is_conditional_check_failed_exception() =>
            {
                Ok(None)
            }
            Err(e) => Err(LockError::Dynamo(format!("{e:?}"))),
        }
    }

    /// Acquire the lock for `data`, re-checking every refresh period until it is free.
    ///
    /// Matches `dynamodb_lock` 0.6.1: a held lock is never treated as expired (see
    /// [`LockClient::release`]), so this waits until the holder releases it.
    pub async fn acquire(&self, data: &str) -> Result<LockItem, LockError> {
        loop {
            match self.get_lock().await? {
                None => {
                    if let Some(lock) = self
                        .put_lock(
                            data,
                            "attribute_not_exists(#pk)",
                            &[("#pk", PARTITION_KEY)],
                            &[],
                        )
                        .await?
                    {
                        return Ok(lock);
                    }
                }
                Some(existing) if existing.is_non_acquirable => {
                    return Err(LockError::NonAcquirable);
                }
                Some(existing) if existing.is_released => {
                    if let Some(lock) = self
                        .put_lock(
                            data,
                            "attribute_exists(#pk) AND #ir = :ir",
                            &[("#pk", PARTITION_KEY), ("#ir", IS_RELEASED)],
                            &[(":ir", s_attr("1"))],
                        )
                        .await?
                    {
                        return Ok(lock);
                    }
                }
                Some(_) => {}
            }
            tokio::time::sleep(self.refresh_period).await;
        }
    }

    /// Release `lock` if this client still owns it. Returns `Ok(false)` when the lock belongs to
    /// another owner or has already been replaced.
    ///
    /// Caveat carried over from `dynamodb_lock` 0.6.1: it writes `leaseDuration` as a number but
    /// reads it back as a string, so a held lock never expires. A holder that dies without
    /// releasing blocks later acquisitions until the item is deleted.
    pub async fn release(&self, lock: &LockItem) -> Result<bool, LockError> {
        if lock.owner_name != self.owner_name {
            return Ok(false);
        }
        let result = self
            .client
            .delete_item()
            .table_name(&self.table_name)
            .key(PARTITION_KEY, s_attr(&self.partition_key_value))
            .condition_expression("attribute_exists(#pk) AND #rvn = :rvn AND #on = :on")
            .expression_attribute_names("#pk", PARTITION_KEY)
            .expression_attribute_names("#rvn", RECORD_VERSION_NUMBER)
            .expression_attribute_names("#on", OWNER_NAME)
            .expression_attribute_values(":rvn", s_attr(&lock.record_version_number))
            .expression_attribute_values(":on", s_attr(&lock.owner_name))
            .send()
            .await;

        match result {
            Ok(_) => Ok(true),
            Err(SdkError::ServiceError(err))
                if err.err().is_conditional_check_failed_exception() =>
            {
                Ok(false)
            }
            Err(e) => Err(LockError::Dynamo(format!("{e:?}"))),
        }
    }
}

fn s_attr(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_string())
}

fn get_string(value: Option<&AttributeValue>) -> Result<String, LockError> {
    value
        .and_then(|v| v.as_s().ok())
        .cloned()
        .ok_or(LockError::InvalidItemSchema)
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Return a lock client guarding the table at `table_name`
pub async fn client_for(table_name: &str) -> LockClient {
    LockClient::new(table_name).await
}

/**
 * Simple helper function to acquire a lock with DynamoDb
 *
 * This function will panic if the lock cannot be acquired
 */
pub async fn acquire(key: &str, lock_client: &LockClient) -> LockItem {
    debug!("Attempting to retrieve a lock for {key:?}");
    let lock = lock_client
        .acquire(key)
        .await
        .expect("Failed to acquire a lock");
    debug!("Lock acquired");
    lock
}

/**
 * Helper function to release a given [LockItem].
 *
 * Will return true if the lock was successfully released.
 */
pub async fn release(lock: LockItem, lock_client: &LockClient) -> bool {
    if let Err(e) = lock_client.release(&lock).await {
        error!("Failing to properly release the lock {:?}: {:?}", lock, e);
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    use deltalake::DeltaResult;

    #[tokio::test]
    async fn test_open_table() -> DeltaResult<()> {
        let _table = open_table("memory://")
            .await
            .expect_err("Can't possibly load a table that doesn't exist!");
        Ok(())
    }
}
