//! Exercises the [`buoyant_oxbow::lock`] helpers, backed by dynamodb_lock 0.7, against a real
//! DynamoDB endpoint such as LocalStack.
//!
//! Run with:
//!
//! ```sh
//! AWS_ENDPOINT_URL_DYNAMODB=http://localhost:4566 AWS_REGION=us-east-1 \
//!   AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
//!   cargo nextest r -p buoyant-oxbow --run-ignored only lock_lifecycle
//! ```

use std::time::Duration;

use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use buoyant_oxbow::lock;
use uuid::Uuid;

const TABLE: &str = "delta_rs_lock_table";

async fn raw_client() -> aws_sdk_dynamodb::Client {
    let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    aws_sdk_dynamodb::Client::new(&config)
}

async fn ensure_table(client: &aws_sdk_dynamodb::Client) {
    let result = client
        .create_table()
        .table_name(TABLE)
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("key")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("key")
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .billing_mode(BillingMode::PayPerRequest)
        .send()
        .await;
    if let Err(e) = result {
        let service_error = e.into_service_error();
        assert!(
            service_error.is_resource_in_use_exception(),
            "unexpected create_table failure: {service_error:?}"
        );
    }
}

async fn lock_item(
    raw: &aws_sdk_dynamodb::Client,
    key: &str,
) -> Option<std::collections::HashMap<String, AttributeValue>> {
    raw.get_item()
        .table_name(TABLE)
        .key("key", AttributeValue::S(key.to_string()))
        .consistent_read(true)
        .send()
        .await
        .expect("get_item")
        .item()
        .cloned()
}

#[tokio::test]
#[ignore = "requires DynamoDB; see the module docs for the environment to set"]
async fn lock_lifecycle() {
    let raw = raw_client().await;
    ensure_table(&raw).await;

    // A unique partition key per run keeps reruns against the same table independent
    let key = format!("s3://lock-test/{}", Uuid::new_v4());
    let first = lock::client_for(&key).await;
    let second = lock::client_for(&key).await;

    // Acquire and check the item written to DynamoDB matches the dynamodb_lock 0.7 layout
    let held = lock::acquire(&key, &first).await;
    assert_eq!(held.data.as_deref(), Some(key.as_str()));
    assert!(!held.is_released);

    let item = lock_item(&raw, &key)
        .await
        .expect("lock item exists after acquire");
    assert_eq!(item["ownerName"].as_s().unwrap(), &held.owner_name);
    assert_eq!(
        item["recordVersionNumber"].as_s().unwrap(),
        &held.record_version_number
    );
    assert!(
        item["leaseDuration"].as_n().is_ok(),
        "leaseDuration must be a number"
    );
    assert_eq!(item["data"].as_s().unwrap(), &key);

    // A second owner must wait while the first holds the lock
    let blocked =
        tokio::time::timeout(Duration::from_secs(2), second.acquire_lock(Some(&key))).await;
    assert!(blocked.is_err(), "second acquire should block while held");

    // Releasing as the owner deletes the item
    assert!(lock::release(held.clone(), &first).await, "owner release");
    assert!(
        lock_item(&raw, &key).await.is_none(),
        "release should delete the item"
    );

    // The waiting owner acquires after the refresh period (10s default)
    let second_lock =
        tokio::time::timeout(Duration::from_secs(30), second.acquire_lock(Some(&key)))
            .await
            .expect("second acquire after release")
            .expect("second acquire");

    // A non-owner cannot release someone else's lock
    assert!(
        !first
            .release_lock(&second_lock)
            .await
            .expect("non-owner release"),
        "non-owner release must fail"
    );

    // A stale record version cannot release the lock either
    let mut stale = second_lock.clone();
    stale.record_version_number = Uuid::new_v4().to_string();
    assert!(
        !second.release_lock(&stale).await.expect("stale release"),
        "stale release must fail"
    );

    assert!(
        lock::release(second_lock, &second).await,
        "owner release of the second lock"
    );
}
