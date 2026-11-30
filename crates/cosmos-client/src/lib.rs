//! Neutral Cosmos DB transport for the ADBC driver.
//!
//! This crate is the only place that talks to Azure. It exposes async functions over a
//! small, neutral surface (endpoint + credential in, `serde_json::Value` documents out)
//! and deliberately leaks **no** Arrow / DataFusion / ADBC types — matching the layering
//! in `DESIGN.md` (mashup-rs §10).
//!
//! Cross-partition queries are executed through the experimental
//! `azure_data_cosmos_engine`, plugged into the SDK's `preview_query_engine` seam: the
//! SDK fetches the query plan + partition-key ranges and drives the pull-based pipeline
//! with its own HTTP transport, so the full cross-partition surface (ORDER BY, aggregates,
//! GROUP BY, DISTINCT, TOP, OFFSET/LIMIT, hybrid) runs server-side and merges client-side.

use std::sync::Arc;

use azure_core::credentials::Secret;
use azure_core::{error::ErrorKind, http::StatusCode};
use azure_data_cosmos::{CosmosClient, PartitionKey, PartitionKeyValue, QueryOptions};
use futures::TryStreamExt;
use serde_json::Value;

/// Classification of a failed create during non-atomic bulk ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateDocumentsErrorKind {
    Conflict,
    NotFound,
    InvalidDocument,
    Other,
}

/// A bulk-create failure. Documents before `failed_row` were committed.
#[derive(Debug)]
pub struct CreateDocumentsError {
    pub kind: CreateDocumentsErrorKind,
    pub rows_created: usize,
    pub failed_row: usize,
    pub message: String,
}

impl std::fmt::Display for CreateDocumentsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "bulk create failed at row {} after creating {} row(s): {}",
            self.failed_row, self.rows_created, self.message
        )
    }
}

impl std::error::Error for CreateDocumentsError {}

/// How to authenticate to the Cosmos account. The Entra variants are the modern-auth paths the
/// ODBC driver lacks; account key / connection string match the ODBC driver's capability.
#[derive(Debug, Clone)]
pub enum Credential {
    /// Developer sign-in (`az` / `azd` CLI) via `DeveloperToolsCredential` — for local dev.
    Entra,
    /// Managed identity (Azure VM / App Service / AKS). `client_id` selects a specific
    /// user-assigned identity; `None` uses the system-assigned identity.
    ManagedIdentity { client_id: Option<String> },
    /// Service principal authenticating with a client secret.
    ServicePrincipal {
        tenant_id: String,
        client_id: String,
        client_secret: String,
    },
    /// Workload identity federation (e.g. AKS). IDs and the token file default to the standard
    /// `AZURE_*` environment variables when not given.
    WorkloadIdentity {
        tenant_id: Option<String>,
        client_id: Option<String>,
    },
    /// Account key (primary/secondary, read-write or read-only).
    Key(String),
    /// Full connection string (`AccountEndpoint=...;AccountKey=...;`).
    ConnectionString(String),
}

/// A connected Cosmos account client.
pub struct CosmosClientHandle {
    client: CosmosClient,
}

impl CosmosClientHandle {
    /// Connect to a Cosmos account. For [`Credential::ConnectionString`], `endpoint` is
    /// ignored (the connection string carries it).
    pub fn connect(endpoint: &str, credential: Credential) -> azure_core::Result<Self> {
        use azure_identity::{
            ClientSecretCredential, DeveloperToolsCredential, ManagedIdentityCredential,
            ManagedIdentityCredentialOptions, UserAssignedId, WorkloadIdentityCredential,
            WorkloadIdentityCredentialOptions,
        };

        // azure_identity 0.30 has no all-in-one `DefaultAzureCredential`, so each mode selects an
        // explicit credential. Construction is offline; token acquisition is deferred to first use.
        let client = match credential {
            Credential::Entra => {
                let cred = DeveloperToolsCredential::new(None)?;
                CosmosClient::new(endpoint, cred, None)?
            }
            Credential::ManagedIdentity { client_id } => {
                let options = client_id.map(|id| ManagedIdentityCredentialOptions {
                    user_assigned_id: Some(UserAssignedId::ClientId(id)),
                    ..Default::default()
                });
                let cred = ManagedIdentityCredential::new(options)?;
                CosmosClient::new(endpoint, cred, None)?
            }
            Credential::ServicePrincipal {
                tenant_id,
                client_id,
                client_secret,
            } => {
                let cred = ClientSecretCredential::new(
                    &tenant_id,
                    client_id,
                    Secret::from(client_secret),
                    None,
                )?;
                CosmosClient::new(endpoint, cred, None)?
            }
            Credential::WorkloadIdentity {
                tenant_id,
                client_id,
            } => {
                let options = WorkloadIdentityCredentialOptions {
                    tenant_id,
                    client_id,
                    ..Default::default()
                };
                let cred = WorkloadIdentityCredential::new(Some(options))?;
                CosmosClient::new(endpoint, cred, None)?
            }
            Credential::Key(key) => CosmosClient::with_key(endpoint, Secret::from(key), None)?,
            Credential::ConnectionString(cs) => {
                CosmosClient::with_connection_string(cs.into(), None)?
            }
        };
        Ok(Self { client })
    }

    /// List the databases in the account (ADBC catalogs).
    pub async fn list_databases(&self) -> azure_core::Result<Vec<String>> {
        let dbs: Vec<azure_data_cosmos::models::DatabaseProperties> = self
            .client
            .query_databases("SELECT * FROM root", None)?
            .try_collect()
            .await?;
        Ok(dbs.into_iter().map(|d| d.id).collect())
    }

    /// List the containers in a database (ADBC tables).
    pub async fn list_containers(&self, database: &str) -> azure_core::Result<Vec<String>> {
        let colls: Vec<azure_data_cosmos::models::ContainerProperties> = self
            .client
            .database_client(database)
            .query_containers("SELECT * FROM root", None)?
            .try_collect()
            .await?;
        Ok(colls.into_iter().map(|c| c.id.into_owned()).collect())
    }

    /// Run a Cosmos SQL query across all partitions via the experimental engine, returning
    /// every matching document as a raw JSON value.
    ///
    /// Passing an empty partition key (`()`) together with a query engine is what routes
    /// execution through the engine-backed cross-partition executor in the SDK.
    pub async fn query_documents(
        &self,
        database: &str,
        container: &str,
        query: &str,
    ) -> azure_core::Result<Vec<Value>> {
        let container_client = self
            .client
            .database_client(database)
            .container_client(container);

        let engine = Arc::new(azure_data_cosmos_engine::query::QueryEngine);
        let options = QueryOptions {
            query_engine: Some(engine),
            ..Default::default()
        };

        let items: Vec<Value> = container_client
            .query_items::<Value>(query, (), Some(options))?
            .try_collect()
            .await?;
        Ok(items)
    }

    /// Create documents one at a time, preserving create/conflict semantics.
    ///
    /// This is intentionally non-atomic. If a request fails, all preceding documents have
    /// already been committed and the returned error reports the successful prefix.
    pub async fn create_documents(
        &self,
        database: &str,
        container: &str,
        documents: &[Value],
    ) -> Result<usize, CreateDocumentsError> {
        let container_client = self
            .client
            .database_client(database)
            .container_client(container);
        let properties = container_client
            .read(None)
            .await
            .map_err(|error| create_error(error, 0, 0))?
            .into_model()
            .map_err(|error| create_error(error, 0, 0))?;

        for (row, document) in documents.iter().enumerate() {
            let partition_key = document_partition_key(document, &properties.partition_key.paths)
                .map_err(|message| CreateDocumentsError {
                kind: CreateDocumentsErrorKind::InvalidDocument,
                rows_created: row,
                failed_row: row,
                message,
            })?;
            container_client
                .create_item(partition_key, document, None)
                .await
                .map_err(|error| create_error(error, row, row))?;
        }

        Ok(documents.len())
    }
}

fn create_error(
    error: azure_core::Error,
    rows_created: usize,
    failed_row: usize,
) -> CreateDocumentsError {
    let kind = match error.kind() {
        ErrorKind::HttpResponse {
            status: StatusCode::Conflict,
            ..
        } => CreateDocumentsErrorKind::Conflict,
        ErrorKind::HttpResponse {
            status: StatusCode::NotFound,
            ..
        } => CreateDocumentsErrorKind::NotFound,
        _ => CreateDocumentsErrorKind::Other,
    };
    CreateDocumentsError {
        kind,
        rows_created,
        failed_row,
        message: error.to_string(),
    }
}

fn document_partition_key(document: &Value, paths: &[String]) -> Result<PartitionKey, String> {
    let values = paths
        .iter()
        .map(|path| {
            let value = document.pointer(path).unwrap_or(&Value::Null);
            match value {
                Value::Null => Ok(PartitionKey::NULL),
                Value::String(value) => Ok(PartitionKeyValue::from(value.clone())),
                Value::Number(value) => {
                    if let Some(value) = value.as_i64() {
                        Ok(PartitionKeyValue::from(value))
                    } else if let Some(value) = value.as_u64() {
                        Ok(PartitionKeyValue::from(value))
                    } else if let Some(value) = value.as_f64() {
                        Ok(PartitionKeyValue::from(value))
                    } else {
                        Err(format!(
                            "partition-key path '{path}' is not a finite number"
                        ))
                    }
                }
                _ => Err(format!(
                    "partition-key path '{path}' must contain a string, number, or null"
                )),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    match values.as_slice() {
        [a] => Ok(PartitionKey::from(a.clone())),
        [a, b] => Ok(PartitionKey::from((a.clone(), b.clone()))),
        [a, b, c] => Ok(PartitionKey::from((a.clone(), b.clone(), c.clone()))),
        _ => Err(format!(
            "container has {} partition-key paths; expected 1 to 3",
            values.len()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::document_partition_key;
    use serde_json::json;

    #[test]
    fn extracts_nested_and_hierarchical_partition_keys() {
        let document = json!({"tenant": {"id": "a"}, "region": 3});
        document_partition_key(
            &document,
            &["/tenant/id".to_string(), "/region".to_string()],
        )
        .unwrap();
    }

    #[test]
    fn rejects_non_scalar_partition_keys() {
        let error = document_partition_key(&json!({"pk": true}), &["/pk".to_string()]).unwrap_err();
        assert!(error.contains("string, number, or null"));
    }
}
