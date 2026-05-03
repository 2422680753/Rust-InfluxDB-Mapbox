use crate::config::CacheConfig;
use crate::sensor::SensorData;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Pool, Sqlite, SqlitePool};
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CacheError {
    #[error("数据库错误: {0}")]
    DatabaseError(#[from] sqlx::Error),
    #[error("序列化错误: {0}")]
    SerializationError(#[from] bincode::Error),
    #[error("数据未找到")]
    DataNotFound,
    #[error("缓存已满，最大条数: {0}")]
    CacheFull(u32),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedData {
    pub id: i64,
    pub sensor_data: SensorData,
    pub created_at: DateTime<Utc>,
    pub retry_count: u32,
    pub last_retry_at: Option<DateTime<Utc>>,
    pub status: CacheStatus,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(rename_all = "lowercase")]
pub enum CacheStatus {
    Pending,
    Processing,
    Failed,
    Completed,
}

pub struct LocalCache {
    pool: Pool<Sqlite>,
    config: CacheConfig,
}

impl LocalCache {
    pub async fn new(config: &CacheConfig) -> Result<Self, CacheError> {
        let db_path = Path::new(&config.database_path);
        
        if let Some(parent) = db_path.parent() {
            if !parent.exists() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }

        let pool = SqlitePool::connect(&format!("sqlite:{}", config.database_path)).await?;
        
        Self::initialize_schema(&pool).await?;
        
        log::info!("本地缓存初始化成功: {}", config.database_path);
        
        Ok(Self {
            pool,
            config: config.clone(),
        })
    }

    async fn initialize_schema(pool: &Pool<Sqlite>) -> Result<(), CacheError> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS cached_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                station_name TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                data BLOB NOT NULL,
                created_at INTEGER NOT NULL,
                retry_count INTEGER DEFAULT 0,
                last_retry_at INTEGER,
                status TEXT DEFAULT 'pending'
            )
            "#,
        )
        .execute(pool)
        .await?;

        sqlx::query(
            r#"
            CREATE INDEX IF NOT EXISTS idx_cached_data_status ON cached_data(status)
            "#,
        )
        .execute(pool)
        .await?;

        sqlx::query(
            r#"
            CREATE INDEX IF NOT EXISTS idx_cached_data_timestamp ON cached_data(timestamp)
            "#,
        )
        .execute(pool)
        .await?;

        Ok(())
    }

    pub async fn save(&self, data: &SensorData) -> Result<i64, CacheError> {
        let count = self.get_pending_count().await?;
        
        if count >= self.config.max_cache_size {
            if self.config.evict_oldest_when_full {
                self.evict_oldest_pending().await?;
                log::warn!("缓存已满，已清除最早的待发送数据");
            } else {
                return Err(CacheError::CacheFull(self.config.max_cache_size));
            }
        }

        let serialized = bincode::serialize(data)?;
        let timestamp = data.timestamp.timestamp_millis();
        let created_at = Utc::now().timestamp_millis();

        let result = sqlx::query(
            r#"
            INSERT INTO cached_data (station_name, timestamp, data, created_at, status)
            VALUES (?, ?, ?, ?, 'pending')
            "#,
        )
        .bind(&data.station_name)
        .bind(timestamp)
        .bind(&serialized)
        .bind(created_at)
        .execute(&self.pool)
        .await?;

        let id = result.last_insert_rowid();
        log::debug!("数据已缓存，ID: {}", id);
        
        Ok(id)
    }

    pub async fn get_pending(&self, limit: u32) -> Result<Vec<CachedData>, CacheError> {
        let rows = sqlx::query(
            r#"
            SELECT id, station_name, timestamp, data, created_at, retry_count, last_retry_at, status
            FROM cached_data
            WHERE status = 'pending'
            ORDER BY timestamp ASC
            LIMIT ?
            "#,
        )
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;

        let mut results = Vec::new();
        for row in rows {
            let data: CachedData = self.row_to_cached_data(row)?;
            results.push(data);
        }

        Ok(results)
    }

    pub async fn get_pending_count(&self) -> Result<u32, CacheError> {
        let (count,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM cached_data WHERE status = 'pending'
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(count as u32)
    }

    pub async fn get_total_count(&self) -> Result<u32, CacheError> {
        let (count,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM cached_data
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(count as u32)
    }

    pub async fn mark_as_processing(&self, id: i64) -> Result<(), CacheError> {
        sqlx::query(
            r#"
            UPDATE cached_data 
            SET status = 'processing', last_retry_at = ?
            WHERE id = ?
            "#,
        )
        .bind(Utc::now().timestamp_millis())
        .bind(id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn mark_as_completed(&self, id: i64) -> Result<(), CacheError> {
        sqlx::query(
            r#"
            UPDATE cached_data 
            SET status = 'completed'
            WHERE id = ?
            "#,
        )
        .bind(id)
        .execute(&self.pool)
        .await?;

        log::debug!("数据标记为已完成，ID: {}", id);
        Ok(())
    }

    pub async fn mark_as_failed(&self, id: i64, increment_retry: bool) -> Result<(), CacheError> {
        if increment_retry {
            sqlx::query(
                r#"
                UPDATE cached_data 
                SET status = 'failed', retry_count = retry_count + 1, last_retry_at = ?
                WHERE id = ?
                "#,
            )
            .bind(Utc::now().timestamp_millis())
            .bind(id)
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query(
                r#"
                UPDATE cached_data 
                SET status = 'failed', last_retry_at = ?
                WHERE id = ?
                "#,
            )
            .bind(Utc::now().timestamp_millis())
            .bind(id)
            .execute(&self.pool)
            .await?;
        }

        Ok(())
    }

    pub async fn reset_failed_to_pending(&self) -> Result<u32, CacheError> {
        let result = sqlx::query(
            r#"
            UPDATE cached_data 
            SET status = 'pending'
            WHERE status = 'failed' AND retry_count < ?
            "#,
        )
        .bind(self.config.max_retry_count as i64)
        .execute(&self.pool)
        .await?;

        let reset_count = result.rows_affected() as u32;
        if reset_count > 0 {
            log::info!("已重置 {} 条失败数据为待发送状态", reset_count);
        }

        Ok(reset_count)
    }

    pub async fn delete_completed(&self, older_than_hours: u32) -> Result<u32, CacheError> {
        let cutoff_time = Utc::now()
            .checked_sub_signed(chrono::Duration::hours(older_than_hours as i64))
            .unwrap_or(Utc::now())
            .timestamp_millis();

        let result = sqlx::query(
            r#"
            DELETE FROM cached_data 
            WHERE status = 'completed' AND created_at < ?
            "#,
        )
        .bind(cutoff_time)
        .execute(&self.pool)
        .await?;

        let deleted_count = result.rows_affected() as u32;
        if deleted_count > 0 {
            log::info!("已清理 {} 条已完成的历史数据", deleted_count);
        }

        Ok(deleted_count)
    }

    async fn evict_oldest_pending(&self) -> Result<(), CacheError> {
        sqlx::query(
            r#"
            DELETE FROM cached_data 
            WHERE id = (
                SELECT id FROM cached_data 
                WHERE status = 'pending' 
                ORDER BY timestamp ASC 
                LIMIT 1
            )
            "#,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_stats(&self) -> Result<CacheStatistics, CacheError> {
        let pending_count = self.get_pending_count().await?;
        let total_count = self.get_total_count().await?;
        
        let (failed_count,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM cached_data WHERE status = 'failed'
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        let (completed_count,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM cached_data WHERE status = 'completed'
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(CacheStatistics {
            total_count,
            pending_count,
            failed_count: failed_count as u32,
            completed_count: completed_count as u32,
            max_size: self.config.max_cache_size,
        })
    }

    fn row_to_cached_data(&self, row: sqlx::sqlite::SqliteRow) -> Result<CachedData, CacheError> {
        let id: i64 = row.get("id");
        let data_blob: Vec<u8> = row.get("data");
        let created_at_ms: i64 = row.get("created_at");
        let retry_count: i64 = row.get("retry_count");
        let last_retry_at_ms: Option<i64> = row.get("last_retry_at");
        let status_str: String = row.get("status");

        let sensor_data: SensorData = bincode::deserialize(&data_blob)?;
        
        let status = match status_str.as_str() {
            "pending" => CacheStatus::Pending,
            "processing" => CacheStatus::Processing,
            "failed" => CacheStatus::Failed,
            "completed" => CacheStatus::Completed,
            _ => CacheStatus::Pending,
        };

        Ok(CachedData {
            id,
            sensor_data,
            created_at: DateTime::from_timestamp_millis(created_at_ms).unwrap_or(Utc::now()),
            retry_count: retry_count as u32,
            last_retry_at: last_retry_at_ms
                .map(|ms| DateTime::from_timestamp_millis(ms).unwrap_or(Utc::now())),
            status,
        })
    }
}

#[derive(Debug, Clone)]
pub struct CacheStatistics {
    pub total_count: u32,
    pub pending_count: u32,
    pub failed_count: u32,
    pub completed_count: u32,
    pub max_size: u32,
}

impl std::fmt::Display for CacheStatistics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "缓存统计: 总计={}, 待发送={}, 失败={}, 已完成={}, 容量={}/{}",
            self.total_count,
            self.pending_count,
            self.failed_count,
            self.completed_count,
            self.total_count,
            self.max_size
        )
    }
}
