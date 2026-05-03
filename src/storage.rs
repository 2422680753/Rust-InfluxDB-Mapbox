use crate::cache::{CachedData, LocalCache};
use crate::config::{InfluxDBConfig, RetryConfig};
use crate::sensor::SensorData;
use backoff::future::retry;
use backoff::ExponentialBackoff;
use chrono::Utc;
use influxdb::{Client, Query, Timestamp};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("InfluxDB错误: {0}")]
    InfluxDBError(#[from] influxdb::Error),
    #[error("缓存错误: {0}")]
    CacheError(#[from] crate::cache::CacheError),
    #[error("连接超时")]
    ConnectionTimeout,
    #[error("网络不可达")]
    NetworkUnreachable,
    #[error("重试次数耗尽")]
    RetriesExhausted,
}

pub struct ConnectionState {
    is_connected: AtomicBool,
    last_successful_send: Mutex<Option<chrono::DateTime<Utc>>>,
    consecutive_failures: Mutex<usize>,
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            is_connected: AtomicBool::new(true),
            last_successful_send: Mutex::new(None),
            consecutive_failures: Mutex::new(0),
        }
    }

    async fn record_success(&self) {
        self.is_connected.store(true, Ordering::SeqCst);
        *self.last_successful_send.lock().await = Some(Utc::now());
        *self.consecutive_failures.lock().await = 0;
    }

    async fn record_failure(&self) -> usize {
        let mut failures = self.consecutive_failures.lock().await;
        *failures += 1;
        if *failures >= 3 {
            self.is_connected.store(false, Ordering::SeqCst);
        }
        *failures
    }

    fn is_connected(&self) -> bool {
        self.is_connected.load(Ordering::SeqCst)
    }
}

pub struct ReliableStorage {
    client: Client,
    config: InfluxDBConfig,
    retry_config: RetryConfig,
    cache: Arc<LocalCache>,
    connection_state: Arc<ConnectionState>,
    database: String,
}

impl ReliableStorage {
    pub async fn new(
        config: &InfluxDBConfig,
        retry_config: &RetryConfig,
        cache: Arc<LocalCache>,
    ) -> Result<Self, StorageError> {
        let mut client = Client::new(&config.url, &config.database);
        
        if let (Some(username), Some(password)) = (&config.username, &config.password) {
            client = client.with_auth(username, password);
        }

        log::info!("初始化可靠存储系统，连接到InfluxDB: {}", config.url);
        
        Ok(Self {
            client,
            config: config.clone(),
            retry_config: retry_config.clone(),
            cache,
            connection_state: Arc::new(ConnectionState::new()),
            database: config.database.clone(),
        })
    }

    pub async fn write_with_retry(&self, data: &SensorData) -> Result<(), StorageError> {
        let cache_id = self.cache.save(data).await?;
        log::debug!("数据已缓存，ID: {}", cache_id);

        if !self.connection_state.is_connected() {
            log::warn!("网络连接状态异常，数据已缓存，等待重试");
            return Ok(());
        }

        let result = self.try_send_with_backoff(data, cache_id).await;

        match result {
            Ok(_) => {
                self.cache.mark_as_completed(cache_id).await?;
                self.connection_state.record_success().await;
                log::debug!("数据发送成功，已标记为完成，ID: {}", cache_id);
                Ok(())
            }
            Err(e) => {
                let failures = self.connection_state.record_failure().await;
                self.cache.mark_as_failed(cache_id, true).await?;
                log::error!(
                    "数据发送失败（连续失败 {} 次），已缓存，稍后重试: {}",
                    failures,
                    e
                );
                
                if failures >= 3 {
                    log::warn!("连续失败次数过多，切换到离线模式，数据将缓存到本地");
                }
                
                Ok(())
            }
        }
    }

    async fn try_send_with_backoff(
        &self,
        data: &SensorData,
        cache_id: i64,
    ) -> Result<(), StorageError> {
        let backoff = self.create_backoff_strategy();

        retry(backoff, || async {
            log::debug!("尝试发送数据，缓存ID: {}", cache_id);
            
            match self.send_single(data).await {
                Ok(_) => Ok(()),
                Err(e) => {
                    log::warn!("发送失败: {}", e);
                    Err(backoff::Error::transient(e))
                }
            }
        })
        .await
        .map_err(|_| StorageError::RetriesExhausted)
    }

    async fn send_single(&self, data: &SensorData) -> Result<(), StorageError> {
        let timestamp = data.timestamp.timestamp_millis() as u128;
        
        let query = Query::write_query(Timestamp::Milliseconds(timestamp), "environment_data")
            .add_field("temperature", data.temperature)
            .add_field("wind_speed", data.wind_speed)
            .add_field("wind_direction", data.wind_direction)
            .add_field("pressure", data.pressure)
            .add_field("humidity", data.humidity)
            .add_field("solar_radiation", data.solar_radiation)
            .add_tag("station_name", &data.station_name);

        self.client.query(&query).await?;
        
        Ok(())
    }

    pub async fn try_send_cached_data(&self, batch_size: u32) -> Result<usize, StorageError> {
        let pending_count = self.cache.get_pending_count().await?;
        
        if pending_count == 0 {
            return Ok(0);
        }

        log::info!("发现 {} 条待发送的缓存数据，尝试发送", pending_count);

        self.cache.reset_failed_to_pending().await?;

        let cached_data = self.cache.get_pending(batch_size).await?;
        
        if cached_data.is_empty() {
            return Ok(0);
        }

        let mut success_count = 0;
        
        for cached in cached_data {
            self.cache.mark_as_processing(cached.id).await?;
            
            match self.try_send_with_backoff(&cached.sensor_data, cached.id).await {
                Ok(_) => {
                    self.cache.mark_as_completed(cached.id).await?;
                    self.connection_state.record_success().await;
                    success_count += 1;
                    log::debug!("缓存数据发送成功，ID: {}", cached.id);
                }
                Err(e) => {
                    self.cache.mark_as_failed(cached.id, true).await?;
                    log::warn!("缓存数据发送失败，ID: {}, 错误: {}", cached.id, e);
                }
            }
        }

        if success_count > 0 {
            log::info!("成功发送 {} 条缓存数据", success_count);
        }

        Ok(success_count)
    }

    pub async fn check_and_recover(&self) -> Result<RecoveryStatus, StorageError> {
        let stats = self.cache.get_stats().await?;
        
        let status = RecoveryStatus {
            pending_count: stats.pending_count,
            failed_count: stats.failed_count,
            is_connected: self.connection_state.is_connected(),
        };

        if status.pending_count > 0 || status.failed_count > 0 {
            log::info!("恢复检查: 待发送={}, 失败={}, 连接状态={}",
                status.pending_count, status.failed_count, status.is_connected);
        }

        if status.is_connected && (status.pending_count > 0 || status.failed_count > 0) {
            log::info!("网络已恢复，开始补发缓存数据...");
            let sent = self.try_send_cached_data(100).await?;
            log::info!("补发完成，成功发送 {} 条", sent);
        }

        Ok(status)
    }

    pub fn is_online(&self) -> bool {
        self.connection_state.is_connected()
    }

    pub async fn cleanup_old_data(&self, retention_hours: u32) -> Result<u32, StorageError> {
        let cleaned = self.cache.delete_completed(retention_hours).await?;
        if cleaned > 0 {
            log::info!("清理了 {} 条过期的历史数据", cleaned);
        }
        Ok(cleaned)
    }

    fn create_backoff_strategy(&self) -> ExponentialBackoff {
        if self.retry_config.enable_exponential_backoff {
            ExponentialBackoff {
                initial_interval: Duration::from_millis(self.retry_config.initial_delay_ms),
                max_interval: Duration::from_millis(self.retry_config.max_delay_ms),
                multiplier: self.retry_config.multiplier,
                max_elapsed_time: Some(Duration::from_millis(
                    self.retry_config.max_delay_ms * self.retry_config.max_retries as u64,
                )),
                ..Default::default()
            }
        } else {
            ExponentialBackoff {
                initial_interval: Duration::from_millis(self.retry_config.initial_delay_ms),
                max_interval: Duration::from_millis(self.retry_config.initial_delay_ms),
                multiplier: 1.0,
                max_elapsed_time: Some(Duration::from_millis(
                    self.retry_config.initial_delay_ms * self.retry_config.max_retries as u64,
                )),
                ..Default::default()
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct RecoveryStatus {
    pub pending_count: u32,
    pub failed_count: u32,
    pub is_connected: bool,
}

impl std::fmt::Display for RecoveryStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "恢复状态: 待发送={}, 失败={}, 在线={}",
            self.pending_count, self.failed_count, self.is_connected
        )
    }
}
