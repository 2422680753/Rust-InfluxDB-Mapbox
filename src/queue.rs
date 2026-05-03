use crate::cache::LocalCache;
use crate::config::InfluxDBConfig;
use crate::sensor::SensorData;
use backoff::future::retry;
use backoff::ExponentialBackoff;
use chrono::Utc;
use influxdb::{Client, Query, Timestamp};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, Mutex, Semaphore};
use tokio::time::sleep;

#[derive(Debug, Error)]
pub enum QueueError {
    #[error("队列已满")]
    QueueFull,
    #[error("发送通道已关闭")]
    ChannelClosed,
    #[error("校验失败: {0}")]
    ValidationFailed(String),
    #[error("InfluxDB错误: {0}")]
    InfluxDBError(#[from] influxdb::Error),
    #[error("缓存错误: {0}")]
    CacheError(#[from] crate::cache::CacheError),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum QueueMessage {
    Data(SensorData),
    Shutdown,
    Flush,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidatedData {
    pub data: SensorData,
    pub validated_at: chrono::DateTime<Utc>,
    pub validation_errors: Vec<String>,
    pub is_valid: bool,
}

pub struct QueueStats {
    pub received: AtomicU64,
    pub validated: AtomicU64,
    pub sent: AtomicU64,
    pub failed: AtomicU64,
    pub queue_size: AtomicU64,
}

impl QueueStats {
    fn new() -> Self {
        Self {
            received: AtomicU64::new(0),
            validated: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            queue_size: AtomicU64::new(0),
        }
    }

    pub fn get_stats(&self) -> QueueSnapshot {
        QueueSnapshot {
            received: self.received.load(Ordering::Relaxed),
            validated: self.validated.load(Ordering::Relaxed),
            sent: self.sent.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            queue_size: self.queue_size.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueueSnapshot {
    pub received: u64,
    pub validated: u64,
    pub sent: u64,
    pub failed: u64,
    pub queue_size: u64,
}

impl std::fmt::Display for QueueSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "队列统计: 接收={}, 校验={}, 发送={}, 失败={}, 队列大小={}",
            self.received, self.validated, self.sent, self.failed, self.queue_size
        )
    }
}

pub struct DataValidator {
    max_temperature: f64,
    min_temperature: f64,
    max_wind_speed: f64,
    max_pressure: f64,
    min_pressure: f64,
}

impl DataValidator {
    pub fn new() -> Self {
        Self {
            max_temperature: 50.0,
            min_temperature: -100.0,
            max_wind_speed: 100.0,
            max_pressure: 1100.0,
            min_pressure: 900.0,
        }
    }

    pub fn validate(&self, data: &SensorData) -> ValidatedData {
        let mut errors = Vec::new();

        if data.temperature > self.max_temperature || data.temperature < self.min_temperature {
            errors.push(format!(
                "温度值 {} 超出合理范围 [{}, {}]",
                data.temperature, self.min_temperature, self.max_temperature
            ));
        }

        if data.wind_speed < 0.0 || data.wind_speed > self.max_wind_speed {
            errors.push(format!(
                "风速值 {} 超出合理范围 [0, {}]",
                data.wind_speed, self.max_wind_speed
            ));
        }

        if data.pressure > self.max_pressure || data.pressure < self.min_pressure {
            errors.push(format!(
                "气压值 {} 超出合理范围 [{}, {}]",
                data.pressure, self.min_pressure, self.max_pressure
            ));
        }

        if data.humidity < 0.0 || data.humidity > 100.0 {
            errors.push(format!(
                "湿度值 {} 超出合理范围 [0, 100]",
                data.humidity
            ));
        }

        if data.wind_direction < 0.0 || data.wind_direction > 360.0 {
            errors.push(format!(
                "风向值 {} 超出合理范围 [0, 360]",
                data.wind_direction
            ));
        }

        ValidatedData {
            data: data.clone(),
            validated_at: Utc::now(),
            validation_errors: errors.clone(),
            is_valid: errors.is_empty(),
        }
    }
}

impl Default for DataValidator {
    fn default() -> Self {
        Self::new()
    }
}

pub struct InfluxDBWriter {
    client: Client,
    config: InfluxDBConfig,
    batch_size: usize,
    max_retries: u32,
}

impl InfluxDBWriter {
    pub fn new(config: &InfluxDBConfig, batch_size: usize, max_retries: u32) -> Self {
        let mut client = Client::new(&config.url, &config.database);
        
        if let (Some(username), Some(password)) = (&config.username, &config.password) {
            client = client.with_auth(username, password);
        }

        Self {
            client,
            config: config.clone(),
            batch_size,
            max_retries,
        }
    }

    pub async fn write_batch(&self, data_batch: &[SensorData]) -> Result<usize, QueueError> {
        if data_batch.is_empty() {
            return Ok(0);
        }

        let mut success_count = 0;
        
        for data in data_batch {
            match self.write_single(data).await {
                Ok(_) => success_count += 1,
                Err(e) => {
                    log::error!("批量写入失败: {}", e);
                    return Err(e);
                }
            }
        }

        Ok(success_count)
    }

    async fn write_single(&self, data: &SensorData) -> Result<(), QueueError> {
        let backoff = ExponentialBackoff {
            initial_interval: Duration::from_millis(100),
            max_interval: Duration::from_millis(5000),
            multiplier: 2.0,
            max_elapsed_time: Some(Duration::from_millis(5000 * self.max_retries as u64)),
            ..Default::default()
        };

        retry(backoff, || async {
            let timestamp = data.timestamp.timestamp_millis() as u128;
            
            let query = Query::write_query(Timestamp::Milliseconds(timestamp), "environment_data")
                .add_field("temperature", data.temperature)
                .add_field("wind_speed", data.wind_speed)
                .add_field("wind_direction", data.wind_direction)
                .add_field("pressure", data.pressure)
                .add_field("humidity", data.humidity)
                .add_field("solar_radiation", data.solar_radiation)
                .add_tag("station_name", &data.station_name);

            match self.client.query(&query).await {
                Ok(_) => Ok(()),
                Err(e) => {
                    log::warn!("写入失败，重试中: {}", e);
                    Err(backoff::Error::transient(QueueError::InfluxDBError(e)))
                }
            }
        })
        .await?;

        Ok(())
    }
}

pub struct AsyncQueue {
    sender: mpsc::Sender<QueueMessage>,
    stats: Arc<QueueStats>,
    is_running: Arc<AtomicBool>,
    max_queue_size: usize,
}

impl AsyncQueue {
    pub fn new(
        max_queue_size: usize,
        validator: DataValidator,
        writer: InfluxDBWriter,
        cache: Arc<LocalCache>,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(max_queue_size);
        let stats = Arc::new(QueueStats::new());
        let is_running = Arc::new(AtomicBool::new(true));

        let stats_clone = stats.clone();
        let is_running_clone = is_running.clone();

        tokio::spawn(async move {
            Self::run_worker(
                receiver,
                validator,
                writer,
                cache,
                stats_clone,
                is_running_clone,
            ).await;
        });

        Self {
            sender,
            stats,
            is_running,
            max_queue_size,
        }
    }

    pub async fn send(&self, data: SensorData) -> Result<(), QueueError> {
        if !self.is_running.load(Ordering::Relaxed) {
            return Err(QueueError::ChannelClosed);
        }

        let current_size = self.stats.queue_size.load(Ordering::Relaxed);
        if current_size >= self.max_queue_size as u64 {
            return Err(QueueError::QueueFull);
        }

        self.stats.received.fetch_add(1, Ordering::Relaxed);
        self.stats.queue_size.fetch_add(1, Ordering::Relaxed);

        self.sender.send(QueueMessage::Data(data)).await
            .map_err(|_| QueueError::ChannelClosed)?;

        Ok(())
    }

    pub async fn flush(&self) -> Result<(), QueueError> {
        self.sender.send(QueueMessage::Flush).await
            .map_err(|_| QueueError::ChannelClosed)?;
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<(), QueueError> {
        self.is_running.store(false, Ordering::Relaxed);
        self.sender.send(QueueMessage::Shutdown).await
            .map_err(|_| QueueError::ChannelClosed)?;
        Ok(())
    }

    pub fn get_stats(&self) -> QueueSnapshot {
        self.stats.get_stats()
    }

    pub fn is_running(&self) -> bool {
        self.is_running.load(Ordering::Relaxed)
    }

    async fn run_worker(
        mut receiver: mpsc::Receiver<QueueMessage>,
        validator: DataValidator,
        writer: InfluxDBWriter,
        cache: Arc<LocalCache>,
        stats: Arc<QueueStats>,
        is_running: Arc<AtomicBool>,
    ) {
        let mut batch_buffer: Vec<SensorData> = Vec::with_capacity(writer.batch_size);
        let mut last_flush = tokio::time::Instant::now();
        let flush_interval = Duration::from_secs(5);

        log::info!("队列工作线程启动");

        while is_running.load(Ordering::Relaxed) {
            tokio::select! {
            Some(msg) = receiver.recv() => {
                match msg {
                    QueueMessage::Data(data) => {
                        let validated = validator.validate(&data);
                        stats.validated.fetch_add(1, Ordering::Relaxed);

                        if validated.is_valid {
                            if let Err(e) = cache.save(&data).await {
                                log::error!("缓存数据失败: {}", e);
                                stats.failed.fetch_add(1, Ordering::Relaxed);
                            } else {
                                batch_buffer.push(data);
                                
                                if batch_buffer.len() >= writer.batch_size {
                                    Self::process_batch(&writer, &cache, &mut batch_buffer, &stats).await;
                                    last_flush = tokio::time::Instant::now();
                                }
                            }
                        } else {
                            log::warn!("数据校验失败: {:?}", validated.validation_errors);
                            stats.failed.fetch_add(1, Ordering::Relaxed);
                        }
                        
                        stats.queue_size.fetch_sub(1, Ordering::Relaxed);
                    }
                    QueueMessage::Flush => {
                        if !batch_buffer.is_empty() {
                            Self::process_batch(&writer, &cache, &mut batch_buffer, &stats).await;
                        }
                        log::info!("队列已刷新");
                    }
                    QueueMessage::Shutdown => {
                        if !batch_buffer.is_empty() {
                            Self::process_batch(&writer, &cache, &mut batch_buffer, &stats).await;
                        }
                        log::info!("队列工作线程关闭");
                        break;
                    }
                }
            }
            _ = sleep(flush_interval) => {
                if !batch_buffer.is_empty() && last_flush.elapsed() >= flush_interval {
                    Self::process_batch(&writer, &cache, &mut batch_buffer, &stats).await;
                    last_flush = tokio::time::Instant::now();
                }
            }
        }

        log::info!("队列工作线程已退出");
    }

    async fn process_batch(
        writer: &InfluxDBWriter,
        cache: &LocalCache,
        batch: &mut Vec<SensorData>,
        stats: &QueueStats,
    ) {
        if batch.is_empty() {
            return;
        }

        log::debug!("处理批量数据，大小: {}", batch.len());

        match writer.write_batch(batch).await {
            Ok(sent_count) => {
                stats.sent.fetch_add(sent_count as u64, Ordering::Relaxed);
                log::debug!("成功发送 {} 条数据", sent_count);
                batch.clear();
            }
            Err(e) => {
                log::error!("批量写入失败: {}", e);
                stats.failed.fetch_add(batch.len() as u64, Ordering::Relaxed);
            }
        }
    }
}

pub struct RateLimiter {
    permits: Semaphore,
    max_permits: usize,
    refill_interval: Duration,
}

impl RateLimiter {
    pub fn new(max_permits: usize, refill_interval: Duration) -> Self {
        Self {
            permits: Semaphore::new(max_permits),
            max_permits,
            refill_interval,
        }
    }

    pub async fn acquire(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.permits.acquire().await.unwrap()
    }

    pub fn available_permits(&self) -> usize {
        self.permits.available_permits()
    }

    pub async fn start_refill_task(self: Arc<Self>) {
        let mut interval = tokio::time::interval(self.refill_interval);
        
        tokio::spawn(async move {
            loop {
                interval.tick().await;
                
                let available = self.permits.available_permits();
                let to_add = self.max_permits.saturating_sub(available);
                
                if to_add > 0 {
                    self.permits.add_permits(to_add);
                }
            }
        });
    }
}

pub struct CPULimiter {
    max_cpu_percent: u8,
    last_check: Mutex<tokio::time::Instant>,
}

impl CPULimiter {
    pub fn new(max_cpu_percent: u8) -> Self {
        Self {
            max_cpu_percent: max_cpu_percent.min(100),
            last_check: Mutex::new(tokio::time::Instant::now()),
        }
    }

    pub async fn limit(&self) {
        if self.max_cpu_percent >= 100 {
            return;
        }

        let sleep_duration = Duration::from_micros(100);
        let work_ratio = self.max_cpu_percent as f64 / 100.0;
        let sleep_ratio = 1.0 - work_ratio;
        
        let mut last_check = self.last_check.lock().await;
        let elapsed = last_check.elapsed();
        
        let cycle_duration = Duration::from_millis(10);
        let work_duration = cycle_duration.mul_f64(work_ratio);
        let sleep_actual = cycle_duration.mul_f64(sleep_ratio);

        if elapsed > work_duration && sleep_ratio > 0.0 {
            sleep(sleep_actual).await;
            *last_check = tokio::time::Instant::now();
        }
    }

    pub fn max_cpu_percent(&self) -> u8 {
        self.max_cpu_percent
    }
}

impl Default for CPULimiter {
    fn default() -> Self {
        Self::new(100)
    }
}
