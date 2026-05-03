use crate::alert::{Alert, AlertSystem, AlertType};
use crate::config::AlertsConfig;
use crate::notification::NotificationService;
use crate::queue::CPULimiter;
use crate::sensor::SensorData;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AlertServiceMessage {
    CheckData(SensorData),
    UpdateConfig(AlertsConfig),
    Shutdown,
    GetStats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AlertServiceResponse {
    AlertGenerated(Alert),
    Stats(AlertServiceStats),
    Acknowledged,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertServiceStats {
    pub total_checks: u64,
    pub alerts_generated: u64,
    pub alerts_sent: u64,
    pub pending_alerts: usize,
    pub uptime_seconds: u64,
    pub cpu_usage_percent: u8,
}

#[derive(Debug, Clone)]
struct PendingAlert {
    alert: Alert,
    created_at: DateTime<Utc>,
    retry_count: u32,
}

pub struct AlertService {
    sender: mpsc::Sender<AlertServiceMessage>,
    response_receiver: Arc<Mutex<mpsc::Receiver<AlertServiceResponse>>>,
    is_running: Arc<AtomicBool>,
}

impl AlertService {
    pub fn new(
        config: AlertsConfig,
        notification_service: NotificationService,
        max_cpu_percent: u8,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(100);
        let (response_sender, response_receiver) = mpsc::channel(50);
        
        let is_running = Arc::new(AtomicBool::new(true));
        let is_running_clone = is_running.clone();

        tokio::spawn(async move {
            Self::run_worker(
                receiver,
                response_sender,
                config,
                notification_service,
                max_cpu_percent,
                is_running_clone,
            ).await;
        });

        Self {
            sender,
            response_receiver: Arc::new(Mutex::new(response_receiver)),
            is_running,
        }
    }

    pub async fn submit_data(&self, data: SensorData) -> anyhow::Result<()> {
        if !self.is_running.load(Ordering::Relaxed) {
            return Err(anyhow::anyhow!("预警服务已停止"));
        }

        self.sender
            .send(AlertServiceMessage::CheckData(data))
            .await?;

        Ok(())
    }

    pub async fn update_config(&self, config: AlertsConfig) -> anyhow::Result<()> {
        self.sender
            .send(AlertServiceMessage::UpdateConfig(config))
            .await?;
        Ok(())
    }

    pub async fn get_stats(&self) -> anyhow::Result<AlertServiceStats> {
        self.sender.send(AlertServiceMessage::GetStats).await?;
        
        let mut receiver = self.response_receiver.lock().await;
        match receiver.recv().await {
            Some(AlertServiceResponse::Stats(stats)) => Ok(stats),
            _ => Err(anyhow::anyhow!("获取统计信息失败")),
        }
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.is_running.store(false, Ordering::Relaxed);
        self.sender.send(AlertServiceMessage::Shutdown).await?;
        Ok(())
    }

    pub fn is_running(&self) -> bool {
        self.is_running.load(Ordering::Relaxed)
    }

    async fn run_worker(
        mut receiver: mpsc::Receiver<AlertServiceMessage>,
        response_sender: mpsc::Sender<AlertServiceResponse>,
        mut config: AlertsConfig,
        notification_service: NotificationService,
        max_cpu_percent: u8,
        is_running: Arc<AtomicBool>,
    ) {
        let mut alert_system = AlertSystem::new(&config);
        let cpu_limiter = CPULimiter::new(max_cpu_percent);
        
        let mut total_checks: u64 = 0;
        let mut alerts_generated: u64 = 0;
        let mut alerts_sent: u64 = 0;
        let mut pending_alerts: Vec<PendingAlert> = Vec::new();
        let start_time = Utc::now();

        log::info!("预警服务工作线程启动，CPU限制: {}%", max_cpu_percent);

        while is_running.load(Ordering::Relaxed) {
            cpu_limiter.limit().await;

            tokio::select! {
                Some(msg) = receiver.recv() => {
                    match msg {
                        AlertServiceMessage::CheckData(data) => {
                            total_checks += 1;
                            
                            if let Some(alert) = alert_system.check(&data) {
                                alerts_generated += 1;
                                log::warn!("检测到预警: {:?}", alert.alert_type);
                                
                                let pending = PendingAlert {
                                    alert: alert.clone(),
                                    created_at: Utc::now(),
                                    retry_count: 0,
                                };
                                pending_alerts.push(pending);
                                
                                match notification_service.notify(&alert).await {
                                    Ok(_) => {
                                        alerts_sent += 1;
                                        pending_alerts.retain(|p| p.alert.timestamp != alert.timestamp);
                                    }
                                    Err(e) => {
                                        log::error!("发送预警通知失败: {}", e);
                                    }
                                }

                                if let Err(e) = response_sender.send(AlertServiceResponse::AlertGenerated(alert)).await {
                                    log::error!("发送预警响应失败: {}", e);
                                }
                            }
                        }
                        AlertServiceMessage::UpdateConfig(new_config) => {
                            config = new_config;
                            alert_system = AlertSystem::new(&config);
                            log::info!("预警配置已更新");
                        }
                        AlertServiceMessage::GetStats => {
                            let uptime = Utc::now()
                                .signed_duration_since(start_time)
                                .num_seconds() as u64;
                            
                            let stats = AlertServiceStats {
                                total_checks,
                                alerts_generated,
                                alerts_sent,
                                pending_alerts: pending_alerts.len(),
                                uptime_seconds: uptime,
                                cpu_usage_percent: max_cpu_percent,
                            };

                            if let Err(e) = response_sender.send(AlertServiceResponse::Stats(stats)).await {
                                log::error!("发送统计响应失败: {}", e);
                            }
                        }
                        AlertServiceMessage::Shutdown => {
                            log::info!("预警服务收到关闭信号");
                            break;
                        }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(100)) => {
                    if !pending_alerts.is_empty() {
                        Self::retry_pending_alerts(
                            &mut pending_alerts,
                            &notification_service,
                            &mut alerts_sent,
                        ).await;
                    }
                }
            }
        }

        log::info!("预警服务工作线程已退出");
        log::info!("最终统计: 检查={}, 预警生成={}, 预警发送={}, 待处理={}",
            total_checks, alerts_generated, alerts_sent, pending_alerts.len());
    }

    async fn retry_pending_alerts(
        pending_alerts: &mut Vec<PendingAlert>,
        notification_service: &NotificationService,
        alerts_sent: &mut u64,
    ) {
        let now = Utc::now();
        let mut to_remove = Vec::new();

        for (i, pending) in pending_alerts.iter_mut().enumerate() {
            let elapsed = now.signed_duration_since(pending.created_at);
            
            let retry_interval = match pending.retry_count {
                0 => Duration::from_secs(5),
                1 => Duration::from_secs(15),
                2 => Duration::from_secs(30),
                3 => Duration::from_secs(60),
                _ => Duration::from_secs(300),
            };

            if elapsed.num_seconds() >= retry_interval.as_secs() as i64 {
                pending.retry_count += 1;
                
                match notification_service.notify(&pending.alert).await {
                    Ok(_) => {
                        *alerts_sent += 1;
                        to_remove.push(i);
                        log::info!("重试成功发送预警: {:?}", pending.alert.alert_type);
                    }
                    Err(e) => {
                        log::warn!("重试发送预警失败 (第{}次): {}", pending.retry_count, e);
                    }
                }
            }
        }

        for &i in to_remove.iter().rev() {
            pending_alerts.remove(i);
        }
    }
}

pub struct AlertAggregator {
    alerts: Mutex<Vec<Alert>>,
    max_alerts: usize,
    cooldown_seconds: u64,
    last_alert_time: Mutex<Option<DateTime<Utc>>>,
}

impl AlertAggregator {
    pub fn new(max_alerts: usize, cooldown_seconds: u64) -> Self {
        Self {
            alerts: Mutex::new(Vec::with_capacity(max_alerts)),
            max_alerts,
            cooldown_seconds,
            last_alert_time: Mutex::new(None),
        }
    }

    pub async fn add_alert(&self, alert: Alert) -> bool {
        let mut last_time = self.last_alert_time.lock().await;
        
        if let Some(last) = *last_time {
            let elapsed = Utc::now().signed_duration_since(last);
            if elapsed.num_seconds() < self.cooldown_seconds as i64 {
                log::debug!("预警冷却中，忽略重复预警");
                return false;
            }
        }

        let mut alerts = self.alerts.lock().await;
        
        if alerts.len() >= self.max_alerts {
            alerts.remove(0);
        }
        
        alerts.push(alert);
        *last_time = Some(Utc::now());
        
        true
    }

    pub async fn get_recent_alerts(&self, count: usize) -> Vec<Alert> {
        let alerts = self.alerts.lock().await;
        let start = alerts.len().saturating_sub(count);
        alerts[start..].to_vec()
    }

    pub async fn clear(&self) {
        let mut alerts = self.alerts.lock().await;
        alerts.clear();
        let mut last_time = self.last_alert_time.lock().await;
        *last_time = None;
    }
}

pub struct AlertThrottler {
    alert_counts: Mutex<HashMap<AlertType, AlertCounter>>,
    max_per_minute: u32,
    max_per_hour: u32,
}

#[derive(Debug, Clone)]
struct AlertCounter {
    count_minute: u32,
    count_hour: u32,
    last_minute_reset: DateTime<Utc>,
    last_hour_reset: DateTime<Utc>,
}

impl AlertThrottler {
    pub fn new(max_per_minute: u32, max_per_hour: u32) -> Self {
        Self {
            alert_counts: Mutex::new(HashMap::new()),
            max_per_minute,
            max_per_hour,
        }
    }

    pub async fn can_send(&self, alert_type: &AlertType) -> bool {
        let mut counts = self.alert_counts.lock().await;
        let now = Utc::now();
        
        let counter = counts.entry(alert_type.clone()).or_insert(AlertCounter {
            count_minute: 0,
            count_hour: 0,
            last_minute_reset: now,
            last_hour_reset: now,
        });

        if now.signed_duration_since(counter.last_minute_reset).num_seconds() >= 60 {
            counter.count_minute = 0;
            counter.last_minute_reset = now;
        }

        if now.signed_duration_since(counter.last_hour_reset).num_seconds() >= 3600 {
            counter.count_hour = 0;
            counter.last_hour_reset = now;
        }

        if counter.count_minute >= self.max_per_minute {
            log::warn!("预警频率限制: 每分钟最多 {} 条", self.max_per_minute);
            return false;
        }

        if counter.count_hour >= self.max_per_hour {
            log::warn!("预警频率限制: 每小时最多 {} 条", self.max_per_hour);
            return false;
        }

        counter.count_minute += 1;
        counter.count_hour += 1;
        
        true
    }

    pub async fn reset(&self) {
        let mut counts = self.alert_counts.lock().await;
        counts.clear();
    }
}
