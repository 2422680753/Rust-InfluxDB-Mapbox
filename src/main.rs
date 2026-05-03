mod config;
mod sensor;
mod storage;
mod alert;
mod notification;

use std::sync::Arc;
use tokio::time::{sleep, Duration};

use crate::config::Config;
use crate::sensor::SensorData;
use crate::storage::InfluxDBStorage;
use crate::alert::AlertSystem;
use crate::notification::NotificationService;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    log::info!("极地环境监测系统启动...");

    let config = Config::from_file("config.toml")?;
    log::info!("配置加载成功: {:?}", config);

    let storage = Arc::new(InfluxDBStorage::new(&config.influxdb).await?);
    let alert_system = Arc::new(AlertSystem::new(&config.alerts));
    let notification_service = Arc::new(NotificationService::new(&config.notifications));

    let collection_interval = Duration::from_secs(config.collection.interval_seconds);
    log::info!("数据采集间隔: {:?}", collection_interval);

    let mut iteration = 0;
    loop {
        iteration += 1;
        log::info!("开始第 {} 次数据采集", iteration);

        let sensor_data = SensorData::collect()?;
        log::info!("采集到的数据: {:?}", sensor_data);

        if let Err(e) = storage.write_data(&sensor_data).await {
            log::error!("写入数据失败: {}", e);
        }

        if let Some(alert) = alert_system.check(&sensor_data) {
            log::warn!("检测到警告: {:?}", alert);
            
            if let Err(e) = notification_service.notify(&alert).await {
                log::error!("发送通知失败: {}", e);
            }
        }

        log::info!("第 {} 次采集完成，等待下次采集...", iteration);
        sleep(collection_interval).await;
    }
}
