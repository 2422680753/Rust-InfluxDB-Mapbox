mod config;
mod sensor;
mod storage;
mod alert;
mod notification;
mod filter;
mod cache;

use std::sync::Arc;
use tokio::time::{sleep, Duration, Instant};

use crate::config::Config;
use crate::sensor::SensorData;
use crate::storage::ReliableStorage;
use crate::alert::AlertSystem;
use crate::notification::NotificationService;
use crate::filter::DataFilter;
use crate::cache::LocalCache;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    log::info!("========================================");
    log::info!("  极地环境监测系统 v0.2.0 启动");
    log::info!("  功能: 数据采集 + 异常过滤 + 本地缓存 + 断点续传");
    log::info!("========================================");

    let config = match Config::from_file("config.toml") {
        Ok(c) => {
            log::info!("配置文件加载成功");
            c
        }
        Err(e) => {
            log::warn!("无法加载配置文件，使用默认配置: {}", e);
            Config::default()
        }
    };

    log::info!("站点名称: {}", config.collection.station_name);
    log::info!("采集间隔: {} 秒", config.collection.interval_seconds);
    log::info!("缓存容量: {} 条", config.cache.max_cache_size);
    log::info!("异常过滤: 范围={}, Z-score={}, IQR={}, 移动平均={}",
        config.filter.enable_range_check,
        config.filter.enable_zscore_check,
        config.filter.enable_iqr_check,
        config.filter.enable_moving_average);

    let cache = match LocalCache::new(&config.cache).await {
        Ok(c) => {
            let stats = c.get_stats().await?;
            log::info!("本地缓存初始化成功: {}", stats);
            Arc::new(c)
        }
        Err(e) => {
            log::error!("本地缓存初始化失败: {}", e);
            return Err(e.into());
        }
    };

    let storage = match ReliableStorage::new(
        &config.influxdb,
        &config.retry,
        cache.clone(),
    ).await {
        Ok(s) => {
            log::info!("可靠存储系统初始化成功");
            Arc::new(s)
        }
        Err(e) => {
            log::error!("存储系统初始化失败: {}", e);
            return Err(e.into());
        }
    };

    let mut data_filter = DataFilter::new(&config.filter);
    log::info!("数据过滤器初始化完成");

    let alert_system = Arc::new(AlertSystem::new(&config.alerts));
    let notification_service = Arc::new(NotificationService::new(&config.notifications));

    log::info!("执行启动时数据恢复检查...");
    match storage.check_and_recover().await {
        Ok(status) => {
            if status.pending_count > 0 || status.failed_count > 0 {
                log::info!("启动恢复完成: {}", status);
            } else {
                log::info!("启动恢复完成: 无待发送数据");
            }
        }
        Err(e) => {
            log::error!("启动恢复检查失败: {}", e);
        }
    }

    let collection_interval = Duration::from_secs(config.collection.interval_seconds);
    let cleanup_interval = Duration::from_secs(config.cache.cleanup_interval_hours * 3600);
    let mut last_cleanup = Instant::now();

    let mut iteration = 0;
    loop {
        iteration += 1;
        let cycle_start = Instant::now();

        log::info!("");
        log::info!("========== 第 {} 次采集周期开始 ==========", iteration);

        if last_cleanup.elapsed() >= cleanup_interval {
            log::info!("执行定期缓存清理...");
            match storage.cleanup_old_data(config.cache.retention_period_hours).await {
                Ok(cleaned) => {
                    if cleaned > 0 {
                        log::info!("清理了 {} 条过期数据", cleaned);
                    }
                }
                Err(e) => {
                    log::error!("清理失败: {}", e);
                }
            }
            last_cleanup = Instant::now();
        }

        log::info!("当前网络状态: {}", if storage.is_online() { "在线" } else { "离线" });

        let cache_stats = cache.get_stats().await?;
        log::info!("缓存状态: {}", cache_stats);

        if storage.is_online() && (cache_stats.pending_count > 0 || cache_stats.failed_count > 0) {
            log::info!("网络在线，检查是否有待补发数据...");
            match storage.check_and_recover().await {
                Ok(status) => {
                    if status.pending_count > 0 || status.failed_count > 0 {
                        log::info!("补发完成: {}", status);
                    }
                }
                Err(e) => {
                    log::error!("补发过程中出错: {}", e);
                }
            }
        }

        log::info!("开始传感器数据采集...");
        let raw_data = match SensorData::collect() {
            Ok(d) => {
                log::info!("原始数据采集成功: 温度={:.2}°C, 风速={:.2}m/s, 气压={:.2}hPa",
                    d.temperature, d.wind_speed, d.pressure);
                d
            }
            Err(e) => {
                log::error!("传感器数据采集失败: {}", e);
                log::info!("等待下次采集周期...");
                sleep_until_next_cycle(cycle_start, collection_interval).await;
                continue;
            }
        };

        log::info!("开始异常值过滤...");
        let filter_stats = data_filter.get_history_stats();
        log::debug!("过滤器历史数据量: {}, 统计准备就绪: {}", 
            filter_stats.temperature_count, filter_stats.is_ready);

        let filter_result = data_filter.filter(&raw_data);

        if !filter_result.applied_methods.is_empty() {
            log::info!("应用的过滤方法: {:?}", filter_result.applied_methods);
        }

        if !filter_result.errors.is_empty() {
            log::warn!("检测到 {} 个异常:", filter_result.errors.len());
            for error in &filter_result.errors {
                log::warn!("  - [{}] {}: 原始值={:.2}, 建议值={:?}",
                    error.field,
                    error.message,
                    error.original_value,
                    error.suggested_value
                );
            }
        }

        let processed_data = if filter_result.is_valid {
            if let Some(filtered) = filter_result.filtered_data {
                if !filter_result.errors.is_empty() && config.filter.auto_correct {
                    log::info!("数据已自动修正，使用修正后的数据");
                }
                filtered
            } else {
                log::error!("过滤结果异常，标记为无效");
                sleep_until_next_cycle(cycle_start, collection_interval).await;
                continue;
            }
        } else {
            log::error!("数据过滤失败，放弃本次采集数据");
            
            if !filter_result.errors.is_empty() {
                let alert_message = format!(
                    "数据采集异常 - 检测到 {} 个过滤错误。请检查传感器状态。",
                    filter_result.errors.len()
                );
                log::warn!("发送数据异常通知");
            }
            
            sleep_until_next_cycle(cycle_start, collection_interval).await;
            continue;
        };

        log::info!("处理后的数据: 温度={:.2}°C, 风速={:.2}m/s, 气压={:.2}hPa",
            processed_data.temperature, processed_data.wind_speed, processed_data.pressure);

        log::info!("开始数据存储流程（先缓存后发送）...");
        if let Err(e) = storage.write_with_retry(&processed_data).await {
            log::error!("存储流程出错: {}", e);
        }

        log::info!("检查极端天气预警...");
        if let Some(alert) = alert_system.check(&processed_data) {
            log::warn!("========== 极端天气预警 ==========");
            log::warn!("类型: {:?}", alert.alert_type);
            log::warn!("详情: {}", alert.message);
            log::warn!("当前值: {:.2}, 阈值: {:.2}", alert.current_value, alert.threshold);
            log::warn!("===================================");
            
            log::info!("发送预警通知...");
            if let Err(e) = notification_service.notify(&alert).await {
                log::error!("发送预警通知失败: {}", e);
            }
        } else {
            log::info!("无极端天气预警");
        }

        let cycle_duration = cycle_start.elapsed();
        log::info!("");
        log::info!("第 {} 次采集周期完成，耗时: {:?}", iteration, cycle_duration);
        log::info!("网络状态: {}", if storage.is_online() { "在线" } else { "离线" });

        let updated_stats = cache.get_stats().await?;
        log::info!("缓存状态: {}", updated_stats);

        sleep_until_next_cycle(cycle_start, collection_interval).await;
    }
}

async fn sleep_until_next_cycle(start: Instant, interval: Duration) {
    let elapsed = start.elapsed();
    if elapsed < interval {
        let remaining = interval - elapsed;
        log::info!("等待 {:?} 后进入下一个周期...", remaining);
        sleep(remaining).await;
    } else {
        log::warn!("本周期耗时 {:?} 超过设定间隔 {:?}，立即进入下一周期", elapsed, interval);
    }
}
