mod config;
mod sensor;
mod storage;
mod alert;
mod notification;
mod filter;
mod cache;
mod calibration;
mod queue;
mod mapbox;
mod alert_service;

use std::sync::Arc;
use tokio::time::{sleep, Duration, Instant};

use crate::config::Config;
use crate::sensor::SensorData;
use crate::storage::ReliableStorage;
use crate::notification::NotificationService;
use crate::filter::DataFilter;
use crate::cache::LocalCache;
use crate::calibration::{SensorCalibrator, RawSensorData, CalibratedData, CalibrationParams, PolynomialCoeffs};
use crate::queue::{AsyncQueue, DataValidator, InfluxDBWriter, RateLimiter, CPULimiter};
use crate::mapbox::{StationHeatmapManager, HeatmapPoint, TileCoord};
use crate::alert_service::AlertService;
use chrono::Utc;
use rand::Rng;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    log::info!("========================================");
    log::info!("  极地环境监测系统 v0.3.0 启动");
    log::info!("  功能: 多阶校准 + 异步队列 + 矢量切片 + 独立预警");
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
    log::info!("校准功能: {}", if config.calibration.enabled { "启用" } else { "禁用" });
    log::info!("Mapbox矢量切片: {}", if config.mapbox.enabled { "启用" } else { "禁用" });
    log::info!("独立预警服务: {}", if config.alert_service.enabled { "启用" } else { "禁用" });
    log::info!("预警服务CPU限制: {}%", config.alert_service.max_cpu_percent);

    let calibrator = if config.calibration.enabled {
        log::info!("初始化传感器校准器...");
        let calib_params = CalibrationParams {
            sensor_id: config.calibration.sensor_id.clone(),
            calibration_date: Utc::now(),
            temperature_coeffs: PolynomialCoeffs {
                order: config.calibration.temperature_order,
                coeffs: config.calibration.temperature_coeffs.clone(),
            },
            wind_speed_coeffs: PolynomialCoeffs {
                order: config.calibration.wind_speed_order,
                coeffs: config.calibration.wind_speed_coeffs.clone(),
            },
            pressure_coeffs: PolynomialCoeffs {
                order: config.calibration.pressure_order,
                coeffs: config.calibration.pressure_coeffs.clone(),
            },
            humidity_coeffs: PolynomialCoeffs {
                order: config.calibration.humidity_order,
                coeffs: config.calibration.humidity_coeffs.clone(),
            },
            reference_temp: config.calibration.reference_temp,
            temp_compensation_enabled: config.calibration.temp_compensation_enabled,
        };
        
        Some(SensorCalibrator::new(calib_params))
    } else {
        None
    };

    let cache = Arc::new(LocalCache::new(&config.cache).await?);
    let cache_stats = cache.get_stats().await?;
    log::info!("本地缓存初始化成功: {}", cache_stats);

    let storage = Arc::new(ReliableStorage::new(
        &config.influxdb,
        &config.retry,
        cache.clone(),
    ).await?);
    log::info!("可靠存储系统初始化成功");

    let async_queue = if config.queue.validation_enabled {
        log::info!("初始化异步写入队列...");
        let validator = DataValidator::new();
        let writer = InfluxDBWriter::new(
            &config.influxdb,
            config.queue.batch_size,
            config.queue.max_retries,
        );
        
        let queue = AsyncQueue::new(
            config.queue.max_queue_size,
            validator,
            writer,
            cache.clone(),
        );
        
        Some(queue)
    } else {
        None
    };

    let heatmap_manager = if config.mapbox.enabled {
        log::info!("初始化Mapbox矢量切片预渲染系统...");
        let prerender_zoom_levels: Vec<u8> = (config.mapbox.prerender_zoom_min..=config.mapbox.prerender_zoom_max).collect();
        let station_coords = vec![
            (config.collection.station_latitude, config.collection.station_longitude),
        ];
        
        let manager = StationHeatmapManager::new(
            config.mapbox.cache_size,
            prerender_zoom_levels,
            station_coords,
            config.mapbox.max_heatmap_points,
        );
        
        Some(manager)
    } else {
        None
    };

    let alert_service = if config.alert_service.enabled {
        log::info!("初始化独立预警服务...");
        let notification_service = NotificationService::new(&config.notifications);
        
        let service = AlertService::new(
            config.alerts.clone(),
            notification_service,
            config.alert_service.max_cpu_percent,
        );
        
        Some(service)
    } else {
        None
    };

    let mut data_filter = DataFilter::new(&config.filter);
    let alert_system = crate::alert::AlertSystem::new(&config.alerts);
    let notification_service = NotificationService::new(&config.notifications);

    let main_cpu_limiter = CPULimiter::new(80);
    log::info!("主循环CPU限制: 80%");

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
    let mut last_prerender = Instant::now();
    let prerender_interval = Duration::from_secs(600);

    let mut iteration = 0;
    loop {
        iteration += 1;
        let cycle_start = Instant::now();

        main_cpu_limiter.limit().await;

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

        if let Some(ref queue) = async_queue {
            let queue_stats = queue.get_stats();
            log::info!("队列状态: {}", queue_stats);
        }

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
        let raw_data = match collect_raw_data(&config) {
            Ok(d) => {
                log::info!("原始数据采集成功: 温度={:.2}°C, 风速={:.2}m/s, 气压={:.2}hPa, 板载温度={:.2}°C",
                    d.raw_temperature, d.raw_wind_speed, d.raw_pressure, d.board_temperature);
                d
            }
            Err(e) => {
                log::error!("传感器数据采集失败: {}", e);
                log::info!("等待下次采集周期...");
                sleep_until_next_cycle(cycle_start, collection_interval).await;
                continue;
            }
        };

        let calibrated_data = if let Some(ref mut calibrator) = calibrator {
            log::info!("执行传感器校准（多阶温度补偿）...");
            match calibrator.calibrate(&raw_data) {
                Ok(calibrated) => {
                    log::info!("校准完成: 温度补偿={}, 原始={:.2}°C -> 校准后={:.2}°C",
                        if calibrated.compensation_applied { "已应用" } else { "未应用" },
                        raw_data.raw_temperature,
                        calibrated.calibrated_temperature);
                    log::debug!("校准详情: 风速={:.2}->{:.2}, 气压={:.2}->{:.2}, 湿度={:.2}->{:.2}",
                        raw_data.raw_wind_speed, calibrated.calibrated_wind_speed,
                        raw_data.raw_pressure, calibrated.calibrated_pressure,
                        raw_data.raw_humidity, calibrated.calibrated_humidity);
                    
                    Some(calibrated)
                }
                Err(e) => {
                    log::error!("校准失败: {}", e);
                    None
                }
            }
        } else {
            None
        };

        let sensor_data = if let Some(ref calibrated) = calibrated_data {
            SensorData {
                timestamp: calibrated.timestamp,
                station_name: config.collection.station_name.clone(),
                temperature: calibrated.calibrated_temperature,
                wind_speed: calibrated.calibrated_wind_speed,
                wind_direction: calibrated.calibrated_wind_direction,
                pressure: calibrated.calibrated_pressure,
                humidity: calibrated.calibrated_humidity,
                solar_radiation: raw_data.raw_solar_radiation,
            }
        } else {
            SensorData {
                timestamp: raw_data.timestamp,
                station_name: config.collection.station_name.clone(),
                temperature: raw_data.raw_temperature,
                wind_speed: raw_data.raw_wind_speed,
                wind_direction: raw_data.raw_wind_direction,
                pressure: raw_data.raw_pressure,
                humidity: raw_data.raw_humidity,
                solar_radiation: raw_data.raw_solar_radiation,
            }
        };

        log::info!("开始异常值过滤...");
        let filter_stats = data_filter.get_history_stats();
        log::debug!("过滤器历史数据量: {}, 统计准备就绪: {}", 
            filter_stats.temperature_count, filter_stats.is_ready);

        let filter_result = data_filter.filter(&sensor_data);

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
            sleep_until_next_cycle(cycle_start, collection_interval).await;
            continue;
        };

        log::info!("处理后的数据: 温度={:.2}°C, 风速={:.2}m/s, 气压={:.2}hPa",
            processed_data.temperature, processed_data.wind_speed, processed_data.pressure);

        if let Some(ref heatmap_mgr) = heatmap_manager {
            log::info!("添加热力图数据点...");
            let heatmap_point = HeatmapPoint {
                lat: config.collection.station_latitude,
                lng: config.collection.station_longitude,
                value: processed_data.temperature,
                weight: 1.0,
                timestamp: Utc::now(),
            };
            heatmap_mgr.add_point(heatmap_point).await;

            if last_prerender.elapsed() >= prerender_interval {
                log::info!("执行Mapbox矢量瓦片预渲染...");
                heatmap_mgr.prerender().await;
                last_prerender = Instant::now();
            }
        }

        log::info!("开始数据存储流程...");
        if let Some(ref queue) = async_queue {
            log::info!("使用异步队列写入...");
            if let Err(e) = queue.send(processed_data.clone()).await {
                log::error!("异步队列写入失败: {}", e);
                
                log::info!("降级到直接存储...");
                if let Err(e) = storage.write_with_retry(&processed_data).await {
                    log::error!("直接存储也失败: {}", e);
                }
            }
        } else {
            log::info!("使用可靠存储直接写入...");
            if let Err(e) = storage.write_with_retry(&processed_data).await {
                log::error!("存储失败: {}", e);
            }
        }

        log::info!("检查极端天气预警...");
        if let Some(ref alert_svc) = alert_service {
            log::info!("提交数据到独立预警服务...");
            if let Err(e) = alert_svc.submit_data(processed_data.clone()).await {
                log::error!("提交到预警服务失败: {}", e);
                
                log::info!("降级到同步预警检查...");
                if let Some(alert) = alert_system.check(&processed_data) {
                    log::warn!("========== 极端天气预警 ==========");
                    log::warn!("类型: {:?}", alert.alert_type);
                    log::warn!("详情: {}", alert.message);
                    log::warn!("===================================");
                    
                    if let Err(e) = notification_service.notify(&alert).await {
                        log::error!("发送预警通知失败: {}", e);
                    }
                }
            }
        } else {
            if let Some(alert) = alert_system.check(&processed_data) {
                log::warn!("========== 极端天气预警 ==========");
                log::warn!("类型: {:?}", alert.alert_type);
                log::warn!("详情: {}", alert.message);
                log::warn!("===================================");
                
                log::info!("发送预警通知...");
                if let Err(e) = notification_service.notify(&alert).await {
                    log::error!("发送预警通知失败: {}", e);
                }
            } else {
                log::info!("无极端天气预警");
            }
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

fn collect_raw_data(config: &Config) -> anyhow::Result<RawSensorData> {
    let mut rng = rand::thread_rng();
    
    let raw_temperature = rng.gen_range(-35.0..0.0);
    let raw_wind_speed = rng.gen_range(0.0..35.0);
    let raw_wind_direction = rng.gen_range(0.0..360.0);
    let raw_pressure = rng.gen_range(985.0..1025.0);
    let raw_humidity = rng.gen_range(40.0..85.0);
    let raw_solar_radiation = rng.gen_range(0.0..450.0);
    
    let board_temperature = rng.gen_range(-10.0..25.0);

    Ok(RawSensorData {
        timestamp: Utc::now(),
        raw_temperature,
        raw_wind_speed,
        raw_wind_direction,
        raw_pressure,
        raw_humidity,
        raw_solar_radiation,
        board_temperature,
    })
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
