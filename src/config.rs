use serde::Deserialize;
use std::fs;

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub collection: CollectionConfig,
    pub influxdb: InfluxDBConfig,
    pub alerts: AlertsConfig,
    pub notifications: NotificationsConfig,
    pub filter: FilterConfig,
    pub cache: CacheConfig,
    pub retry: RetryConfig,
    pub calibration: CalibrationConfig,
    pub queue: QueueConfig,
    pub mapbox: MapboxConfig,
    pub alert_service: AlertServiceConfig,
}

#[derive(Debug, Deserialize, Clone)]
pub struct CollectionConfig {
    pub interval_seconds: u64,
    pub station_name: String,
    pub station_latitude: f64,
    pub station_longitude: f64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct InfluxDBConfig {
    pub url: String,
    pub database: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub connection_timeout_seconds: u64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct AlertsConfig {
    pub wind_speed_threshold: f64,
    pub temperature_threshold_min: f64,
    pub temperature_threshold_max: f64,
    pub pressure_threshold_min: f64,
    pub pressure_threshold_max: f64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct NotificationsConfig {
    pub webhook_url: Option<String>,
    pub email_recipients: Option<Vec<String>>,
    pub log_file: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct FilterConfig {
    pub enable_range_check: bool,
    pub enable_zscore_check: bool,
    pub enable_iqr_check: bool,
    pub enable_moving_average: bool,
    pub enable_consecutive_check: bool,
    pub auto_correct: bool,
    pub history_window_size: usize,
    pub temperature_min: f64,
    pub temperature_max: f64,
    pub wind_speed_max: f64,
    pub pressure_min: f64,
    pub pressure_max: f64,
    pub solar_radiation_max: f64,
    pub zscore_threshold: f64,
    pub moving_average_deviation_threshold: f64,
    pub consecutive_anomaly_threshold: usize,
}

#[derive(Debug, Deserialize, Clone)]
pub struct CacheConfig {
    pub database_path: String,
    pub max_cache_size: u32,
    pub evict_oldest_when_full: bool,
    pub max_retry_count: u32,
    pub cleanup_interval_hours: u32,
    pub retention_period_hours: u32,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RetryConfig {
    pub max_retries: u32,
    pub initial_delay_ms: u64,
    pub max_delay_ms: u64,
    pub multiplier: f64,
    pub enable_exponential_backoff: bool,
}

#[derive(Debug, Deserialize, Clone)]
pub struct CalibrationConfig {
    pub enabled: bool,
    pub sensor_id: String,
    pub reference_temp: f64,
    pub temp_compensation_enabled: bool,
    
    pub temperature_order: usize,
    pub temperature_coeffs: Vec<f64>,
    pub wind_speed_order: usize,
    pub wind_speed_coeffs: Vec<f64>,
    pub pressure_order: usize,
    pub pressure_coeffs: Vec<f64>,
    pub humidity_order: usize,
    pub humidity_coeffs: Vec<f64>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct QueueConfig {
    pub max_queue_size: usize,
    pub batch_size: usize,
    pub flush_interval_seconds: u64,
    pub validation_enabled: bool,
    pub max_retries: u32,
}

#[derive(Debug, Deserialize, Clone)]
pub struct MapboxConfig {
    pub enabled: bool,
    pub access_token: Option<String>,
    pub cache_size: usize,
    pub prerender_zoom_min: u8,
    pub prerender_zoom_max: u8,
    pub tile_expire_minutes: u32,
    pub max_heatmap_points: usize,
}

#[derive(Debug, Deserialize, Clone)]
pub struct AlertServiceConfig {
    pub enabled: bool,
    pub max_cpu_percent: u8,
    pub queue_size: usize,
    pub cooldown_seconds: u64,
    pub max_alerts_per_minute: u32,
    pub max_alerts_per_hour: u32,
    pub max_pending_alerts: usize,
}

impl Config {
    pub fn from_file(path: &str) -> anyhow::Result<Self> {
        let contents = fs::read_to_string(path)?;
        let config = toml::from_str(&contents)?;
        Ok(config)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            collection: CollectionConfig {
                interval_seconds: 600,
                station_name: "南极科考站-长城站".to_string(),
                station_latitude: -62.2055,
                station_longitude: -58.9630,
            },
            influxdb: InfluxDBConfig {
                url: "http://localhost:8086".to_string(),
                database: "polar_environment".to_string(),
                username: None,
                password: None,
                connection_timeout_seconds: 30,
            },
            alerts: AlertsConfig {
                wind_speed_threshold: 25.0,
                temperature_threshold_min: -50.0,
                temperature_threshold_max: 10.0,
                pressure_threshold_min: 980.0,
                pressure_threshold_max: 1050.0,
            },
            notifications: NotificationsConfig {
                webhook_url: None,
                email_recipients: None,
                log_file: Some("alerts.log".to_string()),
            },
            filter: FilterConfig {
                enable_range_check: true,
                enable_zscore_check: true,
                enable_iqr_check: true,
                enable_moving_average: true,
                enable_consecutive_check: true,
                auto_correct: true,
                history_window_size: 50,
                temperature_min: -80.0,
                temperature_max: 15.0,
                wind_speed_max: 50.0,
                pressure_min: 950.0,
                pressure_max: 1080.0,
                solar_radiation_max: 800.0,
                zscore_threshold: 3.0,
                moving_average_deviation_threshold: 10.0,
                consecutive_anomaly_threshold: 3,
            },
            cache: CacheConfig {
                database_path: "./data/cache.db".to_string(),
                max_cache_size: 10000,
                evict_oldest_when_full: true,
                max_retry_count: 10,
                cleanup_interval_hours: 24,
                retention_period_hours: 168,
            },
            retry: RetryConfig {
                max_retries: 5,
                initial_delay_ms: 1000,
                max_delay_ms: 30000,
                multiplier: 2.0,
                enable_exponential_backoff: true,
            },
            calibration: CalibrationConfig {
                enabled: true,
                sensor_id: "polar_sensor_001".to_string(),
                reference_temp: 20.0,
                temp_compensation_enabled: true,
                temperature_order: 3,
                temperature_coeffs: vec![-0.15, 1.002, 0.001, 0.00001],
                wind_speed_order: 2,
                wind_speed_coeffs: vec![0.02, 0.995, 0.0005],
                pressure_order: 1,
                pressure_coeffs: vec![-0.5, 1.001],
                humidity_order: 2,
                humidity_coeffs: vec![-0.3, 1.005, -0.001],
            },
            queue: QueueConfig {
                max_queue_size: 1000,
                batch_size: 50,
                flush_interval_seconds: 5,
                validation_enabled: true,
                max_retries: 3,
            },
            mapbox: MapboxConfig {
                enabled: true,
                access_token: None,
                cache_size: 1000,
                prerender_zoom_min: 4,
                prerender_zoom_max: 12,
                tile_expire_minutes: 30,
                max_heatmap_points: 10000,
            },
            alert_service: AlertServiceConfig {
                enabled: true,
                max_cpu_percent: 50,
                queue_size: 100,
                cooldown_seconds: 60,
                max_alerts_per_minute: 10,
                max_alerts_per_hour: 50,
                max_pending_alerts: 50,
            },
        }
    }
}
