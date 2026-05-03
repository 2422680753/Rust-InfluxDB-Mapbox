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
        }
    }
}
