use serde::Deserialize;
use std::fs;

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub collection: CollectionConfig,
    pub influxdb: InfluxDBConfig,
    pub alerts: AlertsConfig,
    pub notifications: NotificationsConfig,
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
        }
    }
}
