use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::config::AlertsConfig;
use crate::sensor::SensorData;

#[derive(Debug, Clone, Serialize)]
pub enum AlertType {
    WindSpeedHigh,
    TemperatureLow,
    TemperatureHigh,
    PressureLow,
    PressureHigh,
}

#[derive(Debug, Clone, Serialize)]
pub struct Alert {
    pub alert_type: AlertType,
    pub message: String,
    pub timestamp: DateTime<Utc>,
    pub station_name: String,
    pub current_value: f64,
    pub threshold: f64,
}

pub struct AlertSystem {
    config: AlertsConfig,
}

impl AlertSystem {
    pub fn new(config: &AlertsConfig) -> Self {
        Self {
            config: config.clone(),
        }
    }

    pub fn check(&self, data: &SensorData) -> Option<Alert> {
        if data.wind_speed > self.config.wind_speed_threshold {
            return Some(Alert {
                alert_type: AlertType::WindSpeedHigh,
                message: format!(
                    "风速超过安全阈值! 当前风速: {:.1} m/s, 阈值: {:.1} m/s",
                    data.wind_speed, self.config.wind_speed_threshold
                ),
                timestamp: Utc::now(),
                station_name: data.station_name.clone(),
                current_value: data.wind_speed,
                threshold: self.config.wind_speed_threshold,
            });
        }

        if data.temperature < self.config.temperature_threshold_min {
            return Some(Alert {
                alert_type: AlertType::TemperatureLow,
                message: format!(
                    "温度过低! 当前温度: {:.1} °C, 最低阈值: {:.1} °C",
                    data.temperature, self.config.temperature_threshold_min
                ),
                timestamp: Utc::now(),
                station_name: data.station_name.clone(),
                current_value: data.temperature,
                threshold: self.config.temperature_threshold_min,
            });
        }

        if data.temperature > self.config.temperature_threshold_max {
            return Some(Alert {
                alert_type: AlertType::TemperatureHigh,
                message: format!(
                    "温度过高! 当前温度: {:.1} °C, 最高阈值: {:.1} °C",
                    data.temperature, self.config.temperature_threshold_max
                ),
                timestamp: Utc::now(),
                station_name: data.station_name.clone(),
                current_value: data.temperature,
                threshold: self.config.temperature_threshold_max,
            });
        }

        if data.pressure < self.config.pressure_threshold_min {
            return Some(Alert {
                alert_type: AlertType::PressureLow,
                message: format!(
                    "气压过低! 当前气压: {:.1} hPa, 最低阈值: {:.1} hPa",
                    data.pressure, self.config.pressure_threshold_min
                ),
                timestamp: Utc::now(),
                station_name: data.station_name.clone(),
                current_value: data.pressure,
                threshold: self.config.pressure_threshold_min,
            });
        }

        if data.pressure > self.config.pressure_threshold_max {
            return Some(Alert {
                alert_type: AlertType::PressureHigh,
                message: format!(
                    "气压过高! 当前气压: {:.1} hPa, 最高阈值: {:.1} hPa",
                    data.pressure, self.config.pressure_threshold_max
                ),
                timestamp: Utc::now(),
                station_name: data.station_name.clone(),
                current_value: data.pressure,
                threshold: self.config.pressure_threshold_max,
            });
        }

        None
    }
}

impl std::fmt::Display for AlertType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AlertType::WindSpeedHigh => write!(f, "WindSpeedHigh"),
            AlertType::TemperatureLow => write!(f, "TemperatureLow"),
            AlertType::TemperatureHigh => write!(f, "TemperatureHigh"),
            AlertType::PressureLow => write!(f, "PressureLow"),
            AlertType::PressureHigh => write!(f, "PressureHigh"),
        }
    }
}
