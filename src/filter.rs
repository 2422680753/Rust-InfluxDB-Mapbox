use crate::config::FilterConfig;
use crate::sensor::SensorData;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum FilterError {
    #[error("数据值超出物理合理范围: {0}")]
    OutOfPhysicalRange(String),
    #[error("Z-score超出阈值: {actual:.2} > {threshold:.2}")]
    ZScoreOutOfThreshold { actual: f64, threshold: f64 },
    #[error("IQR检测到异常值")]
    IQROutlierDetected,
    #[error("与历史值偏差过大")]
    DeviationTooLarge,
    #[error("连续异常点检测")]
    ConsecutiveAnomaly,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FilterMethod {
    RangeCheck,
    ZScore,
    IQR,
    MovingAverage,
    ConsecutiveCheck,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterResult {
    pub is_valid: bool,
    pub filtered_data: Option<SensorData>,
    pub errors: Vec<FilterErrorDetail>,
    pub applied_methods: Vec<FilterMethod>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterErrorDetail {
    pub method: FilterMethod,
    pub field: String,
    pub message: String,
    pub original_value: f64,
    pub suggested_value: Option<f64>,
}

pub struct DataFilter {
    config: FilterConfig,
    history: DataHistory,
    consecutive_anomaly_count: usize,
}

struct DataHistory {
    temperature: VecDeque<f64>,
    wind_speed: VecDeque<f64>,
    pressure: VecDeque<f64>,
    humidity: VecDeque<f64>,
    solar_radiation: VecDeque<f64>,
    max_size: usize,
}

impl DataHistory {
    fn new(max_size: usize) -> Self {
        Self {
            temperature: VecDeque::with_capacity(max_size),
            wind_speed: VecDeque::with_capacity(max_size),
            pressure: VecDeque::with_capacity(max_size),
            humidity: VecDeque::with_capacity(max_size),
            solar_radiation: VecDeque::with_capacity(max_size),
            max_size,
        }
    }

    fn add(&mut self, data: &SensorData) {
        self.add_to_deque(&mut self.temperature, data.temperature);
        self.add_to_deque(&mut self.wind_speed, data.wind_speed);
        self.add_to_deque(&mut self.pressure, data.pressure);
        self.add_to_deque(&mut self.humidity, data.humidity);
        self.add_to_deque(&mut self.solar_radiation, data.solar_radiation);
    }

    fn add_to_deque(&self, deque: &mut VecDeque<f64>, value: f64) {
        if deque.len() >= self.max_size {
            deque.pop_front();
        }
        deque.push_back(value);
    }

    fn is_ready(&self) -> bool {
        self.temperature.len() >= 5
    }

    fn temperature_values(&self) -> Vec<f64> {
        self.temperature.iter().copied().collect()
    }

    fn wind_speed_values(&self) -> Vec<f64> {
        self.wind_speed.iter().copied().collect()
    }

    fn pressure_values(&self) -> Vec<f64> {
        self.pressure.iter().copied().collect()
    }
}

impl DataFilter {
    pub fn new(config: &FilterConfig) -> Self {
        Self {
            config: config.clone(),
            history: DataHistory::new(config.history_window_size),
            consecutive_anomaly_count: 0,
        }
    }

    pub fn filter(&mut self, data: &SensorData) -> FilterResult {
        let mut errors = Vec::new();
        let mut applied_methods = Vec::new();
        let mut corrected_data = data.clone();
        let mut is_valid = true;

        log::debug!("开始过滤数据: 温度={:.2}°C, 风速={:.2}m/s, 气压={:.2}hPa",
            data.temperature, data.wind_speed, data.pressure);

        if self.config.enable_range_check {
            applied_methods.push(FilterMethod::RangeCheck);
            if let Err(e) = self.range_check(data, &mut corrected_data) {
                errors.push(e);
            }
        }

        if self.config.enable_zscore_check && self.history.is_ready() {
            applied_methods.push(FilterMethod::ZScore);
            if let Err(e) = self.zscore_check(data, &mut corrected_data) {
                errors.push(e);
            }
        }

        if self.config.enable_iqr_check && self.history.is_ready() {
            applied_methods.push(FilterMethod::IQR);
            if let Err(e) = self.iqr_check(data, &mut corrected_data) {
                errors.push(e);
            }
        }

        if self.config.enable_moving_average && self.history.is_ready() {
            applied_methods.push(FilterMethod::MovingAverage);
            if let Err(e) = self.moving_average_check(data, &mut corrected_data) {
                errors.push(e);
            }
        }

        if self.config.enable_consecutive_check {
            applied_methods.push(FilterMethod::ConsecutiveCheck);
            if errors.is_empty() {
                self.consecutive_anomaly_count = 0;
            } else {
                self.consecutive_anomaly_count += 1;
                if self.consecutive_anomaly_count >= self.config.consecutive_anomaly_threshold {
                    errors.push(FilterErrorDetail {
                        method: FilterMethod::ConsecutiveCheck,
                        field: "all".to_string(),
                        message: format!("连续 {} 次检测到异常数据", self.consecutive_anomaly_count),
                        original_value: 0.0,
                        suggested_value: None,
                    });
                }
            }
        }

        if errors.is_empty() {
            self.history.add(data);
        } else if self.config.auto_correct && errors.iter().all(|e| e.suggested_value.is_some()) {
            self.history.add(&corrected_data);
            log::warn!("数据已自动修正: 原始={:?}, 修正后={:?}", data, corrected_data);
        } else {
            is_valid = false;
            log::error!("数据过滤失败，检测到 {} 个异常", errors.len());
        }

        FilterResult {
            is_valid,
            filtered_data: if is_valid { Some(corrected_data) } else { None },
            errors,
            applied_methods,
        }
    }

    fn range_check(&self, data: &SensorData, corrected: &mut SensorData) -> Result<(), FilterErrorDetail> {
        if data.temperature < self.config.temperature_min || data.temperature > self.config.temperature_max {
            let suggested = if data.temperature < self.config.temperature_min {
                self.config.temperature_min
            } else {
                self.config.temperature_max
            };
            
            if self.config.auto_correct {
                corrected.temperature = suggested;
                log::warn!("温度超出范围，已自动修正: {:.2} -> {:.2}", data.temperature, suggested);
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::RangeCheck,
                field: "temperature".to_string(),
                message: format!(
                    "温度值 {:.2}°C 超出合理范围 [{:.2}, {:.2}]",
                    data.temperature, self.config.temperature_min, self.config.temperature_max
                ),
                original_value: data.temperature,
                suggested_value: if self.config.auto_correct { Some(suggested) } else { None },
            });
        }

        if data.wind_speed < 0.0 || data.wind_speed > self.config.wind_speed_max {
            let suggested = data.wind_speed.min(self.config.wind_speed_max).max(0.0);
            
            if self.config.auto_correct {
                corrected.wind_speed = suggested;
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::RangeCheck,
                field: "wind_speed".to_string(),
                message: format!(
                    "风速值 {:.2} m/s 超出合理范围 [0, {:.2}]",
                    data.wind_speed, self.config.wind_speed_max
                ),
                original_value: data.wind_speed,
                suggested_value: if self.config.auto_correct { Some(suggested) } else { None },
            });
        }

        if data.pressure < self.config.pressure_min || data.pressure > self.config.pressure_max {
            let suggested = data.pressure
                .min(self.config.pressure_max)
                .max(self.config.pressure_min);
            
            if self.config.auto_correct {
                corrected.pressure = suggested;
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::RangeCheck,
                field: "pressure".to_string(),
                message: format!(
                    "气压值 {:.2} hPa 超出合理范围 [{:.2}, {:.2}]",
                    data.pressure, self.config.pressure_min, self.config.pressure_max
                ),
                original_value: data.pressure,
                suggested_value: if self.config.auto_correct { Some(suggested) } else { None },
            });
        }

        if data.humidity < 0.0 || data.humidity > 100.0 {
            let suggested = data.humidity.min(100.0).max(0.0);
            
            if self.config.auto_correct {
                corrected.humidity = suggested;
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::RangeCheck,
                field: "humidity".to_string(),
                message: format!(
                    "湿度值 {:.2}% 超出合理范围 [0, 100]",
                    data.humidity
                ),
                original_value: data.humidity,
                suggested_value: if self.config.auto_correct { Some(suggested) } else { None },
            });
        }

        if data.solar_radiation < 0.0 || data.solar_radiation > self.config.solar_radiation_max {
            let suggested = data.solar_radiation
                .min(self.config.solar_radiation_max)
                .max(0.0);
            
            if self.config.auto_correct {
                corrected.solar_radiation = suggested;
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::RangeCheck,
                field: "solar_radiation".to_string(),
                message: format!(
                    "太阳辐射值 {:.2} W/m² 超出合理范围 [0, {:.2}]",
                    data.solar_radiation, self.config.solar_radiation_max
                ),
                original_value: data.solar_radiation,
                suggested_value: if self.config.auto_correct { Some(suggested) } else { None },
            });
        }

        Ok(())
    }

    fn zscore_check(&self, data: &SensorData, corrected: &mut SensorData) -> Result<(), FilterErrorDetail> {
        let temp_values = self.history.temperature_values();
        let wind_values = self.history.wind_speed_values();
        let pressure_values = self.history.pressure_values();

        if let Err(e) = self.check_zscore_for_field(
            "temperature",
            data.temperature,
            &temp_values,
            self.config.zscore_threshold,
            &mut corrected.temperature,
        ) {
            return Err(e);
        }

        if let Err(e) = self.check_zscore_for_field(
            "wind_speed",
            data.wind_speed,
            &wind_values,
            self.config.zscore_threshold,
            &mut corrected.wind_speed,
        ) {
            return Err(e);
        }

        if let Err(e) = self.check_zscore_for_field(
            "pressure",
            data.pressure,
            &pressure_values,
            self.config.zscore_threshold,
            &mut corrected.pressure,
        ) {
            return Err(e);
        }

        Ok(())
    }

    fn check_zscore_for_field(
        &self,
        field: &str,
        value: f64,
        history: &[f64],
        threshold: f64,
        corrected_value: &mut f64,
    ) -> Result<(), FilterErrorDetail> {
        if history.len() < 3 {
            return Ok(());
        }

        let mean = statistical::mean(history);
        let std_dev = statistical::standard_deviation(history, None);

        if std_dev < 1e-10 {
            return Ok(());
        }

        let z_score = (value - mean) / std_dev;

        if z_score.abs() > threshold {
            let suggested = mean;
            
            if self.config.auto_correct {
                *corrected_value = suggested;
                log::warn!("{} Z-score异常，已用均值修正: {:.2} -> {:.2}", field, value, suggested);
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::ZScore,
                field: field.to_string(),
                message: format!(
                    "{} Z-score {:.2} 超出阈值 {:.2} (均值={:.2}, 标准差={:.2})",
                    field, z_score, threshold, mean, std_dev
                ),
                original_value: value,
                suggested_value: if self.config.auto_correct { Some(suggested) } else { None },
            });
        }

        Ok(())
    }

    fn iqr_check(&self, data: &SensorData, corrected: &mut SensorData) -> Result<(), FilterErrorDetail> {
        let temp_values = self.history.temperature_values();
        
        if temp_values.len() < 4 {
            return Ok(());
        }

        let mut sorted = temp_values.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let q1 = self.percentile(&sorted, 25.0);
        let q3 = self.percentile(&sorted, 75.0);
        let iqr = q3 - q1;
        let lower_bound = q1 - 1.5 * iqr;
        let upper_bound = q3 + 1.5 * iqr;

        if data.temperature < lower_bound || data.temperature > upper_bound {
            let median = self.percentile(&sorted, 50.0);
            
            if self.config.auto_correct {
                corrected.temperature = median;
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::IQR,
                field: "temperature".to_string(),
                message: format!(
                    "温度 {:.2}°C 超出IQR范围 [{:.2}, {:.2}] (Q1={:.2}, Q3={:.2}, IQR={:.2})",
                    data.temperature, lower_bound, upper_bound, q1, q3, iqr
                ),
                original_value: data.temperature,
                suggested_value: if self.config.auto_correct { Some(median) } else { None },
            });
        }

        Ok(())
    }

    fn percentile(&self, sorted: &[f64], percentile: f64) -> f64 {
        if sorted.is_empty() {
            return 0.0;
        }
        
        let index = (percentile / 100.0 * (sorted.len() - 1) as f64).round() as usize;
        sorted[index.min(sorted.len() - 1)]
    }

    fn moving_average_check(&self, data: &SensorData, corrected: &mut SensorData) -> Result<(), FilterErrorDetail> {
        let temp_values = self.history.temperature_values();
        let wind_values = self.history.wind_speed_values();

        if temp_values.len() < 3 {
            return Ok(());
        }

        let temp_ma = statistical::mean(&temp_values);
        let wind_ma = statistical::mean(&wind_values);

        let temp_deviation = (data.temperature - temp_ma).abs();
        let wind_deviation = (data.wind_speed - wind_ma).abs();

        if temp_deviation > self.config.moving_average_deviation_threshold {
            if self.config.auto_correct {
                corrected.temperature = temp_ma;
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::MovingAverage,
                field: "temperature".to_string(),
                message: format!(
                    "温度与移动平均偏差过大: {:.2}°C (当前={:.2}, MA={:.2}, 阈值={:.2})",
                    temp_deviation, data.temperature, temp_ma, self.config.moving_average_deviation_threshold
                ),
                original_value: data.temperature,
                suggested_value: if self.config.auto_correct { Some(temp_ma) } else { None },
            });
        }

        if wind_deviation > self.config.moving_average_deviation_threshold * 2.0 {
            if self.config.auto_correct {
                corrected.wind_speed = wind_ma;
            }
            
            return Err(FilterErrorDetail {
                method: FilterMethod::MovingAverage,
                field: "wind_speed".to_string(),
                message: format!(
                    "风速与移动平均偏差过大: {:.2} m/s (当前={:.2}, MA={:.2})",
                    wind_deviation, data.wind_speed, wind_ma
                ),
                original_value: data.wind_speed,
                suggested_value: if self.config.auto_correct { Some(wind_ma) } else { None },
            });
        }

        Ok(())
    }

    pub fn get_history_stats(&self) -> HistoryStatistics {
        HistoryStatistics {
            temperature_count: self.history.temperature.len(),
            is_ready: self.history.is_ready(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct HistoryStatistics {
    pub temperature_count: usize,
    pub is_ready: bool,
}
