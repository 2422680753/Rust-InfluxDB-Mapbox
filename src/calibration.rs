use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CalibrationError {
    #[error("校准参数无效: {0}")]
    InvalidParameter(String),
    #[error("温度补偿计算失败: {0}")]
    CompensationFailed(String),
    #[error("校准数据不足")]
    InsufficientData,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CalibrationParams {
    pub sensor_id: String,
    pub calibration_date: DateTime<Utc>,
    
    pub temperature_coeffs: PolynomialCoeffs,
    pub wind_speed_coeffs: PolynomialCoeffs,
    pub pressure_coeffs: PolynomialCoeffs,
    pub humidity_coeffs: PolynomialCoeffs,
    
    pub reference_temp: f64,
    pub temp_compensation_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolynomialCoeffs {
    pub order: usize,
    pub coeffs: Vec<f64>,
}

impl PolynomialCoeffs {
    pub fn new(order: usize) -> Self {
        Self {
            order,
            coeffs: vec![0.0; order + 1],
        }
    }

    pub fn evaluate(&self, x: f64) -> f64 {
        let mut result = 0.0;
        for (i, &coeff) in self.coeffs.iter().enumerate() {
            result += coeff * x.powi(i as i32);
        }
        result
    }

    pub fn from_linear(slope: f64, intercept: f64) -> Self {
        Self {
            order: 1,
            coeffs: vec![intercept, slope],
        }
    }

    pub fn from_quadratic(a: f64, b: f64, c: f64) -> Self {
        Self {
            order: 2,
            coeffs: vec![c, b, a],
        }
    }

    pub fn from_cubic(a: f64, b: f64, c: f64, d: f64) -> Self {
        Self {
            order: 3,
            coeffs: vec![d, c, b, a],
        }
    }
}

#[derive(Debug, Clone)]
pub struct RawSensorData {
    pub timestamp: DateTime<Utc>,
    pub raw_temperature: f64,
    pub raw_wind_speed: f64,
    pub raw_wind_direction: f64,
    pub raw_pressure: f64,
    pub raw_humidity: f64,
    pub raw_solar_radiation: f64,
    pub board_temperature: f64,
}

#[derive(Debug, Clone)]
pub struct CalibratedData {
    pub timestamp: DateTime<Utc>,
    pub calibrated_temperature: f64,
    pub calibrated_wind_speed: f64,
    pub calibrated_wind_direction: f64,
    pub calibrated_pressure: f64,
    pub calibrated_humidity: f64,
    pub calibrated_solar_radiation: f64,
    pub compensation_applied: bool,
    pub temp_difference: f64,
}

pub struct SensorCalibrator {
    params: CalibrationParams,
    temp_history: VecDeque<(DateTime<Utc>, f64)>,
    max_history_size: usize,
}

impl SensorCalibrator {
    pub fn new(params: CalibrationParams) -> Self {
        Self {
            params,
            temp_history: VecDeque::new(),
            max_history_size: 100,
        }
    }

    pub fn with_default_params(sensor_id: &str) -> Self {
        let params = CalibrationParams {
            sensor_id: sensor_id.to_string(),
            calibration_date: Utc::now(),
            
            temperature_coeffs: PolynomialCoeffs::from_linear(1.0, 0.0),
            wind_speed_coeffs: PolynomialCoeffs::from_quadratic(0.001, 1.0, 0.0),
            pressure_coeffs: PolynomialCoeffs::from_linear(1.0, 0.0),
            humidity_coeffs: PolynomialCoeffs::from_linear(1.0, 0.0),
            
            reference_temp: 25.0,
            temp_compensation_enabled: true,
        };

        Self::new(params)
    }

    pub fn for_polar_environment(sensor_id: &str) -> Self {
        let params = CalibrationParams {
            sensor_id: sensor_id.to_string(),
            calibration_date: Utc::now(),
            
            temperature_coeffs: PolynomialCoeffs::from_cubic(
                0.00001,
                0.001,
                1.002,
                -0.15,
            ),
            wind_speed_coeffs: PolynomialCoeffs::from_quadratic(
                0.0005,
                0.995,
                0.02,
            ),
            pressure_coeffs: PolynomialCoeffs::from_linear(1.001, -0.5),
            humidity_coeffs: PolynomialCoeffs::from_quadratic(
                -0.001,
                1.005,
                -0.3,
            ),
            
            reference_temp: 20.0,
            temp_compensation_enabled: true,
        };

        Self::new(params)
    }

    pub fn calibrate(&mut self, raw_data: &RawSensorData) -> Result<CalibratedData, CalibrationError> {
        let temp_difference = raw_data.board_temperature - self.params.reference_temp;
        
        let mut calibrated = CalibratedData {
            timestamp: raw_data.timestamp,
            calibrated_temperature: 0.0,
            calibrated_wind_speed: 0.0,
            calibrated_wind_direction: raw_data.raw_wind_direction,
            calibrated_pressure: 0.0,
            calibrated_humidity: 0.0,
            calibrated_solar_radiation: raw_data.raw_solar_radiation,
            compensation_applied: false,
            temp_difference,
        };

        calibrated.calibrated_temperature = self.apply_temperature_calibration(
            raw_data.raw_temperature,
            raw_data.board_temperature,
        );

        calibrated.calibrated_wind_speed = self.apply_wind_speed_calibration(
            raw_data.raw_wind_speed,
            raw_data.board_temperature,
        );

        calibrated.calibrated_pressure = self.apply_pressure_calibration(
            raw_data.raw_pressure,
            raw_data.board_temperature,
        );

        calibrated.calibrated_humidity = self.apply_humidity_calibration(
            raw_data.raw_humidity,
            raw_data.raw_temperature,
            raw_data.board_temperature,
        );

        calibrated.compensation_applied = self.params.temp_compensation_enabled;

        self.add_to_history(raw_data.timestamp, raw_data.board_temperature);

        Ok(calibrated)
    }

    fn apply_temperature_calibration(&self, raw_temp: f64, board_temp: f64) -> f64 {
        let base_calibrated = self.params.temperature_coeffs.evaluate(raw_temp);
        
        if !self.params.temp_compensation_enabled {
            return base_calibrated;
        }

        let temp_delta = board_temp - self.params.reference_temp;
        
        let temp_compensation = if temp_delta < 0.0 {
            temp_delta * 0.005 + temp_delta.powi(2) * 0.0001
        } else {
            temp_delta * 0.003
        };

        base_calibrated - temp_compensation
    }

    fn apply_wind_speed_calibration(&self, raw_wind: f64, board_temp: f64) -> f64 {
        let base_calibrated = self.params.wind_speed_coeffs.evaluate(raw_wind);
        
        if !self.params.temp_compensation_enabled {
            return base_calibrated.max(0.0);
        }

        let temp_delta = board_temp - self.params.reference_temp;
        
        let temp_factor = if temp_delta < -20.0 {
            1.0 + (temp_delta + 20.0) * 0.002
        } else if temp_delta > 40.0 {
            1.0 - (temp_delta - 40.0) * 0.001
        } else {
            1.0
        };

        (base_calibrated * temp_factor).max(0.0)
    }

    fn apply_pressure_calibration(&self, raw_pressure: f64, board_temp: f64) -> f64 {
        let base_calibrated = self.params.pressure_coeffs.evaluate(raw_pressure);
        
        if !self.params.temp_compensation_enabled {
            return base_calibrated;
        }

        let temp_delta = board_temp - self.params.reference_temp;
        
        let temp_compensation = temp_delta * 0.02;

        base_calibrated + temp_compensation
    }

    fn apply_humidity_calibration(
        &self,
        raw_humidity: f64,
        ambient_temp: f64,
        board_temp: f64,
    ) -> f64 {
        let base_calibrated = self.params.humidity_coeffs.evaluate(raw_humidity);
        
        if !self.params.temp_compensation_enabled {
            return base_calibrated.clamp(0.0, 100.0);
        }

        let temp_delta = board_temp - ambient_temp;
        
        let temp_compensation = if temp_delta.abs() > 5.0 {
            temp_delta * 0.5
        } else {
            0.0
        };

        (base_calibrated + temp_compensation).clamp(0.0, 100.0)
    }

    fn add_to_history(&mut self, timestamp: DateTime<Utc>, temp: f64) {
        if self.temp_history.len() >= self.max_history_size {
            self.temp_history.pop_front();
        }
        self.temp_history.push_back((timestamp, temp));
    }

    pub fn get_average_board_temp(&self) -> Option<f64> {
        if self.temp_history.is_empty() {
            return None;
        }
        
        let sum: f64 = self.temp_history.iter().map(|(_, t)| *t).sum();
        Some(sum / self.temp_history.len() as f64)
    }

    pub fn get_temp_trend(&self) -> Option<f64> {
        if self.temp_history.len() < 2 {
            return None;
        }
        
        let first = self.temp_history.front()?.1;
        let last = self.temp_history.back()?.1;
        
        Some(last - first)
    }

    pub fn update_params(&mut self, params: CalibrationParams) {
        self.params = params;
        log::info!("校准参数已更新");
    }

    pub fn get_params(&self) -> &CalibrationParams {
        &self.params
    }
}

pub struct MultiPointCalibration {
    calibration_points: Vec<CalibrationPoint>,
}

#[derive(Debug, Clone)]
pub struct CalibrationPoint {
    pub reference_value: f64,
    pub measured_value: f64,
    pub temperature: f64,
}

impl MultiPointCalibration {
    pub fn new() -> Self {
        Self {
            calibration_points: Vec::new(),
        }
    }

    pub fn add_point(&mut self, reference: f64, measured: f64, temp: f64) {
        self.calibration_points.push(CalibrationPoint {
            reference_value: reference,
            measured_value: measured,
            temperature: temp,
        });
    }

    pub fn compute_linear_coeffs(&self) -> Result<PolynomialCoeffs, CalibrationError> {
        if self.calibration_points.len() < 2 {
            return Err(CalibrationError::InsufficientData);
        }

        let n = self.calibration_points.len() as f64;
        let sum_x: f64 = self.calibration_points.iter().map(|p| p.measured_value).sum();
        let sum_y: f64 = self.calibration_points.iter().map(|p| p.reference_value).sum();
        let sum_xy: f64 = self.calibration_points.iter().map(|p| p.measured_value * p.reference_value).sum();
        let sum_x2: f64 = self.calibration_points.iter().map(|p| p.measured_value.powi(2)).sum();

        let denominator = n * sum_x2 - sum_x.powi(2);
        if denominator.abs() < 1e-10 {
            return Err(CalibrationError::InvalidParameter(
                "无法计算线性回归，数据点重叠".to_string(),
            ));
        }

        let slope = (n * sum_xy - sum_x * sum_y) / denominator;
        let intercept = (sum_y - slope * sum_x) / n;

        Ok(PolynomialCoeffs::from_linear(slope, intercept))
    }

    pub fn compute_quadratic_coeffs(&self) -> Result<PolynomialCoeffs, CalibrationError> {
        if self.calibration_points.len() < 3 {
            return Err(CalibrationError::InsufficientData);
        }

        let points = &self.calibration_points;
        
        let mut x_matrix = Vec::with_capacity(points.len());
        let mut y_vector = Vec::with_capacity(points.len());
        
        for point in points {
            x_matrix.push(vec![
                1.0,
                point.measured_value,
                point.measured_value.powi(2),
            ]);
            y_vector.push(point.reference_value);
        }

        let n = x_matrix.len();
        let m = x_matrix[0].len();
        
        let mut xtx = vec![vec![0.0; m]; m];
        let mut xty = vec![0.0; m];
        
        for i in 0..m {
            for j in 0..m {
                xtx[i][j] = (0..n).map(|k| x_matrix[k][i] * x_matrix[k][j]).sum();
            }
            xty[i] = (0..n).map(|k| x_matrix[k][i] * y_vector[k]).sum();
        }

        let coeffs = self.solve_linear_system(&xtx, &xty)?;
        
        Ok(PolynomialCoeffs {
            order: 2,
            coeffs,
        })
    }

    fn solve_linear_system(&self, a: &[Vec<f64>], b: &[f64]) -> Result<Vec<f64>, CalibrationError> {
        let n = a.len();
        let mut aug = vec![vec![0.0; n + 1]; n];
        
        for i in 0..n {
            for j in 0..n {
                aug[i][j] = a[i][j];
            }
            aug[i][n] = b[i];
        }

        for col in 0..n {
            let mut max_row = col;
            for row in (col + 1)..n {
                if aug[row][col].abs() > aug[max_row][col].abs() {
                    max_row = row;
                }
            }
            
            if max_row != col {
                aug.swap(col, max_row);
            }

            let pivot = aug[col][col];
            if pivot.abs() < 1e-10 {
                return Err(CalibrationError::InvalidParameter(
                    "矩阵奇异，无法求解".to_string(),
                ));
            }

            for j in col..=n {
                aug[col][j] /= pivot;
            }

            for row in 0..n {
                if row != col {
                    let factor = aug[row][col];
                    for j in col..=n {
                        aug[row][j] -= factor * aug[col][j];
                    }
                }
            }
        }

        let mut result = Vec::with_capacity(n);
        for row in aug {
            result.push(row[n]);
        }

        Ok(result)
    }
}

impl Default for MultiPointCalibration {
    fn default() -> Self {
        Self::new()
    }
}
