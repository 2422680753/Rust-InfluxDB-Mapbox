use chrono::{DateTime, Utc};
use rand::Rng;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct SensorData {
    pub timestamp: DateTime<Utc>,
    pub station_name: String,
    pub temperature: f64,
    pub wind_speed: f64,
    pub wind_direction: f64,
    pub pressure: f64,
    pub humidity: f64,
    pub solar_radiation: f64,
}

impl SensorData {
    pub fn collect() -> anyhow::Result<Self> {
        let mut rng = rand::thread_rng();
        
        let temperature = rng.gen_range(-30.0..5.0);
        let wind_speed = rng.gen_range(0.0..30.0);
        let wind_direction = rng.gen_range(0.0..360.0);
        let pressure = rng.gen_range(990.0..1030.0);
        let humidity = rng.gen_range(30.0..90.0);
        let solar_radiation = rng.gen_range(0.0..500.0);

        Ok(Self {
            timestamp: Utc::now(),
            station_name: "南极科考站-长城站".to_string(),
            temperature,
            wind_speed,
            wind_direction,
            pressure,
            humidity,
            solar_radiation,
        })
    }

    pub fn with_values(
        station_name: String,
        temperature: f64,
        wind_speed: f64,
        wind_direction: f64,
        pressure: f64,
        humidity: f64,
        solar_radiation: f64,
    ) -> Self {
        Self {
            timestamp: Utc::now(),
            station_name,
            temperature,
            wind_speed,
            wind_direction,
            pressure,
            humidity,
            solar_radiation,
        }
    }
}
