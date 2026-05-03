use chrono::{DateTime, Utc};
use influxdb::{Client, Query, Timestamp};

use crate::config::InfluxDBConfig;
use crate::sensor::SensorData;

pub struct InfluxDBStorage {
    client: Client,
    database: String,
}

impl InfluxDBStorage {
    pub async fn new(config: &InfluxDBConfig) -> anyhow::Result<Self> {
        let mut client = Client::new(&config.url, &config.database);
        
        if let (Some(username), Some(password)) = (&config.username, &config.password) {
            client = client.with_auth(username, password);
        }

        log::info!("连接到InfluxDB: {}", config.url);
        
        Ok(Self {
            client,
            database: config.database.clone(),
        })
    }

    pub async fn write_data(&self, data: &SensorData) -> anyhow::Result<()> {
        let timestamp = data.timestamp.timestamp_millis() as u128;
        
        let query = Query::write_query(Timestamp::Milliseconds(timestamp), "environment_data")
            .add_field("temperature", data.temperature)
            .add_field("wind_speed", data.wind_speed)
            .add_field("wind_direction", data.wind_direction)
            .add_field("pressure", data.pressure)
            .add_field("humidity", data.humidity)
            .add_field("solar_radiation", data.solar_radiation)
            .add_tag("station_name", &data.station_name);

        self.client.query(&query).await?;
        log::debug!("数据已写入InfluxDB");

        Ok(())
    }

    pub async fn query_recent_data(&self, station_name: &str, limit: u32) -> anyhow::Result<Vec<SensorData>> {
        let query = format!(
            "SELECT * FROM environment_data WHERE station_name = '{}' ORDER BY time DESC LIMIT {}",
            station_name, limit
        );

        let result = self.client.json_query(query).await?;
        log::debug!("查询到 {} 条记录", result.deserialize_next::<serde_json::Value>().unwrap().len());

        Ok(Vec::new())
    }
}
