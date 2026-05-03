use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TileCoord {
    pub z: u8,
    pub x: u32,
    pub y: u32,
}

impl TileCoord {
    pub fn new(z: u8, x: u32, y: u32) -> Self {
        Self { z, x, y }
    }

    pub fn from_lat_lng(lat: f64, lng: f64, zoom: u8) -> Self {
        let n = 2.0f64.powi(zoom as i32);
        let x = ((lng + 180.0) / 360.0 * n) as u32;
        let lat_rad = lat.to_radians();
        let y = ((1.0 - (lat_rad.tan() + 1.0 / lat_rad.cos()).ln() / std::f64::consts::PI) / 2.0 * n) as u32;
        Self { z: zoom, x, y }
    }

    pub fn to_lat_lng(&self) -> (f64, f64) {
        let n = 2.0f64.powi(self.z as i32);
        let lng = self.x as f64 / n * 360.0 - 180.0;
        let lat_rad = (std::f64::consts::PI * (1.0 - 2.0 * self.y as f64 / n)).sinh().atan();
        let lat = lat_rad.to_degrees();
        (lat, lng)
    }

    pub fn key(&self) -> String {
        format!("{}/{}/{}", self.z, self.x, self.y)
    }
}

impl std::fmt::Display for TileCoord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}/{}", self.z, self.x, self.y)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeatmapPoint {
    pub lat: f64,
    pub lng: f64,
    pub value: f64,
    pub weight: f64,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorTileFeature {
    pub id: u64,
    pub geometry_type: GeometryType,
    pub coordinates: Vec<Vec<f64>>,
    pub properties: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GeometryType {
    Point,
    LineString,
    Polygon,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorTileLayer {
    pub name: String,
    pub version: u32,
    pub extent: u32,
    pub features: Vec<VectorTileFeature>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorTile {
    pub coord: TileCoord,
    pub layers: Vec<VectorTileLayer>,
    pub generated_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

pub struct TileCache {
    cache: Mutex<HashMap<String, CachedTile>>,
    max_size: usize,
    lru_order: Mutex<VecDeque<String>>,
}

#[derive(Debug, Clone)]
struct CachedTile {
    tile: VectorTile,
    last_accessed: DateTime<Utc>,
    access_count: u32,
}

impl TileCache {
    pub fn new(max_size: usize) -> Self {
        Self {
            cache: Mutex::new(HashMap::new()),
            max_size,
            lru_order: Mutex::new(VecDeque::new()),
        }
    }

    pub async fn get(&self, coord: &TileCoord) -> Option<VectorTile> {
        let key = coord.key();
        let mut cache = self.cache.lock().await;
        
        if let Some(cached) = cache.get_mut(&key) {
            cached.last_accessed = Utc::now();
            cached.access_count += 1;
            
            let mut lru = self.lru_order.lock().await;
            if let Some(pos) = lru.iter().position(|k| k == &key) {
                lru.remove(pos);
            }
            lru.push_back(key);
            
            Some(cached.tile.clone())
        } else {
            None
        }
    }

    pub async fn put(&self, tile: VectorTile) {
        let key = tile.coord.key();
        let mut cache = self.cache.lock().await;
        
        if cache.len() >= self.max_size && !cache.contains_key(&key) {
            let mut lru = self.lru_order.lock().await;
            if let Some(oldest_key) = lru.pop_front() {
                cache.remove(&oldest_key);
                log::debug!("缓存已满，移除最旧的瓦片: {}", oldest_key);
            }
        }

        let cached = CachedTile {
            tile: tile.clone(),
            last_accessed: Utc::now(),
            access_count: 1,
        };

        cache.insert(key.clone(), cached);
        
        let mut lru = self.lru_order.lock().await;
        if let Some(pos) = lru.iter().position(|k| k == &key) {
            lru.remove(pos);
        }
        lru.push_back(key);

        log::debug!("瓦片已缓存: {}", tile.coord);
    }

    pub async fn invalidate(&self, coord: &TileCoord) {
        let key = coord.key();
        let mut cache = self.cache.lock().await;
        cache.remove(&key);
        
        let mut lru = self.lru_order.lock().await;
        if let Some(pos) = lru.iter().position(|k| k == &key) {
            lru.remove(pos);
        }
        
        log::debug!("瓦片已失效: {}", coord);
    }

    pub async fn clear(&self) {
        let mut cache = self.cache.lock().await;
        cache.clear();
        
        let mut lru = self.lru_order.lock().await;
        lru.clear();
        
        log::info!("瓦片缓存已清空");
    }

    pub async fn stats(&self) -> CacheStats {
        let cache = self.cache.lock().await;
        let lru = self.lru_order.lock().await;
        
        CacheStats {
            size: cache.len(),
            max_size: self.max_size,
            hit_count: cache.values().map(|t| t.access_count).sum(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CacheStats {
    pub size: usize,
    pub max_size: usize,
    pub hit_count: u32,
}

pub struct HeatmapGenerator {
    radius: f64,
    intensity: f64,
    max_zoom: u8,
}

impl HeatmapGenerator {
    pub fn new(radius: f64, intensity: f64, max_zoom: u8) -> Self {
        Self {
            radius,
            intensity,
            max_zoom,
        }
    }

    pub fn generate_heatmap_tile(
        &self,
        coord: &TileCoord,
        points: &[HeatmapPoint],
    ) -> VectorTile {
        let (tile_lat_min, tile_lng_min) = coord.to_lat_lng();
        let next_coord = TileCoord::new(coord.z, coord.x + 1, coord.y + 1);
        let (tile_lat_max, tile_lng_max) = next_coord.to_lat_lng();

        let tile_points: Vec<&HeatmapPoint> = points
            .iter()
            .filter(|p| {
                p.lat >= tile_lat_min.min(tile_lat_max)
                    && p.lat <= tile_lat_max.max(tile_lat_min)
                    && p.lng >= tile_lng_min
                    && p.lng <= tile_lng_max
            })
            .collect();

        let mut features = Vec::new();
        
        for (i, point) in tile_points.iter().enumerate() {
            let x = self.lng_to_tile_x(point.lng, coord);
            let y = self.lat_to_tile_y(point.lat, coord);
            
            let mut properties = HashMap::new();
            properties.insert("value".to_string(), serde_json::json!(point.value));
            properties.insert("weight".to_string(), serde_json::json!(point.weight));
            properties.insert(
                "timestamp".to_string(),
                serde_json::json!(point.timestamp.to_rfc3339()),
            );

            features.push(VectorTileFeature {
                id: i as u64,
                geometry_type: GeometryType::Point,
                coordinates: vec![vec![x, y]],
                properties,
            });
        }

        let layer = VectorTileLayer {
            name: "heatmap_points".to_string(),
            version: 2,
            extent: 4096,
            features,
        };

        VectorTile {
            coord: coord.clone(),
            layers: vec![layer],
            generated_at: Utc::now(),
            expires_at: Some(Utc::now() + chrono::Duration::minutes(30)),
        }
    }

    fn lng_to_tile_x(&self, lng: f64, coord: &TileCoord) -> f64 {
        let n = 2.0f64.powi(coord.z as i32);
        let tile_x = ((lng + 180.0) / 360.0 * n) as u32;
        let tile_lng_min = tile_x as f64 / n * 360.0 - 180.0;
        let tile_lng_max = (tile_x + 1) as f64 / n * 360.0 - 180.0;
        
        ((lng - tile_lng_min) / (tile_lng_max - tile_lng_min) * 4096.0).max(0.0).min(4095.0)
    }

    fn lat_to_tile_y(&self, lat: f64, coord: &TileCoord) -> f64 {
        let n = 2.0f64.powi(coord.z as i32);
        let lat_rad = lat.to_radians();
        let tile_y = ((1.0 - (lat_rad.tan() + 1.0 / lat_rad.cos()).ln() / std::f64::consts::PI) / 2.0 * n) as u32;
        
        let tile_lat_min = Self::tile_y_to_lat(tile_y + 1, coord.z);
        let tile_lat_max = Self::tile_y_to_lat(tile_y, coord.z);
        
        ((lat - tile_lat_min) / (tile_lat_max - tile_lat_min) * 4096.0).max(0.0).min(4095.0)
    }

    fn tile_y_to_lat(y: u32, z: u8) -> f64 {
        let n = 2.0f64.powi(z as i32);
        let lat_rad = (std::f64::consts::PI * (1.0 - 2.0 * y as f64 / n)).sinh().atan();
        lat_rad.to_degrees()
    }
}

pub struct TilePrerenderer {
    cache: Arc<TileCache>,
    generator: HeatmapGenerator,
    prerender_zoom_levels: Vec<u8>,
    station_coords: Vec<(f64, f64)>,
}

impl TilePrerenderer {
    pub fn new(
        cache_size: usize,
        prerender_zoom_levels: Vec<u8>,
        station_coords: Vec<(f64, f64)>,
    ) -> Self {
        let cache = Arc::new(TileCache::new(cache_size));
        let generator = HeatmapGenerator::new(30.0, 1.0, 18);

        Self {
            cache,
            generator,
            prerender_zoom_levels,
            station_coords,
        }
    }

    pub async fn prerender_for_stations(&self, points: &[HeatmapPoint]) {
        log::info!("开始预渲染瓦片...");
        
        for &(lat, lng) in &self.station_coords {
            for &zoom in &self.prerender_zoom_levels {
                let coord = TileCoord::from_lat_lng(lat, lng, zoom);
                
                for dx in -1..=1 {
                    for dy in -1..=1 {
                        let x = coord.x as i64 + dx;
                        let y = coord.y as i64 + dy;
                        
                        if x >= 0 && y >= 0 {
                            let tile_coord = TileCoord::new(zoom, x as u32, y as u32);
                            
                            if self.cache.get(&tile_coord).await.is_none() {
                                let tile = self.generator.generate_heatmap_tile(&tile_coord, points);
                                self.cache.put(tile).await;
                            }
                        }
                    }
                }
            }
        }
        
        let stats = self.cache.stats().await;
        log::info!("预渲染完成，缓存状态: {:?}", stats);
    }

    pub async fn get_tile(&self, coord: &TileCoord, points: &[HeatmapPoint]) -> VectorTile {
        if let Some(cached) = self.cache.get(coord).await {
            if let Some(expires) = cached.expires_at {
                if Utc::now() < expires {
                    log::debug!("使用缓存的瓦片: {}", coord);
                    return cached;
                }
            } else {
                return cached;
            }
        }

        log::debug!("生成新瓦片: {}", coord);
        let tile = self.generator.generate_heatmap_tile(coord, points);
        self.cache.put(tile.clone()).await;
        tile
    }

    pub async fn invalidate_station_tiles(&self, lat: f64, lng: f64) {
        for &zoom in &self.prerender_zoom_levels {
            let coord = TileCoord::from_lat_lng(lat, lng, zoom);
            
            for dx in -1..=1 {
                for dy in -1..=1 {
                    let x = coord.x as i64 + dx;
                    let y = coord.y as i64 + dy;
                    
                    if x >= 0 && y >= 0 {
                        let tile_coord = TileCoord::new(zoom, x as u32, y as u32);
                        self.cache.invalidate(&tile_coord).await;
                    }
                }
            }
        }
    }

    pub fn cache(&self) -> Arc<TileCache> {
        self.cache.clone()
    }
}

pub struct StationHeatmapManager {
    prerenderer: TilePrerenderer,
    heatmap_points: Mutex<Vec<HeatmapPoint>>,
    max_points: usize,
}

impl StationHeatmapManager {
    pub fn new(
        cache_size: usize,
        prerender_zoom_levels: Vec<u8>,
        station_coords: Vec<(f64, f64)>,
        max_points: usize,
    ) -> Self {
        let prerenderer = TilePrerenderer::new(cache_size, prerender_zoom_levels, station_coords);
        
        Self {
            prerenderer,
            heatmap_points: Mutex::new(Vec::with_capacity(max_points)),
            max_points,
        }
    }

    pub async fn add_point(&self, point: HeatmapPoint) {
        let mut points = self.heatmap_points.lock().await;
        
        if points.len() >= self.max_points {
            points.remove(0);
        }
        
        points.push(point);
    }

    pub async fn add_multiple(&self, new_points: Vec<HeatmapPoint>) {
        let mut points = self.heatmap_points.lock().await;
        
        let total = points.len() + new_points.len();
        if total > self.max_points {
            let to_remove = total - self.max_points;
            *points = points.split_off(to_remove);
        }
        
        points.extend(new_points);
    }

    pub async fn prerender(&self) {
        let points = self.heatmap_points.lock().await.clone();
        self.prerenderer.prerender_for_stations(&points).await;
    }

    pub async fn get_tile(&self, coord: &TileCoord) -> VectorTile {
        let points = self.heatmap_points.lock().await.clone();
        self.prerenderer.get_tile(coord, &points).await
    }

    pub async fn get_all_points(&self) -> Vec<HeatmapPoint> {
        self.heatmap_points.lock().await.clone()
    }

    pub async fn clear(&self) {
        let mut points = self.heatmap_points.lock().await;
        points.clear();
        self.prerenderer.cache().clear().await;
    }
}
