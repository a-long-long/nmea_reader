// =============================================================================
// nmea_reader - BtGpsServer 配套接收端
// 支持: 蓝牙 SPP (RFCOMM) / TCP (50008) 双通道连接
// 自动识别: NMEA / AT / 文本 / 二进制 / 文件
// 文件自动保存到 ~/bluetooth_received/
// =============================================================================

use eframe::egui;
use std::time::Duration;
use tokio::io::{AsyncReadExt, BufReader};
use bluer::{Address, Session};
use bluer::rfcomm::{SocketAddr, Stream};
use crossbeam_channel::{unbounded, Receiver, Sender};

// ---------------------------------------------------------------------------
// 连接模式
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum ConnMode {
    Bluetooth,
    Tcp,
}

// ---------------------------------------------------------------------------
// 自动识别结果
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum DataKind {
    Nmea { sentence: String },
    At { line: String },
    Text { line: String },
    Binary { hex: String },
    FileSaved { path: String, size: usize },
    Info { line: String },
}

impl DataKind {
    fn label(&self) -> &'static str {
        match self {
            DataKind::Nmea { .. } => "NMEA",
            DataKind::At { .. } => "AT",
            DataKind::Text { .. } => "TEXT",
            DataKind::Binary { .. } => "BIN",
            DataKind::FileSaved { .. } => "FILE",
            DataKind::Info { .. } => "INFO",
        }
    }
    fn color(&self) -> egui::Color32 {
        match self {
            DataKind::Nmea { .. } => egui::Color32::from_rgb(0, 100, 200),
            DataKind::At { .. } => egui::Color32::from_rgb(0, 150, 0),
            DataKind::Text { .. } => egui::Color32::from_rgb(80, 80, 80),
            DataKind::Binary { .. } => egui::Color32::from_rgb(200, 50, 50),
            DataKind::FileSaved { .. } => egui::Color32::from_rgb(150, 0, 150),
            DataKind::Info { .. } => egui::Color32::from_rgb(120, 120, 0),
        }
    }
}

// ---------------------------------------------------------------------------
// GPS 卫星信息
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Const {
    Gps, Glonass, Beidou, Galileo, Qzss, Other,
}

impl Const {
    fn from_talker(t: &str) -> Self {
        match t {
            "GP" => Const::Gps,
            "GL" => Const::Glonass,
            "GB" => Const::Beidou,
            "GA" => Const::Galileo,
            "QZ" => Const::Qzss,
            _ => Const::Other,
        }
    }
    fn color(&self) -> egui::Color32 {
        match self {
            Const::Gps => egui::Color32::from_rgb(0, 200, 255),
            Const::Glonass => egui::Color32::from_rgb(255, 180, 0),
            Const::Beidou => egui::Color32::from_rgb(255, 80, 80),
            Const::Galileo => egui::Color32::from_rgb(120, 255, 120),
            Const::Qzss => egui::Color32::from_rgb(200, 100, 255),
            Const::Other => egui::Color32::from_rgb(200, 200, 200),
        }
    }
    fn label(&self) -> &'static str {
        match self {
            Const::Gps => "GPS",
            Const::Glonass => "GLO",
            Const::Beidou => "BDS",
            Const::Galileo => "GAL",
            Const::Qzss => "QZS",
            Const::Other => "GN",
        }
    }
}

#[derive(Clone)]
struct SatInfo {
    svid: u32,
    elevation: f32,   // 度, 0=地平线 90=天顶
    azimuth: f32,     // 度, 0=北 90=东
    snr: f32,         // dB-Hz
    used: bool,       // 是否参与定位
    constellation: Const,
}

// ---------------------------------------------------------------------------
// GPS 解析结果 (从 NMEA 语句中提取的最新值)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct GpsInfo {
    time: String,           // UTC 时间 HH:MM:SS
    date: String,           // UTC 日期 DD-MM-YY
    latitude: f64,         // 度数
    longitude: f64,       // 度数
    altitude: f64,         // 海拔 (米)
    satellites_used: u32,  // 用于定位的卫星数
    satellites_in_view: u32, // 可见卫星总数
    fix_quality: u32,     // 0=无效 1=GPS 2=DGPS
    speed_knots: f64,     // 速度 (节)
    speed_kmh: f64,       // 速度 (公里/小时)
    track_deg: f64,       // 真航向角 (度)
    mag_heading: f64,    // 磁航向角 (度)
    fix_valid: bool,      // RMC 定位有效
    hdop: f64,            // 水平精度因子
    vdop: f64,            // 垂直精度因子
    pdop: f64,            // 位置精度因子
    pressure_hpa: f64,    // 气压 (hPa)
    declination: f64,     // 磁偏角 (度, 东正西负)
    declination_east: bool, // 磁偏角方向
    sats: Vec<SatInfo>,   // 卫星列表 (用于天顶图)
    // SNR 历史: Vec<(时间戳秒, [(svid, snr)])>
    snr_history: Vec<(f64, Vec<(u32, f32, Const)>)>,
    // 轨迹点: Vec<(lat, lon)>
    track: Vec<(f64, f64)>,
    // 计数器 (用作时间轴)
    tick: f64,
}

// ---------------------------------------------------------------------------
// 全局状态
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Entry {
    kind: DataKind,
    display: String,
    timestamp: String, // 本地接收时间 HH:MM:SS.mmm
}

#[derive(Clone, Default)]
struct State {
    entries: Vec<Entry>,
    total_bytes: u64,
    total_lines: u64,
    file_count: u64,
    connected: bool,
    status: String,
    gps: GpsInfo,
    // NMEA 校验统计
    nmea_valid: u64,
    nmea_invalid: u64,
    // 录制状态
    recording: bool,
    record_file: Option<String>,
    record_bytes: u64,
    // 告警状态
    speed_warning: bool,      // 超速告警
    geofence_triggered: bool,  // 围栏触发
    geofence_lat: f64,         // 围栏中心纬度
    geofence_lon: f64,         // 围栏中心经度
    geofence_radius: f64,      // 围栏半径 (米)
    speed_limit: f64,          // 限速 (km/h)
}

// ---------------------------------------------------------------------------
// 坐标转换: WGS84 ↔ GCJ02 (火星) ↔ BD09 (百度)
// ---------------------------------------------------------------------------

const X_PI: f64 = 3.14159265358979324 * 3000.0 / 180.0;
const PI: f64 = 3.1415926535897932384626;
const A: f64 = 6378245.0; // 长半轴
const EE: f64 = 0.00669342162296594323; // 偏心率平方

fn out_of_china(lat: f64, lon: f64) -> bool {
    !(lon > 73.66 && lon < 135.05 && lat > 3.86 && lat < 53.55)
}

fn transform_lat(lon: f64, lat: f64) -> f64 {
    let mut ret = -100.0 + 2.0 * lon + 3.0 * lat + 0.2 * lat * lat + 0.1 * lon * lat + 0.2 * lat.sqrt();
    ret += (20.0 * (6.0 * lon * PI).sin() + 20.0 * (12.0 * lon * PI).sin()) * 2.0 / 3.0;
    ret += (20.0 * (lat * PI).sin() + 40.0 * (lat / 3.0 * PI).sin()) * 2.0 / 3.0;
    ret += (160.0 * (lat / 12.0 * PI).sin() + 320.0 * (lat * PI / 30.0).sin()) * 2.0 / 3.0;
    ret
}

fn transform_lon(lon: f64, lat: f64) -> f64 {
    let mut ret = 300.0 + lon + 2.0 * lat + 0.1 * lon * lon + 0.1 * lon * lat + 0.1 * lon.sqrt();
    ret += (20.0 * (6.0 * lon * PI).sin() + 20.0 * (12.0 * lon * PI).sin()) * 2.0 / 3.0;
    ret += (20.0 * (lon * PI).sin() + 40.0 * (lon / 3.0 * PI).sin()) * 2.0 / 3.0;
    ret += (150.0 * (lon / 12.0 * PI).sin() + 300.0 * (lon / 30.0 * PI).sin()) * 2.0 / 3.0;
    ret
}

/// WGS84 → GCJ02 (火星坐标, 高德/腾讯地图用)
pub fn wgs84_to_gcj02(lat: f64, lon: f64) -> (f64, f64) {
    if out_of_china(lat, lon) {
        return (lat, lon);
    }
    let dlat = transform_lat(lon - 105.0, lat - 35.0);
    let dlon = transform_lon(lon - 105.0, lat - 35.0);
    let radlat = lat / 180.0 * PI;
    let mut magic = radlat.sin();
    magic = 1.0 - EE * magic * magic;
    let sqrtmagic = magic.sqrt();
    let dlat = (dlat * 180.0) / ((A * (1.0 - EE)) / (magic * sqrtmagic) * PI);
    let dlon = (dlon * 180.0) / (A / sqrtmagic * radlat.cos() * PI);
    let mglat = lat + dlat;
    let mglon = lon + dlon;
    (mglat, mglon)
}

/// GCJ02 → BD09 (百度坐标)
pub fn gcj02_to_bd09(lat: f64, lon: f64) -> (f64, f64) {
    let z = (lon * lon + lat * lat).sqrt() + 0.00002 * lat.sin();
    let theta = lon.atan2(lat) + 0.000003 * lon.cos();
    let bd_lat = z * theta.sin() + 0.006;
    let bd_lon = z * theta.cos() + 0.0065;
    (bd_lat, bd_lon)
}

/// WGS84 → BD09 (一步到位)
pub fn wgs84_to_bd09(lat: f64, lon: f64) -> (f64, f64) {
    let (glat, glon) = wgs84_to_gcj02(lat, lon);
    gcj02_to_bd09(glat, glon)
}

// ---------------------------------------------------------------------------
// 时间戳工具
// ---------------------------------------------------------------------------

fn chrono_local_timestamp() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // 简化的时间戳 (不用 chrono crate)
    let days = secs / 86400;
    let todays_secs = secs % 86400;
    let h = todays_secs / 3600;
    let m = (todays_secs % 3600) / 60;
    let s = todays_secs % 60;
    format!("{}_{:02}h{:02}m{:02}s", days, h, m, s)
}

/// 获取本地接收时间戳 (HH:MM:SS.mmm)
fn local_receive_time() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let millis = now.subsec_millis();
    let todays_secs = secs % 86400;
    let h = todays_secs / 3600;
    let m = (todays_secs % 3600) / 60;
    let s = todays_secs % 60;
    format!("{:02}:{:02}:{:02}.{:03}", h, m, s, millis)
}

// ---------------------------------------------------------------------------
// 设备条目 (GUI 列表显示用)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct DeviceInfo {
    address: String,
    name: String,
    paired: bool,
    connected: bool,
    spp_channel: Option<u8>,   // SDP 发现的 SPP channel
}

// ---------------------------------------------------------------------------
// 文件头识别
// ---------------------------------------------------------------------------

fn detect_file_header(data: &[u8]) -> Option<&'static str> {
    let sigs: &[(&[u8], &str)] = &[
        (&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a], "png"),
        (b"GIF87a", "gif"),
        (&[0xff, 0xd8, 0xff], "jpg"),
        (b"PK\x03\x04", "zip"),
        (b"%PDF-", "pdf"),
        (b"BM", "bmp"),
        (b"RIFF", "wav"),
        (&[0x1f, 0x8b], "gz"),
    ];
    for (magic, ext) in sigs {
        if data.starts_with(magic) {
            return Some(ext);
        }
    }
    None
}

fn classify(line: &str) -> DataKind {
    let s = line.trim();
    if s.starts_with('$') && s.contains(',') {
        return DataKind::Nmea { sentence: s.to_string() };
    }
    if s.starts_with("AT") || s.starts_with("at") || s.starts_with('+') || s == "OK" || s.starts_with("ERROR") {
        return DataKind::At { line: s.to_string() };
    }
    if s.bytes().any(|b| b < 0x20 && b != b'\n' && b != b'\r' && b != b'\t') {
        let hex = s.bytes().map(|b| format!("{:02X}", b)).collect::<Vec<_>>().join(" ");
        return DataKind::Binary { hex };
    }
    DataKind::Text { line: s.to_string() }
}

// ---------------------------------------------------------------------------
// NMEA 解析工具
// ---------------------------------------------------------------------------

fn nmea_coord_to_deg(raw: &str, hemi: &str) -> f64 {
    let v: f64 = match raw.parse() {
        Ok(x) => x,
        Err(_) => return 0.0,
    };
    let deg = (v / 100.0).floor();
    let min = v - deg * 100.0;
    let mut deg = deg + min / 60.0;
    if hemi == "S" || hemi == "W" {
        deg = -deg;
    }
    deg
}

fn parse_hhmmss(raw: &str) -> String {
    if raw.len() >= 6 {
        format!("{}:{}:{}", &raw[0..2], &raw[2..4], &raw[4..6])
    } else {
        raw.to_string()
    }
}

fn parse_ddmmyy(raw: &str) -> String {
    if raw.len() >= 6 {
        format!("{}-{}-{}", &raw[0..2], &raw[2..4], &raw[4..6])
    } else {
        raw.to_string()
    }
}

/// 验证 NMEA 语句的 XOR 校验和
/// 返回 Ok(()) 表示校验通过, Err(msg) 表示失败
fn verify_nmea_checksum(line: &str) -> Result<(), String> {
    let line = line.trim();
    if !line.starts_with('$') {
        return Err("不以 $ 开头".into());
    }
    // 找到 * 分隔符
    let star_pos = match line.find('*') {
        Some(p) => p,
        None => return Err("缺少 * 校验和分隔符".into()),
    };
    let content = &line[1..star_pos]; // $ 之后到 * 之前
    let expected_hex = &line[star_pos + 1..];
    let expected: u8 = match u8::from_str_radix(expected_hex, 16) {
        Ok(v) => v,
        Err(_) => return Err(format!("无效的校验和: {}", expected_hex)),
    };
    // 计算 XOR
    let mut xor = 0u8;
    for b in content.bytes() {
        xor ^= b;
    }
    if xor == expected {
        Ok(())
    } else {
        Err(format!("校验和不匹配: 计算={:02X}, 期望={:02X}", xor, expected))
    }
}

/// 解析一行 NMEA 语句, 更新 GpsInfo
fn parse_nmea(line: &str, gps: &mut GpsInfo) {
    let body = line.split('*').next().unwrap_or(line);
    let fields: Vec<&str> = body.split(',').collect();
    if fields.is_empty() {
        return;
    }
    let tag = fields[0].trim_start_matches('$');
    let sentence = if tag.len() >= 5 { &tag[2..5] } else { tag };

    match sentence {
        "GGA" => {
            // $xxGGA,time,lat,N,lon,E,quality,sats,hdop,alt,M,geoid,M,,*xx
            if fields.len() > 9 {
                gps.time = parse_hhmmss(fields[1]);
                if !fields[2].is_empty() && !fields[3].is_empty() {
                    gps.latitude = nmea_coord_to_deg(fields[2], fields[3]);
                }
                if !fields[4].is_empty() && !fields[5].is_empty() {
                    gps.longitude = nmea_coord_to_deg(fields[4], fields[5]);
                }
                gps.fix_quality = fields[6].parse().unwrap_or(0);
                gps.satellites_used = fields[7].parse().unwrap_or(0);
                gps.hdop = fields[8].parse().unwrap_or(0.0);
                gps.altitude = fields[9].parse().unwrap_or(0.0);

                // 有有效定位时记录轨迹点
                if gps.fix_quality > 0 && gps.latitude != 0.0 && gps.longitude != 0.0 {
                    let last = gps.track.last();
                    let should_add = match last {
                        Some((lat, lon)) => {
                            // 距离 > 5 米才添加 (简化)
                            let dlat = (gps.latitude - lat).abs();
                            let dlon = (gps.longitude - lon).abs();
                            dlat > 0.00005 || dlon > 0.00005
                        }
                        None => true,
                    };
                    if should_add {
                        gps.track.push((gps.latitude, gps.longitude));
                        if gps.track.len() > 1000 {
                            gps.track.remove(0);
                        }
                    }

                    // 每个 GGA 周期快照一次 SNR
                    gps.tick += 1.0;
                    let snapshot: Vec<(u32, f32, Const)> = gps.sats.iter()
                        .map(|s| (s.svid, s.snr, s.constellation))
                        .collect();
                    gps.snr_history.push((gps.tick, snapshot));
                    if gps.snr_history.len() > 120 {
                        gps.snr_history.remove(0);
                    }
                }
            }
        }
        "RMC" => {
            // $xxRMC,time,status,lat,N,lon,E,speed_knots,track,date,,,mode*xx
            if fields.len() > 9 {
                gps.time = parse_hhmmss(fields[1]);
                gps.fix_valid = fields[2] == "A";
                if !fields[3].is_empty() && !fields[4].is_empty() {
                    gps.latitude = nmea_coord_to_deg(fields[3], fields[4]);
                }
                if !fields[5].is_empty() && !fields[6].is_empty() {
                    gps.longitude = nmea_coord_to_deg(fields[5], fields[6]);
                }
                gps.speed_knots = fields[7].parse().unwrap_or(0.0);
                gps.speed_kmh = gps.speed_knots * 1.852;
                gps.track_deg = fields[8].parse().unwrap_or(0.0);
                gps.date = parse_ddmmyy(fields[9]);
            }
        }
        "VTG" => {
            // $xxVTG,track,T,,M,speed_knots,N,speed_kmh,K,mode*xx
            if fields.len() > 7 {
                gps.track_deg = fields[1].parse().unwrap_or(gps.track_deg);
                gps.speed_kmh = fields[7].parse().unwrap_or(gps.speed_kmh);
                gps.speed_knots = fields[5].parse().unwrap_or(gps.speed_knots);
            }
        }
        "GSA" => {
            // $xxGSA,mode,type,sv1..sv12,pdop,hdop,vdop*xx
            if fields.len() > 16 {
                gps.pdop = fields[15].parse().unwrap_or(gps.pdop);
                gps.hdop = fields[16].parse().unwrap_or(gps.hdop);
                gps.vdop = fields[17].parse().unwrap_or(gps.vdop);
                // 标记参与定位的卫星 svid
                let used_svids: std::collections::HashSet<u32> = fields[3..=14]
                    .iter()
                    .filter_map(|s| s.parse::<u32>().ok())
                    .collect();
                for sat in &mut gps.sats {
                    sat.used = used_svids.contains(&sat.svid);
                }
            }
        }
        "GSV" => {
            // $xxGSV,total_sents,sent_num,sats_in_view,sv1,elev1,azim1,snr1,...*xx
            // fields[0] = $xxGSV
            // fields[1] = total sentences
            // fields[2] = sentence number
            // fields[3] = satellites in view
            // fields[4..] = up to 4 satellites: svid, elev, azim, snr
            if fields.len() > 3 {
                gps.satellites_in_view = fields[3].parse().unwrap_or(gps.satellites_in_view);
                // 当前语句 talker
                let talker = if tag.len() >= 2 { &tag[0..2] } else { "GN" };
                let constellation = Const::from_talker(talker);

                // 每 4 个字段一颗卫星 (从 fields[4] 开始)
                let mut i = 4;
                while i + 3 < fields.len() {
                    let svid: u32 = fields[i].parse().unwrap_or(0);
                    if svid == 0 { break; }
                    let elevation: f32 = fields[i+1].parse().unwrap_or(0.0);
                    let azimuth: f32 = fields[i+2].parse().unwrap_or(0.0);
                    let snr: f32 = fields[i+3].parse().unwrap_or(0.0);

                    // 更新或添加卫星
                    if let Some(existing) = gps.sats.iter_mut().find(|s| s.svid == svid) {
                        existing.elevation = elevation;
                        existing.azimuth = azimuth;
                        existing.snr = snr;
                        existing.constellation = constellation;
                    } else {
                        gps.sats.push(SatInfo {
                            svid, elevation, azimuth, snr,
                            used: false,
                            constellation,
                        });
                    }
                    i += 4;
                }
            }
        }
        "HDG" => {
            // $xxHDG,mag_hdg,declination,E/W,,,*xx
            if fields.len() > 3 {
                gps.mag_heading = fields[1].parse().unwrap_or(0.0);
                if fields[2].is_empty() {
                    gps.declination = 0.0;
                } else {
                    gps.declination = fields[2].parse().unwrap_or(0.0);
                    gps.declination_east = fields[3] == "E";
                }
            }
        }
        "XDR" => {
            // $xxXDR,C,altitude,M,ALT  或  $xxXDR,P,pressure,B,PRES
            if fields.len() > 4 {
                match fields[1] {
                    "P" => {
                        gps.pressure_hpa = fields[2].parse().unwrap_or(0.0);
                    }
                    "C" => {
                        if fields[4] == "ALT" {
                            gps.altitude = fields[2].parse().unwrap_or(gps.altitude);
                        }
                    }
                    _ => {}
                }
            }
        }
        "GST" => {
            // $xxGST,time,rms,sdevLat,sdevLon,sdevAlt,...*xx
            // 解析但暂不显示
        }
        "ZDA" => {
            // $xxZDA,time,day,month,year,tz_h,tz_m*xx
            if fields.len() > 5 {
                gps.time = parse_hhmmss(fields[1]);
                let day = fields[2];
                let month = fields[3];
                let year = fields[4];
                gps.date = format!("{}-{}-{}", day, month, year);
            }
        }
        "GLL" | "MDA" | "MMB" | "GNS" | "HDT" => {
            // 这些语句暂不解析
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// tokio runtime (全局单例)
// ---------------------------------------------------------------------------

fn runtime() -> &'static tokio::runtime::Runtime {
    use std::sync::OnceLock;
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime")
    })
}

// ---------------------------------------------------------------------------
// 扫描已配对设备 + SDP 自动发现 SPP channel
// ---------------------------------------------------------------------------

async fn list_paired_devices() -> Result<Vec<DeviceInfo>, String> {
    let session = Session::new().await.map_err(|e| format!("bluetoothd 不可用: {e}"))?;
    let adapter = session.default_adapter().await.map_err(|e| format!("获取蓝牙适配器失败: {e}"))?;
    adapter.set_powered(true).await.ok();

    let addrs = adapter.device_addresses().await.map_err(|e| format!("读取设备列表失败: {e}"))?;
    let mut out = Vec::new();
    for addr in addrs {
        let dev: bluer::Device = match adapter.device(addr) {
            Ok(d) => d,
            Err(_) => continue,
        };
        let paired = dev.is_paired().await.unwrap_or(false);
        let connected = dev.is_connected().await.unwrap_or(false);
        let name = dev.alias().await.unwrap_or_else(|_| format!("{addr}"));
        out.push(DeviceInfo {
            address: addr.to_string(),
            name,
            paired,
            connected,
            spp_channel: None,
        });
    }
    out.sort_by(|a, b| b.paired.cmp(&a.paired));
    Ok(out)
}

/// 通过 SDP 查询设备的 SPP channel (调用系统 sdptool)
fn discover_spp_channel(addr: &str) -> Option<u8> {
    let output = std::process::Command::new("sdptool")
        .args(&["browse", addr])
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&output.stdout);

    let mut in_serial_port = false;
    let mut in_rfcomm = false;
    for line in text.lines() {
        let trimmed = line.trim();
        // 检测 "Serial Port" 服务记录
        if trimmed.contains("\"Serial Port\"") || trimmed.contains("0x1101") {
            in_serial_port = true;
            continue;
        }
        if in_serial_port && trimmed.contains("\"RFCOMM\"") {
            in_rfcomm = true;
            continue;
        }
        if in_rfcomm && trimmed.starts_with("Channel:") {
            if let Some(channel_str) = trimmed.strip_prefix("Channel:") {
                if let Ok(ch) = channel_str.trim().parse::<u8>() {
                    return Some(ch);
                }
            }
        }
        // 如果遇到新的服务记录, 重置
        if trimmed.starts_with("Service Name:") || trimmed.starts_with("Service Class ID List:") {
            if in_serial_port && !in_rfcomm {
                in_serial_port = false;
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// 后台读取任务: 蓝牙 RFCOMM
// ---------------------------------------------------------------------------

fn start_bluetooth_reader(tx: Sender<State>, addr_str: String, channel: u8) {
    std::thread::spawn(move || {
        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
        let save_dir = std::path::PathBuf::from(home).join("bluetooth_received");
        std::fs::create_dir_all(&save_dir).ok();

        let rt = runtime();
        let tx2 = tx.clone();
        let result: Result<(), String> = rt.block_on(async move {
            let addr: Address = addr_str.parse().map_err(|e| format!("无效 MAC: {e:?}"))?;
            let sa = SocketAddr::new(addr, channel);
            push_info(&tx, format!("正在蓝牙连接 {} (channel {}) ...", sa, channel));

            let stream = Stream::connect(sa)
                .await
                .map_err(|e| format!("RFCOMM 连接失败: {e}"))?;
            push_info(&tx, format!("已连接到 {}", addr_str));

            let mut state = State { connected: true, ..State::default() };
            state.status = format!("蓝牙已连接 {addr_str} ch{channel}");

            let mut reader = BufReader::new(stream);
            let mut line_buf: Vec<u8> = Vec::new();
            let mut file_buf: Vec<u8> = Vec::new();
            let mut file_ext: Option<String> = None;

            loop {
                let mut byte = [0u8; 1];
                match reader.read(&mut byte).await {
                    Ok(0) => {
                        push_info(&tx, "蓝牙连接已关闭".to_string());
                        break;
                    }
                    Ok(_) => {
                        let b = byte[0];
                        if b == b'\n' {
                            let line = String::from_utf8_lossy(&line_buf).to_string();
                            line_buf.clear();
                            process_line(&line, &mut state, &mut file_buf, &mut file_ext, &save_dir, &tx);
                        } else if b != b'\r' {
                            line_buf.push(b);
                        }
                    }
                    Err(e) => {
                        push_info(&tx, format!("读取错误: {e}"));
                        break;
                    }
                }
            }

            state.connected = false;
            state.status = "蓝牙已断开".into();
            let _ = tx.send(state);
            Ok(())
        });

        if let Err(e) = result {
            push_info(&tx2, format!("蓝牙错误: {e}"));
            let mut s = State::default();
            s.connected = false;
            s.status = format!("蓝牙连接失败: {e}");
            let _ = tx2.send(s);
        }
    });
}

fn start_tcp_reader(tx: Sender<State>, host: String, port: u16) {
    std::thread::spawn(move || {
        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
        let save_dir = std::path::PathBuf::from(home).join("bluetooth_received");
        std::fs::create_dir_all(&save_dir).ok();

        let rt = runtime();
        let tx2 = tx.clone();
        let result: Result<(), String> = rt.block_on(async move {
            let addr_str = format!("{host}:{port}");
            push_info(&tx, format!("正在 TCP 连接 {addr_str} ..."));

            let stream = tokio::net::TcpStream::connect(&addr_str)
                .await
                .map_err(|e| format!("TCP 连接失败: {e}"))?;
            push_info(&tx, format!("TCP 已连接 {addr_str}"));

            let mut state = State { connected: true, ..State::default() };
            state.status = format!("TCP 已连接 {addr_str}");

            let mut reader = BufReader::new(stream);
            let mut line_buf: Vec<u8> = Vec::new();
            let mut file_buf: Vec<u8> = Vec::new();
            let mut file_ext: Option<String> = None;

            loop {
                let mut byte = [0u8; 1];
                match reader.read(&mut byte).await {
                    Ok(0) => {
                        push_info(&tx, "TCP 连接已关闭".to_string());
                        break;
                    }
                    Ok(_) => {
                        let b = byte[0];
                        if b == b'\n' {
                            let line = String::from_utf8_lossy(&line_buf).to_string();
                            line_buf.clear();
                            process_line(&line, &mut state, &mut file_buf, &mut file_ext, &save_dir, &tx);
                        } else if b != b'\r' {
                            line_buf.push(b);
                        }
                    }
                    Err(e) => {
                        push_info(&tx, format!("读取错误: {e}"));
                        break;
                    }
                }
            }

            state.connected = false;
            state.status = "TCP 已断开".into();
            let _ = tx.send(state);
            Ok(())
        });

        if let Err(e) = result {
            push_info(&tx2, format!("TCP 错误: {e}"));
            let mut s = State::default();
            s.connected = false;
            s.status = format!("TCP 连接失败: {e}");
            let _ = tx2.send(s);
        }
    });
}

fn push_info(tx: &Sender<State>, msg: String) {
    let mut s = State::default();
    s.entries.push(Entry {
        kind: DataKind::Info { line: msg.clone() },
        display: msg,
        timestamp: local_receive_time(),
    });
    s.connected = false;
    let _ = tx.send(s);
}

fn process_line(
    line: &str,
    state: &mut State,
    file_buf: &mut Vec<u8>,
    file_ext: &mut Option<String>,
    save_dir: &std::path::PathBuf,
    tx: &Sender<State>,
) {
    state.total_lines += 1;
    state.total_bytes += line.len() as u64;

    // 文件接收模式
    if file_ext.is_some() {
        file_buf.extend_from_slice(line.as_bytes());
        file_buf.push(b'\n');
        if line.is_empty() {
            let ext = file_ext.take().unwrap_or_else(|| "bin".to_string());
            let filename = format!("bt_file_{}.{}", state.file_count, ext);
            let path = save_dir.join(&filename);
            if let Ok(mut f) = std::fs::File::create(&path) {
                use std::io::Write;
                let _ = f.write_all(file_buf);
                state.file_count += 1;
                state.entries.push(Entry {
                    kind: DataKind::FileSaved { path: path.display().to_string(), size: file_buf.len() },
                    display: format!("已保存文件: {} ({} 字节)", path.display(), file_buf.len()),
                    timestamp: local_receive_time(),
                });
            }
            file_buf.clear();
        }
        push_state(state, tx);
        return;
    }

    // 检测文件头
    if let Some(ext) = detect_file_header(line.as_bytes()) {
        *file_ext = Some(ext.to_string());
        file_buf.clear();
        file_buf.extend_from_slice(line.as_bytes());
        file_buf.push(b'\n');
        push_state(state, tx);
        return;
    }

    let kind = classify(line);

    // 录制: 写入原始行
    if state.recording {
        if let Some(ref path) = state.record_file {
            if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(path) {
                use std::io::Write;
                let _ = writeln!(f, "{}", line);
                state.record_bytes += line.len() as u64 + 1;
            }
        }
    }

    // NMEA 校验和验证 + 解析
    if let DataKind::Nmea { .. } = kind {
        match verify_nmea_checksum(line) {
            Ok(()) => state.nmea_valid += 1,
            Err(e) => {
                state.nmea_invalid += 1;
            }
        }
        parse_nmea(line, &mut state.gps);

        // 超速检测
        if state.speed_limit > 0.0 && state.gps.speed_kmh > state.speed_limit {
            state.speed_warning = true;
        } else {
            state.speed_warning = false;
        }
        // 地理围栏检测
        if state.geofence_radius > 0.0 && state.geofence_lat != 0.0 && state.gps.latitude != 0.0 {
            let dlat = state.gps.latitude - state.geofence_lat;
            let dlon = state.gps.longitude - state.geofence_lon;
            let dist_m = (dlat * 111000.0).hypot(dlon * 111000.0 * (state.gps.latitude.to_radians()).cos());
            state.geofence_triggered = dist_m > state.geofence_radius;
        }
    }

    let display = match &kind {
        DataKind::Nmea { sentence } => sentence.clone(),
        DataKind::At { line } => line.clone(),
        DataKind::Text { line } => line.clone(),
        DataKind::Binary { hex } => format!("BIN: {}", hex),
        _ => String::new(),
    };
    if !display.is_empty() {
        state.entries.push(Entry { kind, display, timestamp: local_receive_time() });
        if state.entries.len() > 500 {
            state.entries.remove(0);
        }
    }
    push_state(state, tx);
}

fn push_state(state: &mut State, tx: &Sender<State>) {
    state.connected = true;
    let _ = tx.send(state.clone());
}

// ---------------------------------------------------------------------------
// GUI
// ---------------------------------------------------------------------------

struct App {
    rx: Option<Receiver<State>>,
    tx: Option<Sender<State>>,
    state: State,

    // 设备列表
    devices: Vec<DeviceInfo>,
    devices_loading: bool,
    devices_rx: Option<Receiver<Result<Vec<DeviceInfo>, String>>>,
    selected_addr: String,

    // 连接配置
    conn_mode: ConnMode,
    channel: u8,
    tcp_host: String,
    tcp_port: u16,

    auto_scroll: bool,
    connecting: bool,
    // 仪表盘模式
    dashboard_mode: bool,
    // 天顶图窗口开关
    show_skyplot: bool,
    // NMEA 解析结果窗口开关
    show_parse_result: bool,
}

impl App {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let mut fonts = egui::FontDefinitions::default();
        if let Ok(font_data) = std::fs::read("/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc") {
            fonts.font_data.insert("noto".to_owned(), egui::FontData::from_owned(font_data));
            fonts.families.get_mut(&egui::FontFamily::Proportional).unwrap().insert(0, "noto".to_owned());
        }
        cc.egui_ctx.set_fonts(fonts);
        cc.egui_ctx.set_visuals(egui::Visuals::light());

        let (tx, rx) = unbounded();

        let mut app = Self {
            rx: Some(rx),
            tx: Some(tx),
            state: State::default(),
            devices: Vec::new(),
            devices_loading: false,
            devices_rx: None,
            selected_addr: String::new(),
            conn_mode: ConnMode::Bluetooth,
            channel: 1,
            tcp_host: "192.168.1.100".to_string(),
            tcp_port: 50008,
            auto_scroll: true,
            connecting: false,
            dashboard_mode: false,
            show_skyplot: false,
            show_parse_result: true,
        };
        app.refresh_devices();
        app
    }

    fn refresh_devices(&mut self) {
        self.devices_loading = true;
        let (tx, rx): (Sender<Result<Vec<DeviceInfo>, String>>, Receiver<Result<Vec<DeviceInfo>, String>>) = unbounded();
        std::thread::spawn(move || {
            let r = runtime().block_on(list_paired_devices());
            let _ = tx.send(r);
        });
        self.devices_rx = Some(rx);
    }

    /// 对选中的设备做 SDP 查询, 自动发现 SPP channel
    fn auto_discover_channel(&mut self) {
        if self.selected_addr.is_empty() {
            return;
        }
        let addr = self.selected_addr.clone();
        self.connecting = true;
        std::thread::spawn(move || {
            let ch = discover_spp_channel(&addr);
            // 结果通过设备列表返回
            println!("SDP: {} -> channel {:?}", addr, ch);
        });
    }

    fn start(&mut self) {
        self.connecting = true;
        self.state.entries.clear();
        let (tx, rx) = unbounded();

        match self.conn_mode {
            ConnMode::Bluetooth => {
                if self.selected_addr.is_empty() {
                    self.state.status = "请先选择蓝牙设备".into();
                    self.connecting = false;
                    return;
                }
                let addr = self.selected_addr.clone();
                let ch = self.channel;
                start_bluetooth_reader(tx.clone(), addr, ch);
            }
            ConnMode::Tcp => {
                let host = self.tcp_host.clone();
                let port = self.tcp_port;
                start_tcp_reader(tx.clone(), host, port);
            }
        }

        self.tx = Some(tx);
        self.rx = Some(rx);
    }
}

// ---------------------------------------------------------------------------
// GUI 主循环
// ---------------------------------------------------------------------------

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // 接收后台读取线程的状态
        if let Some(rx) = &self.rx {
            while let Ok(s) = rx.try_recv() {
                self.state = s;
            }
        }
        // 接收设备列表刷新结果
        if let Some(rx) = &self.devices_rx {
            if let Ok(r) = rx.try_recv() {
                self.devices_loading = false;
                match r {
                    Ok(list) => {
                        let prev = self.selected_addr.clone();
                        self.devices = list;
                        if self.selected_addr.is_empty() {
                            if let Some(first) = self.devices.first() {
                                self.selected_addr = first.address.clone();
                            }
                        } else {
                            self.selected_addr = prev;
                        }
                    }
                    Err(e) => {
                        self.state.status = e;
                    }
                }
                self.devices_rx = None;
            }
        }
        ctx.request_repaint_after(Duration::from_millis(200));

        // ---- 顶部工具栏 ----
        egui::TopBottomPanel::top("toolbar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                // 连接模式切换
                ui.label("模式:");
                ui.selectable_value(&mut self.conn_mode, ConnMode::Bluetooth, "蓝牙 SPP");
                ui.selectable_value(&mut self.conn_mode, ConnMode::Tcp, "TCP");

                ui.separator();

                match self.conn_mode {
                    ConnMode::Bluetooth => {
                        ui.label("设备:");
                        egui::ComboBox::from_id_source("device_combo")
                            .selected_text(
                                self.devices.iter()
                                    .find(|d| d.address == self.selected_addr)
                                    .map(|d| format!("{} ({})", d.name, d.address))
                                    .unwrap_or_else(|| "请选择设备".into())
                            )
                            .show_ui(ui, |ui| {
                                for d in &self.devices {
                                    let label = format!(
                                        "{}  {}  [{}]{}",
                                        d.address,
                                        d.name,
                                        if d.paired { "已配对" } else { "未配对" },
                                        if d.connected { " ●已连" } else { "" }
                                    );
                                    ui.selectable_value(&mut self.selected_addr, d.address.clone(), label);
                                }
                            });

                        if ui.button("刷新").clicked() {
                            self.refresh_devices();
                        }

                        ui.separator();
                        ui.label("通道:");
                        ui.add(egui::DragValue::new(&mut self.channel).clamp_range(1..=30));

                        if ui.button("SDP 查通道").clicked() {
                            let addr = self.selected_addr.clone();
                            if !addr.is_empty() {
                                let ch = discover_spp_channel(&addr);
                                self.channel = ch.unwrap_or(self.channel);
                                self.state.status = format!("SDP 发现 channel: {:?}", ch);
                            }
                        }
                    }
                    ConnMode::Tcp => {
                        ui.label("地址:");
                        ui.text_edit_singleline(&mut self.tcp_host);
                        ui.label(":");
                        ui.add(egui::DragValue::new(&mut self.tcp_port).clamp_range(1..=65535));
                    }
                }

                ui.separator();
                if !self.state.connected {
                    if ui.button("连接").clicked() {
                        self.start();
                    }
                } else {
                    ui.colored_label(egui::Color32::GREEN, "● 接收中");
                }

                ui.separator();
                ui.label(format!("行:{}", self.state.total_lines));
                ui.label(format!("字节:{}", self.state.total_bytes));
                ui.label(format!("文件:{}", self.state.file_count));

                // 校验统计
                if self.state.nmea_valid + self.state.nmea_invalid > 0 {
                    let total = self.state.nmea_valid + self.state.nmea_invalid;
                    let pct = (self.state.nmea_valid as f64 / total as f64) * 100.0;
                    let color = if pct > 95.0 { egui::Color32::GREEN } else if pct > 80.0 { egui::Color32::YELLOW } else { egui::Color32::RED };
                    ui.colored_label(color, format!("校验:{}%", pct as u64));
                }

                // 录制按钮
                ui.separator();
                if !self.state.recording {
                    if ui.button("● 录制").clicked() {
                        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
                        let save_dir = std::path::PathBuf::from(home).join("bluetooth_received");
                        std::fs::create_dir_all(&save_dir).ok();
                        let timestamp = chrono_local_timestamp();
                        let path = save_dir.join(format!("nmea_record_{}.nmea", timestamp));
                        let _ = std::fs::write(&path, "");
                        self.state.recording = true;
                        self.state.record_file = Some(path.display().to_string());
                        self.state.record_bytes = 0;
                        self.state.status = format!("开始录制: {}", path.display());
                    }
                } else {
                    ui.colored_label(egui::Color32::RED, "● 录制中");
                    if ui.button("停止录制").clicked() {
                        self.state.recording = false;
                        self.state.status = format!("录制完成: {} ({} 字节)",
                            self.state.record_file.clone().unwrap_or_default(),
                            self.state.record_bytes);
                        self.state.record_file = None;
                    }
                }

                ui.checkbox(&mut self.auto_scroll, "自动滚动");

                // 仪表盘模式切换
                ui.separator();
                if ui.button(if self.dashboard_mode { "📊 详细视图" } else { "🚗 仪表盘" }).clicked() {
                    self.dashboard_mode = !self.dashboard_mode;
                }

                ui.separator();
                ui.toggle_value(&mut self.show_skyplot, "🛰 天顶图");
                ui.toggle_value(&mut self.show_parse_result, "📋 解析结果");
            });

            // 状态栏
            if !self.state.status.is_empty() {
                ui.horizontal(|ui| {
                    ui.colored_label(egui::Color32::DARK_GRAY, &self.state.status);
                });
            }
        });

        // ---- 主显示区 ----
        egui::CentralPanel::default().show(ctx, |ui| {
            // ----- 仪表盘模式 -----
            if self.dashboard_mode && self.state.connected {
                let g = &self.state.gps;
                ui.vertical_centered(|ui| {
                    ui.add_space(20.0);
                    ui.heading("🚗 驾驶仪表盘");
                    ui.add_space(20.0);

                    // 大字号车速
                    ui.label("车速");
                    ui.colored_label(
                        egui::Color32::from_rgb(0, 120, 255),
                        egui::RichText::new(format!("{:.1}", g.speed_kmh)).size(64.0).strong(),
                    );
                    ui.label("km/h");
                    ui.add_space(10.0);

                    // 航向箭头 + 方向
                    ui.horizontal(|ui| {
                        ui.label("航向:");
                        ui.colored_label(
                            egui::Color32::from_rgb(0, 180, 0),
                            egui::RichText::new(format!("{:.0}°", g.track_deg)).size(28.0).strong(),
                        );
                        let dir = match g.track_deg {
                            a if a < 22.5 || a >= 337.5 => "N",
                            a if a < 67.5 => "NE",
                            a if a < 112.5 => "E",
                            a if a < 157.5 => "SE",
                            a if a < 202.5 => "S",
                            a if a < 247.5 => "SW",
                            a if a < 292.5 => "W",
                            _ => "NW",
                        };
                        ui.label(format!("({})", dir));
                    });

                    ui.add_space(15.0);

                    // 关键信息网格
                    egui::Grid::new("dash_grid").num_columns(2).spacing(egui::vec2(30.0, 8.0)).show(ui, |ui| {
                        ui.label("纬度");
                        ui.label(format!("{:.6}°", g.latitude));
                        ui.end_row();
                        ui.label("经度");
                        ui.label(format!("{:.6}°", g.longitude));
                        ui.end_row();
                        ui.label("海拔");
                        ui.label(format!("{:.1} m", g.altitude));
                        ui.end_row();
                        ui.label("HDOP");
                        ui.label(format!("{:.1}", g.hdop));
                        ui.end_row();
                        ui.label("卫星");
                        ui.label(format!("用 {} / 见 {} 颗", g.satellites_used, g.satellites_in_view));
                        ui.end_row();
                        ui.label("UTC 时间");
                        ui.label(format!("{}", g.time));
                        ui.end_row();
                    });
                });
                return;
            }

            if self.state.entries.is_empty() && !self.state.connected {
                ui.vertical_centered(|ui| {
                    ui.add_space(40.0);
                    ui.heading("BtGpsServer 接收端");
                    ui.add_space(10.0);
                    ui.label("支持蓝牙 SPP 和 TCP 两种连接方式");
                    ui.add_space(20.0);
                    ui.label("蓝牙 SPP 模式:");
                    ui.label("1. 选择已配对的 BtGpsServer 手机");
                    ui.label("2. 点击「SDP 查通道」自动发现 SPP 端口");
                    ui.label("3. 点击「连接」");
                    ui.add_space(10.0);
                    ui.label("TCP 模式:");
                    ui.label("1. 切换到 TCP 模式");
                    ui.label("2. 输入手机 IP 地址和端口 (默认 50008)");
                    ui.label("3. 点击「连接」");
                    ui.add_space(10.0);
                    ui.colored_label(
                        egui::Color32::from_rgb(150, 80, 0),
                        "BtGpsServer 需先在手机端启动服务",
                    );
                });
                return;
            }

            // ----- GPS 信息卡片 -----
            let g = &self.state.gps;
            let has_fix = g.fix_quality > 0 || g.fix_valid;
            egui::Frame::none()
                .fill(egui::Color32::from_rgb(245, 250, 245))
                .inner_margin(egui::Margin::same(10.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.strong("GPS 状态:");
                        if has_fix {
                            ui.colored_label(egui::Color32::GREEN, "● 已定位");
                        } else {
                            ui.colored_label(egui::Color32::from_rgb(180, 120, 0), "● 定位中");
                        }
                        ui.separator();
                        ui.label(format!("时间: {} {}",
                            if g.date.is_empty() { "--" } else { &g.date },
                            if g.time.is_empty() { "--:--:--" } else { &g.time }));
                        ui.separator();
                        ui.label(format!("卫星: 用 {} / 见 {} 颗", g.satellites_used, g.satellites_in_view));
                    });
                    ui.add_space(4.0);
                    ui.horizontal(|ui| {
                        ui.label(format!("纬度:   {:.6}°", g.latitude));
                        ui.label(format!("经度:   {:.6}°", g.longitude));
                        ui.label(format!("海拔:   {:.1} m", g.altitude));
                    });
                    // 坐标转换显示
                    if g.latitude != 0.0 && g.longitude != 0.0 {
                        let (glat, glon) = wgs84_to_gcj02(g.latitude, g.longitude);
                        let (blat, blon) = wgs84_to_bd09(g.latitude, g.longitude);
                        ui.horizontal(|ui| {
                            ui.colored_label(egui::Color32::from_rgb(100, 100, 160),
                                format!("GCJ02: {:.6}, {:.6}", glat, glon));
                            ui.colored_label(egui::Color32::from_rgb(160, 100, 100),
                                format!("BD09: {:.6}, {:.6}", blat, blon));
                        });
                    }
                    ui.horizontal(|ui| {
                        ui.label(format!("速度:   {:.2} km/h  ({:.2} 节)", g.speed_kmh, g.speed_knots));
                        ui.label(format!("真航向: {:.1}°", g.track_deg));
                        if g.mag_heading != 0.0 {
                            ui.label(format!("磁航向: {:.1}°", g.mag_heading));
                        }
                    });
                    ui.horizontal(|ui| {
                        ui.label(format!("HDOP: {:.1}", g.hdop));
                        ui.label(format!("VDOP: {:.1}", g.vdop));
                        ui.label(format!("PDOP: {:.1}", g.pdop));
                        ui.label(format!("定位质量: {}", match g.fix_quality {
                            0 => "无效", 1 => "GPS", 2 => "DGPS", _ => "未知"
                        }));
                        if g.pressure_hpa > 0.0 {
                            ui.label(format!("气压: {:.1} hPa", g.pressure_hpa));
                        }
                        if g.declination != 0.0 {
                            ui.label(format!("磁偏角: {:.1}{}", g.declination, if g.declination_east { "E" } else { "W" }));
                        }
                    });
                });

            ui.add_space(8.0);

            // ----- SNR 信号曲线图 -----
            ui.strong("SNR 信号强度曲线 (dB-Hz):");
            egui::Frame::none()
                .fill(egui::Color32::from_rgb(250, 250, 250))
                .inner_margin(egui::Margin::same(6.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    use egui_plot::{Line, Plot, PlotPoints};

                    // 按 svid 分组绘制
                    // 收集所有出现过的 svid
                    let mut sats_seen: std::collections::HashMap<u32, (Const, egui::Color32)> = std::collections::HashMap::new();
                    for (_, snap) in &g.snr_history {
                        for (svid, _snr, c) in snap {
                            sats_seen.entry(*svid).or_insert((*c, c.color()));
                        }
                    }

                    let plot = Plot::new("snr_plot")
                        .view_aspect(2.5)
                        .width(ui.available_width())
                        .height(150.0)
                        .x_axis_label("时间 (秒)")
                        .y_axis_label("SNR (dB-Hz)");

                    plot.show(ui, |plot_ui| {
                        for (svid, (constellation, color)) in &sats_seen {
                            let points: PlotPoints = g.snr_history.iter()
                                .map(|(t, snap)| {
                                    let snr = snap.iter()
                                        .find(|(s, _, _)| s == svid)
                                        .map(|(_, snr, _)| *snr as f64)
                                        .unwrap_or(f64::NAN);
                                    [*t, snr]
                                })
                                .collect();
                            let line = Line::new(points)
                                .color(*color)
                                .name(format!("{} ({})", svid, constellation.label()));
                            plot_ui.line(line);
                        }
                    });
                });

            ui.add_space(8.0);

            // ----- 位置地图 -----
            ui.strong("位置地图:");
            egui::Frame::none()
                .fill(egui::Color32::from_rgb(235, 240, 248))
                .inner_margin(egui::Margin::same(6.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    let size = egui::Vec2::new(ui.available_width(), 220.0);
                    let (resp, painter) = ui.allocate_painter(size, egui::Sense::hover());
                    let rect = resp.rect;

                    // 背景 (网格)
                    painter.rect_filled(rect, 0.0, egui::Color32::from_rgb(230, 235, 245));

                    // 如果没有轨迹点
                    if g.track.is_empty() && g.latitude == 0.0 {
                        painter.text(
                            rect.center(),
                            egui::Align2::CENTER_CENTER,
                            "等待 GPS 定位...",
                            egui::FontId::new(14.0, egui::FontFamily::Proportional),
                            egui::Color32::from_rgb(120, 120, 140),
                        );
                        return;
                    }

                    // 计算轨迹边界
                    let lats: Vec<f64> = g.track.iter().map(|(la, _)| *la).collect();
                    let lons: Vec<f64> = g.track.iter().map(|(_, lo)| *lo).collect();
                    let cur_lat: f64 = g.latitude;
                    let cur_lon: f64 = g.longitude;
                    let all_lats = if lats.is_empty() { vec![cur_lat] } else { lats.clone() };
                    let all_lons = if lons.is_empty() { vec![cur_lon] } else { lons.clone() };
                    let mut min_lat: f64 = all_lats.iter().copied().fold(f64::INFINITY, f64::min);
                    let mut max_lat: f64 = all_lats.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                    let mut min_lon: f64 = all_lons.iter().copied().fold(f64::INFINITY, f64::min);
                    let mut max_lon: f64 = all_lons.iter().copied().fold(f64::NEG_INFINITY, f64::max);

                    // 扩展边界留点边距
                    let lat_pad = ((max_lat - min_lat).max(0.0001)) * 0.1 + 0.0005;
                    let lon_pad = ((max_lon - min_lon).max(0.0001)) * 0.1 + 0.0005;
                    min_lat -= lat_pad;
                    max_lat += lat_pad;
                    min_lon -= lon_pad;
                    max_lon += lon_pad;

                    // 坐标转换函数: 经纬度 → 屏幕
                    let to_screen = |lat: f64, lon: f64| -> egui::Pos2 {
                        let x = rect.left() + ((lon - min_lon) / (max_lon - min_lon)) as f32 * rect.width();
                        let y = rect.bottom() - ((lat - min_lat) / (max_lat - min_lat)) as f32 * rect.height();
                        egui::pos2(x, y)
                    };

                    // 画轨迹线
                    if g.track.len() >= 2 {
                        let points: Vec<egui::Pos2> = g.track.iter()
                            .map(|(la, lo)| to_screen(*la, *lo))
                            .collect();
                        for w in points.windows(2) {
                            painter.line_segment([w[0], w[1]], egui::Stroke::new(2.0, egui::Color32::from_rgb(0, 120, 255)));
                        }
                        // 轨迹起点
                        let start = to_screen(g.track[0].0, g.track[0].1);
                        painter.circle_filled(start, 4.0, egui::Color32::from_rgb(0, 180, 0));
                        painter.text(start + egui::vec2(-10.0, -16.0), egui::Align2::CENTER_BOTTOM, "起", egui::FontId::new(9.0, egui::FontFamily::Proportional), egui::Color32::from_rgb(0, 120, 0));
                    }

                    // 当前位置 (大绿点)
                    if cur_lat != 0.0 && cur_lon != 0.0 {
                        let cur = to_screen(cur_lat, cur_lon);
                        // 外圈光晕
                        painter.circle_filled(cur, 10.0, egui::Color32::from_rgba_unmultiplied(0, 200, 0, 50));
                        painter.circle_filled(cur, 6.0, egui::Color32::from_rgb(0, 200, 0));
                        painter.circle_stroke(cur, 6.0, egui::Stroke::new(2.0, egui::Color32::WHITE));
                        // 标注
                        painter.text(cur + egui::vec2(10.0, -10.0), egui::Align2::LEFT_BOTTOM, "当前位置", egui::FontId::new(10.0, egui::FontFamily::Proportional), egui::Color32::from_rgb(0, 100, 0));
                    }

                    // 左下角坐标标注
                    painter.text(rect.left_bottom() + egui::vec2(8.0, -8.0), egui::Align2::LEFT_BOTTOM,
                        format!("范围: {}°N ~ {}°N, {}°E ~ {}°E", min_lat, max_lat, min_lon, max_lon),
                        egui::FontId::new(9.0, egui::FontFamily::Monospace), egui::Color32::DARK_GRAY);
                });

            ui.add_space(8.0);

            // ----- 告警设置面板 -----
            egui::Frame::none()
                .fill(egui::Color32::from_rgb(255, 248, 230))
                .inner_margin(egui::Margin::same(6.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    ui.strong("告警设置:");
                    ui.horizontal(|ui| {
                        ui.label("限速 (km/h):");
                        ui.add(egui::DragValue::new(&mut self.state.speed_limit).clamp_range(0.0..=200.0).speed(1.0));
                        if self.state.speed_warning {
                            ui.colored_label(egui::Color32::from_rgb(255, 0, 0), "⚠ 超速!");
                        }
                    });
                    ui.horizontal(|ui| {
                        ui.label("围栏中心:");
                        ui.add(egui::DragValue::new(&mut self.state.geofence_lat).clamp_range(-90.0..=90.0).speed(0.0001));
                        ui.add(egui::DragValue::new(&mut self.state.geofence_lon).clamp_range(-180.0..=180.0).speed(0.0001));
                        ui.label("半径 (m):");
                        ui.add(egui::DragValue::new(&mut self.state.geofence_radius).clamp_range(0.0..=50000.0).speed(10.0));
                        if self.state.geofence_triggered {
                            ui.colored_label(egui::Color32::from_rgb(255, 100, 0), "⚠ 超出围栏!");
                        }
                        if ui.button("📍 设为当前位置").clicked() {
                            self.state.geofence_lat = self.state.gps.latitude;
                            self.state.geofence_lon = self.state.gps.longitude;
                            if self.state.geofence_radius == 0.0 {
                                self.state.geofence_radius = 1000.0;
                            }
                        }
                    });
                });

            ui.add_space(8.0);

            // ----- NMEA 日志窗口 (终端风格) -----
            ui.strong("NMEA 数据流:");
            egui::Frame::none()
                .fill(egui::Color32::from_rgb(30, 30, 30))
                .inner_margin(egui::Margin::same(6.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    egui::ScrollArea::vertical().stick_to_bottom(self.auto_scroll).show(ui, |ui| {
                        ui.with_layout(egui::Layout::top_down(egui::Align::LEFT), |ui| {
                            for entry in &self.state.entries {
                                let color = match entry.kind {
                                    DataKind::Nmea { .. } => egui::Color32::from_rgb(0, 220, 100),
                                    DataKind::At { .. } => egui::Color32::from_rgb(0, 180, 255),
                                    DataKind::Info { .. } => egui::Color32::from_rgb(255, 200, 0),
                                    DataKind::Binary { .. } => egui::Color32::from_rgb(255, 80, 80),
                                    DataKind::FileSaved { .. } => egui::Color32::from_rgb(200, 100, 255),
                                    DataKind::Text { .. } => egui::Color32::from_rgb(200, 200, 200),
                                };
                                // 行时间戳前缀 (灰色)
                                ui.horizontal(|ui| {
                                    ui.colored_label(
                                        egui::Color32::from_rgb(120, 120, 120),
                                        egui::RichText::new(format!("[{}] ", entry.timestamp)).family(egui::FontFamily::Monospace).size(11.0),
                                    );
                                    ui.colored_label(color, egui::RichText::new(&entry.display).family(egui::FontFamily::Monospace).size(12.0));
                                });
                            }
                        });
                    });
                });
        });

        // ---- 独立窗口: 卫星天顶图 (由用户打开) ----
        if self.show_skyplot {
            let g = &self.state.gps;
            egui::Window::new("🛰 卫星天顶图")
                .open(&mut self.show_skyplot)
                .default_size(egui::vec2(620.0, 380.0))
                .resizable(true)
                .min_size(egui::vec2(360.0, 320.0))
                .show(ctx, |ui| {
                    egui::Frame::none()
                        .fill(egui::Color32::from_rgb(248, 248, 255))
                        .inner_margin(egui::Margin::same(8.0))
                        .rounding(4.0)
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                // 左: 天顶图, 跟随窗口宽度自适应
                                // 为右侧列表预留约 250 px, 剩余宽度给天顶图
                                let avail_w = ui.available_width();
                                let plot_w = (avail_w - 250.0).clamp(180.0, 600.0);
                                let plot_h = (ui.available_height().min(340.0)).max(200.0);
                                let size = egui::Vec2::new(plot_w, plot_h);
                                let (resp, painter) = ui.allocate_painter(size, egui::Sense::hover());
                                let rect = resp.rect;
                                let center = rect.center();
                                let r = rect.width().min(rect.height()) / 2.0 - 10.0;

                                painter.circle_stroke(center, r, egui::Stroke::new(1.0, egui::Color32::from_rgb(180, 180, 200)));
                                painter.circle_stroke(center, r * 2.0/3.0, egui::Stroke::new(0.5, egui::Color32::from_rgb(210, 210, 220)));
                                painter.circle_stroke(center, r * 1.0/3.0, egui::Stroke::new(0.5, egui::Color32::from_rgb(210, 210, 220)));
                                painter.line_segment([egui::pos2(center.x - r, center.y), egui::pos2(center.x + r, center.y)], egui::Stroke::new(0.5, egui::Color32::from_rgb(210, 210, 220)));
                                painter.line_segment([egui::pos2(center.x, center.y - r), egui::pos2(center.x, center.y + r)], egui::Stroke::new(0.5, egui::Color32::from_rgb(210, 210, 220)));
                                let font = egui::FontId::new(10.0, egui::FontFamily::Proportional);
                                let font_mono = egui::FontId::new(8.0, egui::FontFamily::Monospace);
                                painter.text(egui::pos2(center.x, center.y - r - 12.0), egui::Align2::CENTER_BOTTOM, "N", font.clone(), egui::Color32::DARK_GRAY);
                                painter.text(egui::pos2(center.x + r + 8.0, center.y), egui::Align2::CENTER_CENTER, "E", font.clone(), egui::Color32::DARK_GRAY);
                                painter.text(egui::pos2(center.x, center.y + r + 4.0), egui::Align2::CENTER_TOP, "S", font.clone(), egui::Color32::DARK_GRAY);
                                painter.text(egui::pos2(center.x - r - 8.0, center.y), egui::Align2::CENTER_CENTER, "W", font, egui::Color32::DARK_GRAY);

                                for sat in &g.sats {
                                    let rad = (90.0 - sat.elevation) / 90.0 * r;
                                    let angle = (sat.azimuth - 90.0).to_radians();
                                    let x = center.x + rad * angle.cos();
                                    let y = center.y + rad * angle.sin();
                                    let pos = egui::pos2(x as f32, y as f32);
                                    let dot_r = 3.0 + (sat.snr / 50.0) * 5.0;
                                    let color = if sat.used {
                                        sat.constellation.color()
                                    } else {
                                        sat.constellation.color().gamma_multiply(0.4)
                                    };
                                    painter.circle_filled(pos, dot_r, color);
                                    if !sat.used {
                                        painter.circle_stroke(pos, dot_r, egui::Stroke::new(1.0, color));
                                    }
                                    painter.text(pos + egui::vec2(dot_r + 2.0, -dot_r), egui::Align2::LEFT_BOTTOM, format!("{}", sat.svid), font_mono.clone(), egui::Color32::DARK_GRAY);
                                }

                                // 右: 卫星列表 + 图例, 空间不足时可滚动
                                egui::ScrollArea::vertical()
                                    .max_width(250.0)
                                    .auto_shrink([false, true])
                                    .show(ui, |ui| {
                                        ui.vertical(|ui| {
                                            ui.strong("卫星列表:");
                                            egui::Grid::new("sat_grid").num_columns(5).striped(true).show(ui, |ui| {
                                                ui.label("SV");
                                                ui.label("仰角");
                                                ui.label("方位");
                                                ui.label("SNR");
                                                ui.label("用");
                                                ui.end_row();
                                                for sat in &g.sats {
                                                    ui.colored_label(sat.constellation.color(), format!("{}", sat.svid));
                                                    ui.label(format!("{:.0}°", sat.elevation));
                                                    ui.label(format!("{:.0}°", sat.azimuth));
                                                    ui.label(format!("{:.0}", sat.snr));
                                                    ui.label(if sat.used { "✓" } else { "" });
                                                    ui.end_row();
                                                }
                                            });
                                            ui.add_space(6.0);
                                            ui.separator();
                                            ui.strong("图例说明:");
                                            ui.horizontal_wrapped(|ui| {
                                                ui.label("星座:");
                                                for c in [Const::Gps, Const::Glonass, Const::Beidou, Const::Galileo, Const::Qzss] {
                                                    ui.colored_label(c.color(), "●");
                                                    ui.label(c.label());
                                                }
                                            });
                                            ui.horizontal_wrapped(|ui| {
                                                ui.label("圆环:");
                                                ui.label("外圈=地平线(0°)  中圈=30°  内圈=60°  中心=天顶(90°)");
                                            });
                                            ui.horizontal_wrapped(|ui| {
                                                ui.label("方位:");
                                                ui.label("上=N(北)  右=E(东)  下=S(南)  左=W(西)");
                                            });
                                        });
                                    });
                            });
                        });
                });
        }

        // ---- 独立窗口: NMEA 解析结果 ----
        if self.show_parse_result {
            let g = &self.state.gps;
            egui::Window::new("📋 NMEA 解析结果")
                .open(&mut self.show_parse_result)
                .default_size(egui::vec2(440.0, 420.0))
                .resizable(true)
                .min_size(egui::vec2(300.0, 260.0))
                .show(ctx, |ui| {
                    egui::ScrollArea::vertical().show(ui, |ui| {
                        let has_fix = g.fix_quality > 0 || g.fix_valid;
                        ui.horizontal(|ui| {
                            ui.strong("GPS 状态:");
                            if has_fix {
                                ui.colored_label(egui::Color32::GREEN, "● 已定位");
                            } else {
                                ui.colored_label(egui::Color32::from_rgb(180, 120, 0), "● 定位中");
                            }
                        });
                        ui.add_space(4.0);
                        egui::Grid::new("parse_result_grid").num_columns(2).striped(true).show(ui, |ui| {
                            ui.label("日期");
                            ui.label(format!("{}", if g.date.is_empty() { "--" } else { &g.date }));
                            ui.end_row();
                            ui.label("UTC 时间");
                            ui.label(format!("{}", if g.time.is_empty() { "--:--:--" } else { &g.time }));
                            ui.end_row();
                            ui.label("纬度");
                            ui.label(format!("{:.6}°", g.latitude));
                            ui.end_row();
                            ui.label("经度");
                            ui.label(format!("{:.6}°", g.longitude));
                            ui.end_row();
                            ui.label("海拔");
                            ui.label(format!("{:.1} m", g.altitude));
                            ui.end_row();
                            ui.label("速度");
                            ui.label(format!("{:.2} km/h  ({:.2} 节)", g.speed_kmh, g.speed_knots));
                            ui.end_row();
                            ui.label("真航向");
                            ui.label(format!("{:.1}°", g.track_deg));
                            ui.end_row();
                            if g.mag_heading != 0.0 {
                                ui.label("磁航向");
                                ui.label(format!("{:.1}°", g.mag_heading));
                                ui.end_row();
                            }
                            ui.label("HDOP");
                            ui.label(format!("{:.1}", g.hdop));
                            ui.end_row();
                            ui.label("VDOP");
                            ui.label(format!("{:.1}", g.vdop));
                            ui.end_row();
                            ui.label("PDOP");
                            ui.label(format!("{:.1}", g.pdop));
                            ui.end_row();
                            ui.label("定位质量");
                            ui.label(match g.fix_quality {
                                0 => "无效", 1 => "GPS", 2 => "DGPS", _ => "未知"
                            });
                            ui.end_row();
                            ui.label("卫星 (用/见)");
                            ui.label(format!("{} / {}", g.satellites_used, g.satellites_in_view));
                            ui.end_row();
                            if g.pressure_hpa > 0.0 {
                                ui.label("气压");
                                ui.label(format!("{:.1} hPa", g.pressure_hpa));
                                ui.end_row();
                            }
                            if g.declination != 0.0 {
                                ui.label("磁偏角");
                                ui.label(format!("{:.1}{}", g.declination, if g.declination_east { "E" } else { "W" }));
                                ui.end_row();
                            }
                        });
                        if g.latitude != 0.0 && g.longitude != 0.0 {
                            ui.add_space(6.0);
                            let (glat, glon) = wgs84_to_gcj02(g.latitude, g.longitude);
                            let (blat, blon) = wgs84_to_bd09(g.latitude, g.longitude);
                            ui.horizontal(|ui| {
                                ui.colored_label(egui::Color32::from_rgb(100, 100, 160),
                                    format!("GCJ02: {:.6}, {:.6}", glat, glon));
                            });
                            ui.horizontal(|ui| {
                                ui.colored_label(egui::Color32::from_rgb(160, 100, 100),
                                    format!("BD09: {:.6}, {:.6}", blat, blon));
                            });
                        }
                    });
                });
        }
    }
}

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------

fn main() {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([900.0, 620.0])
            .with_title("BtGpsServer 接收端"),
        ..Default::default()
    };

    eframe::run_native(
        "BtGpsServer 接收端",
        options,
        Box::new(|cc| Box::new(App::new(cc))),
    ).unwrap();
}
