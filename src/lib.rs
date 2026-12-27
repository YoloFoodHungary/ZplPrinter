use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use reqwest::Client;
use serde::Serialize;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

const MAX_LABEL_BYTES: usize = 1_048_576;
const MAX_PREVIEWS: usize = 50;
const LABELARY_URL: &str = "https://api.labelary.com/v1/printers";

#[derive(Clone, Debug)]
pub struct Config {
    pub printer_host: String,
    pub printer_port: u16,
    pub web_host: String,
    pub web_port: u16,
    pub density: u8,
    pub width: f32,
    pub height: f32,
    pub unit: Unit,
}

#[derive(Clone, Copy, Debug)]
pub enum Unit {
    Inches,
    Centimeters,
    Millimeters,
}

impl Unit {
    fn as_inches(self, value: f32) -> f32 {
        match self {
            Self::Inches => value,
            Self::Centimeters => value / 2.54,
            Self::Millimeters => value / 25.4,
        }
    }
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let config = Self {
            printer_host: env_string("ZPL_HOST", "127.0.0.1"),
            printer_port: env_parse("ZPL_PORT", 9100)?,
            web_host: env_string("WEB_HOST", "127.0.0.1"),
            web_port: env_parse("WEB_PORT", 3000)?,
            density: env_parse("ZPL_DENSITY", 8)?,
            width: env_parse("LABEL_WIDTH", 4.0)?,
            height: env_parse("LABEL_HEIGHT", 6.0)?,
            unit: match env_string("LABEL_UNIT", "in").to_lowercase().as_str() {
                "in" | "inch" | "inches" => Unit::Inches,
                "cm" | "centimeter" | "centimeters" => Unit::Centimeters,
                "mm" | "millimeter" | "millimeters" => Unit::Millimeters,
                value => return Err(format!("Unsupported LABEL_UNIT value: {value}")),
            },
        };
        if ![6, 8, 12, 24].contains(&config.density) {
            return Err("ZPL_DENSITY must be one of 6, 8, 12, or 24 dpmm".into());
        }
        if !config.width.is_finite()
            || !config.height.is_finite()
            || config.width <= 0.0
            || config.height <= 0.0
            || config.width > 200.0
            || config.height > 200.0
        {
            return Err("LABEL_WIDTH and LABEL_HEIGHT must be between 0 and 200".into());
        }
        Ok(config)
    }
}

fn env_string(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn env_parse<T: std::str::FromStr>(name: &str, default: T) -> Result<T, String> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| format!("Invalid {name} value: {value}")),
        Err(_) => Ok(default),
    }
}

#[derive(Clone)]
struct AppState {
    config: Arc<Config>,
    client: Client,
    labels: Arc<RwLock<VecDeque<Label>>>,
    next_id: Arc<std::sync::atomic::AtomicU64>,
}

struct Label {
    id: u64,
    created_at: u64,
    zpl: String,
    png: Vec<u8>,
}

#[derive(Serialize)]
struct LabelSummary {
    id: u64,
    created_at: u64,
    zpl: String,
}

#[derive(Serialize)]
struct Status {
    printer_host: String,
    printer_port: u16,
    web_host: String,
    web_port: u16,
    density: u8,
    width_inches: f32,
    height_inches: f32,
    preview_count: usize,
}

pub fn router(config: Config) -> Router {
    let state = AppState {
        config: Arc::new(config),
        client: Client::new(),
        labels: Arc::new(RwLock::new(VecDeque::new())),
        next_id: Arc::new(std::sync::atomic::AtomicU64::new(1)),
    };
    router_with_state(state)
}

async fn serve_printer(listener: TcpListener, state: AppState) {
    loop {
        match listener.accept().await {
            Ok((stream, address)) => {
                let state = state.clone();
                tokio::spawn(async move {
                    info!(%address, "Printer client connected");
                    if let Err(error) = handle_connection(stream, state).await {
                        warn!(%address, %error, "Printer connection failed");
                    }
                });
            }
            Err(error) => error!(%error, "Unable to accept printer connection"),
        }
    }
}

pub async fn run(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let printer_listener =
        TcpListener::bind((config.printer_host.as_str(), config.printer_port)).await?;
    let web_listener = TcpListener::bind((config.web_host.as_str(), config.web_port)).await?;
    let state = AppState {
        config: Arc::new(config),
        client: Client::new(),
        labels: Arc::new(RwLock::new(VecDeque::new())),
        next_id: Arc::new(std::sync::atomic::AtomicU64::new(1)),
    };

    info!(address = %printer_listener.local_addr()?, "ZPL printer listening");
    info!(address = %web_listener.local_addr()?, "Preview UI listening");

    let app = router_with_state(state.clone());
    tokio::try_join!(axum::serve(web_listener, app), async move {
        serve_printer(printer_listener, state).await;
        Ok::<(), std::io::Error>(())
    })?;
    Ok(())
}

fn router_with_state(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/status", get(status))
        .route("/api/labels", get(labels))
        .route("/api/labels/:id.png", get(label_png))
        .route("/api/preview", post(preview))
        .with_state(state)
}

async fn handle_connection(mut stream: TcpStream, state: AppState) -> Result<(), String> {
    let mut input = [0; 8192];
    let mut pending = Vec::new();
    loop {
        let read = stream
            .read(&mut input)
            .await
            .map_err(|error| format!("read failed: {error}"))?;
        if read == 0 {
            if !pending.is_empty() {
                if let Err(error) = process_zpl(&state, ensure_end_marker(&mut pending)).await {
                    warn!(%error, "Unable to render label");
                }
            }
            return Ok(());
        }
        pending.extend_from_slice(&input[..read]);
        while let Some(end) = find_end_marker(&pending) {
            let zpl = pending.drain(..end + 3).collect::<Vec<_>>();
            if let Err(error) = process_zpl(&state, zpl).await {
                warn!(%error, "Unable to render label; continuing with the next label");
            }
        }
        if pending.len() > MAX_LABEL_BYTES {
            return Err(format!("label exceeded {MAX_LABEL_BYTES} bytes"));
        }
    }
}

fn find_end_marker(bytes: &[u8]) -> Option<usize> {
    bytes.windows(3).position(|window| window == b"^XZ")
}

fn ensure_end_marker(bytes: &mut Vec<u8>) -> Vec<u8> {
    if find_end_marker(bytes).is_none() {
        bytes.extend_from_slice(b"^XZ");
    }
    std::mem::take(bytes)
}

async fn process_zpl(state: &AppState, bytes: Vec<u8>) -> Result<(), String> {
    let zpl = String::from_utf8_lossy(&bytes).into_owned();
    let png = render_zpl(state, &zpl).await?;
    save_label(state, zpl, png).await;
    Ok(())
}

async fn render_zpl(state: &AppState, zpl: &str) -> Result<Vec<u8>, String> {
    let config = &state.config;
    let width = config.unit.as_inches(config.width);
    let height = config.unit.as_inches(config.height);
    let url = format!(
        "{LABELARY_URL}/{}dpmm/labels/{width:.3}x{height:.3}/0/",
        config.density
    );
    let response = state
        .client
        .post(url)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(zpl.to_owned())
        .send()
        .await
        .map_err(|error| format!("Labelary request failed: {error}"))?;
    if !response.status().is_success() {
        let status = response.status();
        let message = response.text().await.unwrap_or_default();
        return Err(format!("Labelary returned {status}: {message}"));
    }
    response
        .bytes()
        .await
        .map(|bytes| bytes.to_vec())
        .map_err(|error| format!("Unable to read Labelary image: {error}"))
}

async fn save_label(state: &AppState, zpl: String, png: Vec<u8>) {
    let id = state
        .next_id
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let created_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut labels = state.labels.write().await;
    labels.push_front(Label {
        id,
        created_at,
        zpl,
        png,
    });
    labels.truncate(MAX_PREVIEWS);
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../web/index.html"))
}

async fn status(State(state): State<AppState>) -> Json<Status> {
    let labels = state.labels.read().await;
    Json(Status {
        printer_host: state.config.printer_host.clone(),
        printer_port: state.config.printer_port,
        web_host: state.config.web_host.clone(),
        web_port: state.config.web_port,
        density: state.config.density,
        width_inches: state.config.unit.as_inches(state.config.width),
        height_inches: state.config.unit.as_inches(state.config.height),
        preview_count: labels.len(),
    })
}

async fn labels(State(state): State<AppState>) -> Json<Vec<LabelSummary>> {
    Json(
        state
            .labels
            .read()
            .await
            .iter()
            .map(|label| LabelSummary {
                id: label.id,
                created_at: label.created_at,
                zpl: label.zpl.clone(),
            })
            .collect(),
    )
}

async fn label_png(Path(id): Path<u64>, State(state): State<AppState>) -> Response {
    let labels = state.labels.read().await;
    match labels.iter().find(|label| label.id == id) {
        Some(label) => (
            [
                (header::CONTENT_TYPE, "image/png"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            label.png.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn preview(State(state): State<AppState>, body: Bytes) -> Response {
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, "Provide ZPL in the request body").into_response();
    }
    if body.len() > MAX_LABEL_BYTES {
        return (StatusCode::PAYLOAD_TOO_LARGE, "ZPL exceeds the 1 MiB limit").into_response();
    }
    let zpl = String::from_utf8_lossy(&body).into_owned();
    match render_zpl(&state, &zpl).await {
        Ok(png) => {
            save_label(&state, zpl, png.clone()).await;
            ([(header::CONTENT_TYPE, "image/png")], png).into_response()
        }
        Err(error) => {
            error!(%error, "Preview rendering failed");
            (StatusCode::BAD_GATEWAY, error).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_end_markers_across_input_chunks() {
        let mut pending = b"^XA^FO10,10^FDhello^X".to_vec();
        assert_eq!(find_end_marker(&pending), None);
        pending.extend_from_slice(b"Z^XA^XZ");
        assert_eq!(find_end_marker(&pending), Some(19));
        let first = pending.drain(..22).collect::<Vec<_>>();
        assert_eq!(first, b"^XA^FO10,10^FDhello^XZ");
        assert_eq!(find_end_marker(&pending), Some(3));
    }

    #[test]
    fn adds_end_marker_to_incomplete_label_on_disconnect() {
        let mut pending = b"^XA^FDhello".to_vec();
        assert_eq!(ensure_end_marker(&mut pending), b"^XA^FDhello^XZ");
    }

    #[test]
    fn converts_label_dimensions_to_inches() {
        assert!((Unit::Centimeters.as_inches(10.16) - 4.0).abs() < 0.001);
        assert!((Unit::Millimeters.as_inches(101.6) - 4.0).abs() < 0.001);
        assert_eq!(Unit::Inches.as_inches(4.0), 4.0);
    }
}
