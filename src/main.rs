use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use warp::{Filter, Rejection, Reply};
use serde::{Deserialize, Serialize};
use warp::ws::{Ws, Message};
use futures::{SinkExt, StreamExt};

#[derive(Debug, Deserialize)]
struct CreateChannelRequest {
    channelname: String,
}

#[derive(Debug, Serialize)]
struct CreateChannelResponse {
    message: String,
}

#[derive(Clone, Debug)]
struct ChannelState {
    channels: Arc<Mutex<HashMap<String, bool>>>,
}

#[tokio::main]
async fn main() {
    println!("🚀 Starting WebRTC signaling server on 127.0.0.1:18080");
    println!("💡 Debug mode activated");
    
    let state = ChannelState {
        channels: Arc::new(Mutex::new(HashMap::new())),
    };

    // HTTP路由：创建频道
    let create_channel = warp::path!("create_channel")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(warp::body::json())
        .and_then(create_channel_handler);

    // WebSocket路由
    let ws_route = warp::path("ws")
        .and(warp::ws())
        .and(with_state(state.clone()))
        .map(|ws: Ws, state: ChannelState| {
            println!("🔌 New WebSocket connection attempt");
            ws.on_upgrade(move |websocket| async move {
                println!("⭐ WebSocket connection upgraded");
                handle_websocket(websocket).await;
            })
        });

    // 定义通配路由
    let fallback = warp::any()
    .and(warp::body::bytes())
    .then(fallback_handler);

    // 组合所有路由
    let routes = create_channel
        .or(ws_route)
        .or(fallback)
        .with(warp::cors()
        .allow_any_origin()
        .allow_headers(vec!["*"]) // 允许所有请求头
        .allow_methods(vec!["POST", "GET", "OPTIONS", "PUT", "DELETE", "PATCH"])); // 允许所有常见方法
    warp::serve(routes).run(([172, 17, 0, 4], 18080)).await;
}


// 通配处理函数
async fn fallback_handler(body: warp::hyper::body::Bytes) -> impl Reply {
    // 打印接收到的数据
    if let Ok(data_str) = std::str::from_utf8(&body) {
        println!("Received data in fallback: {}", data_str);
    } else {
        println!("Received non - UTF8 data in fallback");
    }

    warp::reply::with_status("This is a fallback response for all other paths", warp::http::StatusCode::NOT_FOUND)
}


fn with_state(state: ChannelState) -> impl Filter<Extract = (ChannelState,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || state.clone())
}

async fn create_channel_handler(
    state: ChannelState,
    req: CreateChannelRequest,
) -> Result<impl Reply, Rejection> {
    println!("📥 Received create channel request for: {}", req.channelname);
    
    let mut channels = match state.channels.lock() {
        Ok(lock) => lock,
        Err(e) => {
            eprintln!("🔒 Mutex lock error: {}", e);
            return Ok(warp::reply::with_status(
                warp::reply::json(&CreateChannelResponse {
                    message: "Server error".to_string(),
                }),
                warp::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    };
    
    if channels.contains_key(&req.channelname) {
        println!("⚠️ Channel '{}' already exists", req.channelname);
        Ok(warp::reply::with_status(
            warp::reply::json(&CreateChannelResponse {
                message: format!("Channel '{}' already exists", req.channelname),
            }),
            warp::http::StatusCode::CONFLICT,
        ))
    } else {
        channels.insert(req.channelname.clone(), true);
        println!("✅ Channel '{}' created successfully", req.channelname);
        Ok(warp::reply::with_status(
            warp::reply::json(&CreateChannelResponse {
                message: format!("Channel '{}' created", req.channelname),
            }),
            warp::http::StatusCode::OK,
        ))
    }
}

async fn handle_websocket(websocket: warp::ws::WebSocket) {
    println!("🌐 WebSocket connection established");
    let (mut tx, mut rx) = websocket.split();
    
    while let Some(result) = rx.next().await {
        match result {
            Ok(msg) => {
                if let Ok(text) = msg.to_str() {
                    println!("📩 Received message: {}", text);
                    // 示例：回声消息
                    let _ = tx.send(Message::text(format!("Echo: {}", text))).await;
                }
            }
            Err(e) => {
                eprintln!("❌ WebSocket error: {}", e);
                break;
            }
        }
    }
    
    println!("🔴 WebSocket connection closed");
}