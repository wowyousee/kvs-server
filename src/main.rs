use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use warp::{Filter, Rejection, Reply};
use serde::{Deserialize, Serialize};
use warp::ws::{Ws, Message};
use warp::http::{Method, StatusCode};
use futures::{SinkExt, StreamExt};
use bytes;


#[derive(Debug, Deserialize)]
struct CreateChannelRequest {
    channelname: String,
}

#[derive(Debug, Serialize)]
struct CreateChannelResponse {
    message: String,
}

#[derive(Debug, Deserialize)]
struct DescribeSignalingChannelRequest {
    channelname: String,
}

#[derive(Debug, Deserialize)]
struct CreateSignalingChannelRequest {
    channelname: String,
}

#[derive(Clone, Debug)]
struct ChannelState {
    channels: Arc<Mutex<HashMap<String, bool>>>,
}

#[tokio::main]
async fn main() {
    println!("🚀 Starting WebRTC signaling server on 127.0.0.1:3030");
    println!("💡 Debug mode activated");
    
    let state = ChannelState {
        channels: Arc::new(Mutex::new(HashMap::new())),
    };

    // 全局请求日志
    let log = warp::log::custom(|info| {
        println!(
            "[{}] {} {} -> {}",
            chrono::Local::now().format("%T%.3f"),
            info.method(),
            info.path(),
            info.status()
        );
    });

    // HTTP路由：创建频道
    let create_channel = warp::path!("create_channel")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(warp::body::json())
        .and_then(create_channel_handler)
        .with(warp::reply::with::header("version", "1.0"));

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

    // 修改后的log_request_body filter
    fn log_request_body() -> impl Filter<Extract = (), Error = Rejection> + Clone {
        warp::body::bytes()
            .and_then(|bytes: bytes::Bytes| async move {
                if !bytes.is_empty() {
                    match std::str::from_utf8(&bytes) {
                        Ok(body) => println!("📄 Raw request body: {}", body),
                        Err(_) => println!("📄 Raw request body (binary): {:?}", bytes),
                    }
                }
                Ok::<(), Rejection>(())
            })
            .untuple_one()
    }

    // 新增路由：描述信令频道
    let describe_channel = warp::path!("describeSignalingChannel")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(log_request_body())  // 添加日志filter
        .and(warp::body::json())
        .and_then(describe_channel_handler);

    // 新增路由：创建信令频道
    let create_signaling_channel = warp::path!("createSignalingChannel")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(log_request_body())  // 添加日志filter
        .and(warp::body::json())
        .and_then(create_signaling_channel_handler);

    // 处理未匹配的请求
    // let not_found = warp::any()
    //     .map(|| {
    //         let msg = "❌ Route not found";
    //         warp::reply::with_status(msg, StatusCode::NOT_FOUND)
    //     });
    use warp::Reply;

    let not_found = warp::any().and_then(|| async move { 
        Err::<Box<dyn Reply>, warp::Rejection>(warp::reject::not_found()) 
    });

    // 组合路由并添加跨域支持
    let routes = create_channel
        .or(ws_route)
        .or(describe_channel)
        .or(create_signaling_channel)
        .or(not_found)
        .recover(handle_rejection) // 错误恢复处理
        .with(log)
        .with(warp::cors()
            .allow_any_origin()
            .allow_headers(vec!["content-type"])
            .allow_methods(vec![Method::POST]));

    warp::serve(routes).run(([172, 17, 0, 4], 18080)).await;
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

// 新增的错误处理函数
async fn handle_rejection(err: Rejection) -> Result<impl Reply, std::convert::Infallible> {
    let (code, message) = if err.is_not_found() {
        (StatusCode::NOT_FOUND, "Path not found")
    } else if let Some(e) = err.find::<warp::filters::body::BodyDeserializeError>() {
        eprintln!("💥 Invalid request body: {}", e);
        (StatusCode::BAD_REQUEST, "Invalid request body")
    } else if let Some(e) = err.find::<warp::reject::MethodNotAllowed>() {
        eprintln!("🚫 Method not allowed: {}", e);
        (StatusCode::METHOD_NOT_ALLOWED, "HTTP method not allowed")
    } else {
        eprintln!("🔥 Unhandled rejection: {:?}", err);
        (StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    };

    Ok(warp::reply::with_status(message, code))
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

// 新增handler：描述信令频道
async fn describe_channel_handler(
    state: ChannelState,
    req: DescribeSignalingChannelRequest,
) -> Result<impl Reply, Rejection> {
    println!("📥 Received describe channel request for: {}", req.channelname);
    println!("📄 Request body: {:?}", req);

    // 这里可以添加实际的业务逻辑
    Ok(warp::reply::with_status(
        warp::reply::json(&CreateChannelResponse {
            message: format!("Describe channel '{}'", req.channelname),
        }),
        warp::http::StatusCode::OK,
    ))
}

// 新增handler：创建信令频道
async fn create_signaling_channel_handler(
    state: ChannelState,
    req: CreateSignalingChannelRequest,
) -> Result<impl Reply, Rejection> {
    println!("📥 Received create signaling channel request for: {}", req.channelname);
    println!("📄 Request body: {:?}", req);

    // 这里可以添加实际的业务逻辑
    Ok(warp::reply::with_status(
        warp::reply::json(&CreateChannelResponse {
            message: format!("Signaling channel '{}' created", req.channelname),
        }),
        warp::http::StatusCode::OK,
    ))
}