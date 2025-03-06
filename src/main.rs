use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use warp::{Filter, Rejection, Reply};
use serde::{Deserialize, Serialize};
use warp::ws::{Ws, Message};
use warp::http::{Method, StatusCode};
use futures::{SinkExt, StreamExt};
use bytes;
use bytes::Bytes;
use serde_json;
use serde_json::json;


#[derive(Debug, Deserialize)]
struct CreateChannelRequest {
    ChannelName: String,
}
#[derive(Debug, Serialize)]
struct CreateChannelResponse {
    #[serde(rename = "Message")]
    message: String,
}

#[derive(Debug, Deserialize)]
struct DescribeSignalingChannelRequest {
    #[serde(rename = "ChannelName")]
    channel_name: String,
}

#[derive(Debug, Deserialize)]
struct CreateSignalingChannelRequest {
    #[serde(rename = "ChannelName")]
    channel_name: String,
    #[serde(rename = "ChannelType")]
    channel_type: String,
    #[serde(rename = "SingleMasterConfiguration")]
    single_master_config: SingleMasterConfig,
}

#[derive(Debug, Serialize)]
struct ChannelInfo {
    #[serde(rename = "ChannelARN")]
    channel_arn: String,
    #[serde(rename = "ChannelName")]
    channel_name: String,
    #[serde(rename = "ChannelStatus")]
    channel_status: String,
    #[serde(rename = "ChannelType")]
    channel_type: String,
    #[serde(rename = "CreationTime")]
    creation_time: f64,
    #[serde(rename = "SingleMasterConfiguration")]
    single_master_config: SingleMasterConfig,
    #[serde(rename = "Version")]
    version: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct SingleMasterConfig {
    #[serde(rename = "MessageTtlSeconds")]
    message_ttl: u32,
}

#[derive(Debug, Serialize)]
struct CreateSignalingChannelResponse {
    #[serde(rename = "ChannelARN")]
    channel_arn: String,
}

#[derive(Debug, Deserialize)]
struct GetSignalingChannelEndpointRequest {
    #[serde(rename = "ChannelARN")]
    channel_arn: String,
    #[serde(rename = "SingleMasterChannelEndpointConfiguration")]
    endpoint_config: EndpointConfig,
}

#[derive(Debug, Deserialize)]
struct EndpointConfig {
    #[serde(rename = "Protocols")]
    protocols: Vec<String>,
    #[serde(rename = "Role")]
    role: String,
}

#[derive(Debug, Serialize)]
struct ResourceEndpoint {
    #[serde(rename = "Protocol")]
    protocol: String,
    #[serde(rename = "ResourceEndpoint")]
    endpoint: String,
}

#[derive(Debug, Serialize)]
struct GetSignalingChannelEndpointResponse {
    #[serde(rename = "ResourceEndpointList")]
    endpoints: Vec<ResourceEndpoint>,
}

#[derive(Debug, Deserialize)]
struct GetIceServerConfigRequest {
    #[serde(rename = "ChannelARN")]
    channel_arn: String,
    #[serde(rename = "ClientId")]
    client_id: String,
    #[serde(rename = "Service")]
    service: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct IceServer {
    #[serde(rename = "Password")]
    password: String,
    #[serde(rename = "Ttl")]
    ttl: u32,
    #[serde(rename = "Uris")]
    uris: Vec<String>,
    #[serde(rename = "Username")]
    username: String,
}

#[derive(Debug, Serialize)]
struct GetIceServerConfigResponse {
    #[serde(rename = "IceServerList")]
    ice_servers: Vec<IceServer>,
}

#[derive(Debug, Serialize, Deserialize)]
struct IncomingSignalingMessage {
    action: String,  // ICE_CANDIDATE, SDP_OFFER, SDP_ANSWER
    #[serde(rename = "RecipientClientId")]
    recipient_client_id: String,
    #[serde(rename = "MessagePayload")]
    message_payload: String,
    #[serde(rename = "IceServerList")]
    #[serde(skip_serializing_if = "Option::is_none")]
    ice_servers: Option<Vec<IceServer>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SignalingMessage {
    messagePayload: String,
    messageType: String,  // ICE_CANDIDATE, SDP_OFFER, SDP_ANSWER
    #[serde(skip_serializing_if = "Option::is_none")]
    senderClientId: Option<String>,
}

#[derive(Debug)]
struct ClientInfo {
    client_id: String,
    client_type: ClientType,
    sender: Option<futures::channel::mpsc::UnboundedSender<Message>>,
}

#[derive(Debug, PartialEq)]
enum ClientType {
    ProducerMaster,
    ConsumerViewer,
}

#[derive(Clone, Debug)]
struct ChannelState {
    channels: Arc<Mutex<HashMap<String, bool>>>,
    clients: Arc<Mutex<HashMap<String, ClientInfo>>>,  // 新增：存储客户端信息
}

#[derive(Debug)]
struct ServerError;

impl warp::reject::Reject for ServerError {}

#[derive(Debug)]
struct ChannelExists;

impl warp::reject::Reject for ChannelExists {}

#[derive(Debug)]
struct BodyDeserializeError;

impl warp::reject::Reject for BodyDeserializeError {}

#[tokio::main]
async fn main() {
    println!("🚀 Starting WebRTC signaling server on 127.0.0.1:18080");
    println!("💡 Debug mode activated");
    
    let state = ChannelState {
        channels: Arc::new(Mutex::new(HashMap::new())),
        clients: Arc::new(Mutex::new(HashMap::new())),
    };

    // 全局请求日志
    let log = warp::log::custom(|info| {
        println!(
            "[{}] {} {} ->->-> {}\n",
            chrono::Local::now().format("%T%.3f"),
            info.method(),
            info.path(),
            info.status()
        );
    });

    // WebSocket路由
    let ws_route = warp::path::end()
        .and(warp::ws())
        .and(warp::header::<String>("host"))  // 获取 host 头
        .and(with_state(state.clone()))
        .map(|ws: Ws, host: String, state: ChannelState| {
            println!("🔌 New WebSocket connection attempt");
            ws.on_upgrade(move |websocket| async move {
                println!("⭐ WebSocket connection upgraded");
                handle_websocket(websocket, host, state).await;
            })
        });

    // 修改log_request_body filter
    fn log_request_body() -> impl Filter<Extract = (), Error = Rejection> + Clone {
        warp::body::bytes()
            .map(|bytes: Bytes| {
                if !bytes.is_empty() {
                    match std::str::from_utf8(&bytes) {
                        Ok(body) => println!("📄 Raw request body: {}", body),
                        Err(_) => println!("📄 Raw request body (binary): {:?}", bytes),
                    }
                }
            })
            .untuple_one()
    }

    // 修改describe_channel路由
    let describe_channel = warp::path!("describeSignalingChannel")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(warp::body::json())  // 直接使用warp::body::json()
        .and_then(describe_channel_handler);

    // 修改全局日志路由
    let log_all_requests = warp::any()
        .and(warp::body::bytes())
        .map(|bytes: Bytes| {
            if !bytes.is_empty() {
                match std::str::from_utf8(&bytes) {
                    Ok(body) => println!("📄 Raw request body: {}", body),
                    Err(_) => println!("📄 Raw request body (binary): {:?}", bytes),
                }
            }
            warp::reply()
        });

    // 修改create_signaling_channel路由
    let create_signaling_channel = warp::path!("createSignalingChannel")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(warp::body::json())  // 直接使用warp::body::json()
        .and_then(create_signaling_channel_handler);

    let get_endpoint = warp::path!("getSignalingChannelEndpoint")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(warp::body::json())
        .and_then(get_signaling_channel_endpoint_handler);

    let get_ice_config = warp::path!("v1" / "get-ice-server-config")
        .and(warp::post())
        .and(with_state(state.clone()))
        .and(warp::body::json())
        .and_then(get_ice_server_config_handler);

    // 处理未匹配的请求
    // let not_found = warp::any()
    //     .map(|| {
    //         let msg = "❌ Route not found";
    //         warp::reply::with_status(msg, StatusCode::NOT_FOUND)
    //     });
    use warp::Reply;

    let not_found = warp::any()
        .and_then(|| async {
            Err::<Box<dyn Reply>, _>(warp::reject::not_found())
        });

    // 修改路由组合顺序
    let routes = warp::any()
        .and(
            ws_route
                .or(describe_channel)
                .or(create_signaling_channel)
                .or(get_endpoint)
                .or(get_ice_config)
                .or(not_found)
        )
        .with(log)
        .with(warp::cors()
            .allow_any_origin()
            .allow_headers(vec!["content-type"])
            .allow_methods(vec![Method::GET, Method::POST]))
        .recover(handle_rejection);

    warp::serve(routes).run(([172, 17, 0, 4], 18080)).await;
}

fn with_state(state: ChannelState) -> impl Filter<Extract = (ChannelState,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || state.clone())
}

async fn create_channel_handler(
    state: ChannelState,
    req: CreateChannelRequest,
) -> Result<impl Reply, Rejection> {
    println!("📥 Received create channel request for: {}", req.ChannelName);
    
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
    
    if channels.contains_key(&req.ChannelName) {
        println!("⚠️ Channel '{}' already exists", req.ChannelName);
        Ok(warp::reply::with_status(
            warp::reply::json(&CreateChannelResponse {
                message: format!("Channel '{}' already exists", req.ChannelName),
            }),
            warp::http::StatusCode::CONFLICT,
        ))
    } else {
        channels.insert(req.ChannelName.clone(), true);
        println!("✅ Channel '{}' created successfully", req.ChannelName);
        Ok(warp::reply::with_status(
            warp::reply::json(&CreateChannelResponse {
                message: format!("Channel '{}' created", req.ChannelName),
            }),
            warp::http::StatusCode::OK,
        ))
    }
}

// 修改错误处理函数
async fn handle_rejection(err: Rejection) -> Result<impl Reply, std::convert::Infallible> {
    let (code, message) = if err.is_not_found() {
        (StatusCode::NOT_FOUND, "Path not found")
    } else if let Some(_) = err.find::<BodyDeserializeError>() {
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

async fn handle_websocket(
    websocket: warp::ws::WebSocket,
    host: String,
    state: ChannelState
) {
    println!("🌐 WebSocket connection established");
    let (mut tx, mut rx) = websocket.split();
    
    // 修改获取 client_id 的方式
    let client_id = {
        if let Some(pos) = host.find("ClientId=") {
            let id = &host[pos + "ClientId=".len()..];
            (id.to_string(), ClientType::ConsumerViewer)
        } else {
            ("ProducerMaster".to_string(), ClientType::ProducerMaster)
        }
    };

    // 克隆 client_id.0 用于日志
    let client_id_str = client_id.0.clone();
    
    // 创建消息通道
    let (client_tx, mut client_rx) = futures::channel::mpsc::unbounded();
    
    // 存储客户端信息
    {
        let mut clients = state.clients.lock().unwrap();
        clients.insert(client_id.0.clone(), ClientInfo {
            client_id: client_id.0.clone(),
            client_type: client_id.1,
            sender: Some(client_tx),
        });
    }
    
    // 处理接收消息
    let receive_task = async move {
        while let Some(result) = rx.next().await {
            match result {
                Ok(msg) => {
                    if let Ok(text) = msg.to_str() {
                        println!("📩 Received message from {}: {}", client_id.0, text);
                        if let Ok(incoming_msg) = serde_json::from_str::<IncomingSignalingMessage>(text) {
                            // 转换消息格式
                            let signaling_msg = SignalingMessage {
                                messagePayload: incoming_msg.message_payload,
                                messageType: incoming_msg.action,
                                senderClientId: Some(client_id.0.clone()),  // 使用当前连接的 client_id
                            };
                            handle_signaling_message(&state, &client_id.0, signaling_msg).await;
                        }
                    }
                }
                Err(e) => {
                    eprintln!("❌ WebSocket error: {}", e);
                    break;
                }
            }
        }
        
        // 连接关闭时清理
        let mut clients = state.clients.lock().unwrap();
        clients.remove(&client_id.0);
    };
    
    // 处理发送消息
    let send_task = async move {
        while let Some(msg) = client_rx.next().await {
            if let Err(e) = tx.send(msg).await {
                eprintln!("❌ Failed to send message: {}", e);
                break;
            }
        }
    };
    
    // 同时运行接收和发送任务
    tokio::select! {
        _ = receive_task => (),
        _ = send_task => (),
    }
    
    println!("🔴 WebSocket connection closed: {}", client_id_str);
}

async fn handle_signaling_message(state: &ChannelState, sender_id: &str, msg: SignalingMessage) {
    let clients = state.clients.lock().unwrap();
    
    // 根据消息类型和发送者类型决定转发目标
    let target_type = match clients.get(sender_id).map(|c| &c.client_type) {
        Some(ClientType::ProducerMaster) => ClientType::ConsumerViewer,
        Some(ClientType::ConsumerViewer) => ClientType::ProducerMaster,
        None => return,
    };
    
    // 查找目标客户端并转发消息
    for client in clients.values() {
        if client.client_type == target_type {
            if let Some(sender) = &client.sender {
                if let Ok(json) = serde_json::to_string(&msg) {
                    println!("📤 Forwarding message to client: {}", client.client_id);
                    let _ = sender.unbounded_send(Message::text(json));
                }
            }
        }
    }
}

// 新增handler：描述信令频道
async fn describe_channel_handler(
    state: ChannelState,
    req: DescribeSignalingChannelRequest,
) -> Result<impl Reply, Rejection> {
    let channels = state.channels.lock().map_err(|_| warp::reject::custom(ServerError))?;
    
    if channels.contains_key(&req.channel_name) {
        let response = ChannelInfo {
            channel_arn: format!("arn:aws:kinesisvideo:us-east-1:834999641488:channel/{}/1741078461103", req.channel_name),
            channel_name: req.channel_name.clone(),
            channel_status: "ACTIVE".to_string(),
            channel_type: "SINGLE_MASTER".to_string(),
            creation_time: 1.741078461103E9,
            single_master_config: SingleMasterConfig {
                message_ttl: 60,
            },
            version: "rL6SuXWFbbyYxh8B0kcN".to_string(),
        };
        Ok(warp::reply::json(&response))
    } else {
        Err(warp::reject::not_found())
    }
}

// 新增handler：创建信令频道
async fn create_signaling_channel_handler(
    state: ChannelState,
    req: CreateSignalingChannelRequest,
) -> Result<impl Reply, Rejection> {
    println!("📥 Received create signaling channel request for: {}", req.channel_name);
    println!("📄 Request body: {:?}", req);

    let mut channels = state.channels.lock().map_err(|_| warp::reject::custom(ServerError))?;
    
    if channels.contains_key(&req.channel_name) {
        return Err(warp::reject::custom(ChannelExists));
    }
    
    channels.insert(req.channel_name.clone(), true);
    
    let response = CreateSignalingChannelResponse {
        channel_arn: format!("arn:aws:kinesisvideo:us-east-1:834999641488:channel/{}/1741078461103", req.channel_name),
    };
    
    Ok(warp::reply::with_status(
        warp::reply::json(&response),
        StatusCode::OK,
    ))
}

async fn get_signaling_channel_endpoint_handler(
    state: ChannelState,
    req: GetSignalingChannelEndpointRequest,
) -> Result<impl Reply, Rejection> {
    let response = GetSignalingChannelEndpointResponse {
        endpoints: vec![
            ResourceEndpoint {
                protocol: "HTTPS".to_string(),
                endpoint: "http://118.89.125.49".to_string(),
            },
            ResourceEndpoint {
                protocol: "WSS".to_string(),
                endpoint: "ws://118.89.125.49".to_string(),
            },
        ],
    };
    
    Ok(warp::reply::json(&response))
}

async fn get_ice_server_config_handler(
    state: ChannelState,
    req: GetIceServerConfigRequest,
) -> Result<impl Reply, Rejection> {
    let response = GetIceServerConfigResponse {
        ice_servers: vec![
            IceServer {
                password: "bWV0YXJ0Yw==".to_string(),
                ttl: 300,
                uris: vec![
                    "turn:118.89.125.49:3478?transport=udp".to_string(),
                    "turns:118.89.125.49:3478?transport=udp".to_string(),
                    "turns:118.89.125.49:3478?transport=tcp".to_string(),
                ],
                username: "bWV0YXJ0Yw==".to_string(),
            },
        ],
    };
    
    Ok(warp::reply::json(&response))
}