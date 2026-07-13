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
use tokio::sync::mpsc;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use rustls::{ServerConfig, Certificate, PrivateKey};
use rustls_pemfile::{certs, pkcs8_private_keys};
use std::fs::File;
use std::io::BufReader;
use tokio_stream::wrappers::TcpListenerStream;
use futures::TryStreamExt;

// 在文件顶部添加颜色常量
const COLOR_SEND: &str = "\x1b[32m";    // 绿色表示发送的消息
const COLOR_FORWARD: &str = "\x1b[33m"; // 黄色表示转发的消息
const COLOR_RESET: &str = "\x1b[0m";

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
    #[serde(alias = "senderClientId", alias = "SenderClientId")]
    sender_client_id: Option<String>,
    #[serde(alias = "recipientClientId", alias = "RecipientClientId")]
    recipient_client_id: Option<String>,
    #[serde(alias = "messagePayload", alias = "MessagePayload")]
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
    sender: Option<mpsc::UnboundedSender<Message>>,
}

#[derive(Debug, PartialEq, Clone)]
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

// 新增函数：加载TLS配置
async fn load_tls_config() -> Result<ServerConfig, Box<dyn std::error::Error>> {
    let cert_file = File::open("cert.pem")?;
    let key_file = File::open("key.pem")?;
    
    // 直接使用?操作符获取证书链
    let cert_chain = certs(&mut BufReader::new(cert_file))?
        .into_iter()
        .map(Certificate)
        .collect::<Vec<_>>();

    // 直接使用?操作符获取私钥
    let mut keys = pkcs8_private_keys(&mut BufReader::new(key_file))?;
    let key = PrivateKey(keys.remove(0));

    let config = ServerConfig::builder()
        .with_safe_defaults()
        .with_no_client_auth()
        .with_single_cert(cert_chain, key)?;

    Ok(config)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("🚀 Starting WebRTC signaling server on 127.0.0.1:18080");
    println!("💡 Debug mode activated");
    
    let state = ChannelState {
        channels: Arc::new(Mutex::new(HashMap::new())),
        clients: Arc::new(Mutex::new(HashMap::new())),
    };

    // 全局请求日志
    let log = warp::log::custom(|info| {
        // println!(
        //     "[{}] {} {} -> {}\nHeaders: {:#?}",  // 修改为 {:#?} 美化打印
        //     chrono::Local::now().format("%T%.3f"),
        //     info.method(),
        //     info.path(),
        //     info.status(),
        //     info.request_headers() // 现在会漂亮地打印所有头信息
        // );
        println!(
            "[{}] {} {} -> {}\n",  // 修改为 {:#?} 美化打印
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

    // // 修改describe_channel路由
    // let describe_channel = warp::path!("describeSignalingChannel")
    //     .and(warp::post())
    //     .and(with_state(state.clone()))
    //     .and(warp::body::json())  // 直接使用warp::body::json()
    //     .and_then(describe_channel_handler);

    let describe_channel = warp::path!("describeSignalingChannel")
    .and(warp::post())
    .and(with_state(state.clone()))  // 1. 状态参数在前
    .and(warp::body::bytes())       // 2. 请求体在后
    .and_then(|state: ChannelState, body: Bytes| async move {  // 参数顺序必须匹配
        // 打印请求体
        println!("📦 请求体内容: {}", String::from_utf8_lossy(&body));
        
        // 处理请求
        match serde_json::from_slice::<DescribeSignalingChannelRequest>(&body) {
            Ok(req) => describe_channel_handler(state, req).await,
            Err(e) => {
                eprintln!("❌ Failed to parse request body: {}", e);
                Err(warp::reject::custom(BodyDeserializeError))
            }
        }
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

    // 加载TLS配置
    let tls_config = load_tls_config().await?;
    
    // 创建HTTP和HTTPS监听器
    let tls_acceptor = TlsAcceptor::from(Arc::new(tls_config));

    // 克隆路由
    let http_routes = routes.clone();
    let https_routes = routes;

    // 启动HTTP服务器
    tokio::spawn(async move {
        let listener = TcpListener::bind("172.17.0.4:18080").await.unwrap();
        warp::serve(http_routes)
            .run_incoming(TcpListenerStream::new(listener))
            .await;
    });

    // 修改HTTPS服务器启动代码
    tokio::spawn(async move {
        let bind_result = TcpListener::bind("172.17.0.4:18443").await;
        let listener = match bind_result {
            Ok(l) => {
                println!("🔒 HTTPS server bound to 18443");
                l
            }
            Err(e) => {
                eprintln!("🔥 Failed to bind HTTPS server: {}", e);
                return;
            }
        };

        let tls_acceptor = Arc::new(tls_acceptor);
        
        // 创建可持续处理的连接流
        let incoming = TcpListenerStream::new(listener)
            .inspect_ok(|_| println!("🔑 New TCP connection"))
            .map_ok(move |stream| {
                let acceptor = Arc::clone(&tls_acceptor);
                async move {
                    acceptor.accept(stream).await
                        .map_err(|e| {
                            eprintln!("🔐 TLS handshake failed: {}", e);
                            e
                        })
                }
            })
            .try_filter_map(|fut| async {
                match fut.await {
                    Ok(stream) => {
                        println!("🔓 TLS connection established");
                        Ok(Some(stream))
                    },
                    Err(e) => {
                        // 记录错误但继续处理后续连接
                        eprintln!("⚠️  Connection error: {}", e);
                        Ok(None)
                    }
                }
            });

        // 运行服务（自动持续处理新连接）
        warp::serve(https_routes)
            .run_incoming(incoming)
            .await;
        
        eprintln!("💥 HTTPS server stopped unexpectedly");
    });

    println!("🚀 Server running on http://0.0.0.0:18080 and https://0.0.0.0:18443");
    futures::future::pending().await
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
    state: ChannelState,
) {
    println!("🌐 WebSocket connection established");
    let (mut tx, mut rx) = websocket.split();

    // 获取 client_id
    let client_id = {
        if let Some(pos) = host.find("ClientId=") {
            let id = &host[pos + "ClientId=".len()..];
            (id.to_string(), ClientType::ConsumerViewer)
        } else {
            ("ProducerMaster".to_string(), ClientType::ProducerMaster)
        }
    };

    // 克隆 client_id 用于连接关闭时的日志
    let client_id_for_close = client_id.0.clone();

    // 创建消息通道
    let (client_tx, mut client_rx) = mpsc::unbounded_channel();

    // 存储客户端信息
    {
        let mut clients = state.clients.lock().unwrap();
        clients.insert(
            client_id.0.clone(),
            ClientInfo {
                client_id: client_id.0.clone(),
                client_type: client_id.1,
                sender: Some(client_tx),
            },
        );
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
                                messagePayload: incoming_msg.message_payload.clone(),
                                messageType: incoming_msg.action.clone(),
                                senderClientId: Some(client_id.0.clone()),
                            };

                            // 添加彩色打印
                            println!(
                                "{}🟢 Converted message from {}: {}{}",
                                COLOR_SEND,
                                client_id.0,
                                serde_json::to_string_pretty(&signaling_msg).unwrap(),
                                COLOR_RESET
                            );

                            // 处理消息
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
        if let Some(client) = clients.remove(&client_id.0) {
            if let Some(sender) = client.sender {
                // 发送关闭帧
                let _ = sender.send(Message::close());
            }
        }
    };

    // 处理发送消息
    let send_task = async move {
        while let Some(msg) = client_rx.recv().await {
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

    println!("🔴 WebSocket connection closed: {}", client_id_for_close);
}

async fn handle_signaling_message(state: &ChannelState, sender_id: &str, msg: SignalingMessage) {
    // 获取发送者客户端类型
    let sender_type = {
        let clients = state.clients.lock().unwrap();
        clients.get(sender_id)
            .map(|c| c.client_type.clone())
            .unwrap_or(ClientType::ProducerMaster)
    };

    // 获取目标客户端列表的快照（排除发送者自己）
    let target_clients = {
        let clients = state.clients.lock().unwrap();
        clients
            .iter()
            .filter_map(|(client_id, client)| {
                // 只转发给不同类型的客户端且不是自己
                if client.client_type != sender_type && client_id != sender_id {
                    client.sender.as_ref().map(|sender| (client_id.clone(), sender.clone()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    };

    // 转发消息（创建消息的克隆以避免重复使用）
    for (client_id, sender) in target_clients {
        let msg_clone = SignalingMessage {
            messagePayload: msg.messagePayload.clone(),
            messageType: msg.messageType.clone(),
            senderClientId: msg.senderClientId.clone(),
        };
        
        // 添加转发消息的彩色打印
        if let Ok(json) = serde_json::to_string(&msg_clone) {
            println!(
                "{}🟡 Forwarding to {}: {}{}",
                COLOR_FORWARD,
                client_id,
                json,
                COLOR_RESET
            );
            
            if let Err(e) = sender.send(Message::text(json)) {
                eprintln!("❌ Failed to send message to {}: {}", client_id, e);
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
    _state: ChannelState,
    _req: GetSignalingChannelEndpointRequest,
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
    _state: ChannelState,
    _req: GetIceServerConfigRequest,
) -> Result<impl Reply, Rejection> {
    let response = GetIceServerConfigResponse {
        ice_servers: vec![
            IceServer {
                password: "metartc".to_string(),//bWV0YXJ0Yw==
                ttl: 300,
                uris: vec![
                    "turn:118.89.125.49:3478?transport=udp".to_string(),
                    "turns:118.89.125.49:3478?transport=udp".to_string(),
                    "turns:118.89.125.49:3478?transport=tcp".to_string(),
                ],
                username: "metartc".to_string(),//bWV0YXJ0Yw==
            },
        ],
    };
    
    Ok(warp::reply::json(&response))
}