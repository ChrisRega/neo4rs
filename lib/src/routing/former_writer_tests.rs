// Copyright (c) 2026 Christopher "VdoP" Regali
use crate::{ConfigBuilder, Graph, query};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

fn pack(value: &Value, bytes: &mut Vec<u8>) {
    match value {
        Value::String(value) => {
            if value.len() < 16 {
                bytes.push(0x80 + value.len() as u8);
            } else {
                bytes.extend([0xd0, value.len() as u8]);
            }
            bytes.extend(value.as_bytes());
        }
        Value::Number(value) => {
            bytes.push(0xc9);
            bytes.extend((value.as_i64().unwrap() as i16).to_be_bytes());
        }
        Value::Array(values) => {
            bytes.push(0x90 + values.len() as u8);
            for value in values {
                pack(value, bytes);
            }
        }
        Value::Object(values) => {
            bytes.push(0xa0 + values.len() as u8);
            for (key, value) in values {
                pack(&json!(key), bytes);
                pack(value, bytes);
            }
        }
        _ => panic!("unsupported test value"),
    }
}

async fn message(socket: &mut TcpStream) -> Option<Vec<u8>> {
    let mut body = Vec::new();
    loop {
        let length = socket.read_u16().await.ok()?;
        if length == 0 {
            return Some(body);
        }
        let offset = body.len();
        body.resize(offset + usize::from(length), 0);
        socket.read_exact(&mut body[offset..]).await.ok()?;
    }
}

async fn success(socket: &mut TcpStream, value: Value) -> std::io::Result<()> {
    reply(socket, 0x70, value).await
}

async fn reply(socket: &mut TcpStream, opcode: u8, value: Value) -> std::io::Result<()> {
    let mut bytes = vec![0xb1, opcode];
    pack(&value, &mut bytes);
    socket.write_u16(bytes.len() as u16).await?;
    socket.write_all(&bytes).await?;
    socket.write_u16(0).await
}

async fn former_writer_scenario(code: &'static str, execute: bool, retry: bool) {
    let old_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_address = old_listener.local_addr().unwrap().to_string();
    let new_address = new_listener.local_addr().unwrap().to_string();
    let switched = Arc::new(AtomicBool::new(false));
    let routes = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let mut servers = tokio::task::JoinSet::new();
    for (listener, former_writer) in [(old_listener, true), (new_listener, false)] {
        let switched = switched.clone();
        let routes = routes.clone();
        let rejected = rejected.clone();
        let accepted = accepted.clone();
        let old_address = old_address.clone();
        let new_address = new_address.clone();
        servers.spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let switched = switched.clone();
                let routes = routes.clone();
                let rejected = rejected.clone();
                let accepted = accepted.clone();
                let old_address = old_address.clone();
                let new_address = new_address.clone();
                connections.spawn(async move {
                    let mut handshake = [0; 20];
                    if socket.read_exact(&mut handshake).await.is_err() {
                        return;
                    }
                    socket.write_all(&[0, 0, 4, 4]).await.unwrap();
                    while let Some(body) = message(&mut socket).await {
                        let metadata = match body[1] {
                            0x01 => json!({"server":"Neo4j/4.4", "connection_id":"test"}),
                            0x66 => {
                                routes.fetch_add(1, Ordering::SeqCst);
                                let writer = if switched.load(Ordering::SeqCst) {
                                    &new_address
                                } else {
                                    &old_address
                                };
                                json!({"rt":{"ttl":300,"db":"default","servers":[
                                    {"role":"ROUTE","addresses":[old_address]},
                                    {"role":"READ","addresses":[old_address]},
                                    {"role":"WRITE","addresses":[writer]}]}})
                            }
                            0x10 if former_writer && switched.load(Ordering::SeqCst) => {
                                rejected.fetch_add(1, Ordering::SeqCst);
                                if reply(
                                    &mut socket,
                                    0x7f,
                                    json!({
                                    "code":code,
                                        "message":"leadership changed"
                                    }),
                                )
                                .await
                                .is_err()
                                {
                                    return;
                                }
                                continue;
                            }
                            0x10 => {
                                accepted.fetch_add(1, Ordering::SeqCst);
                                json!({"fields":[]})
                            }
                            0x2f | 0x3f => json!({"type":"w"}),
                            0x0f => json!({}),
                            0x02 => return,
                            opcode => panic!("unexpected Bolt opcode {opcode}"),
                        };
                        if success(&mut socket, metadata).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
    }
    let config = ConfigBuilder::default()
        .uri(format!("neo4j://{old_address}"))
        .user("test")
        .password("test")
        .db("default")
        .build()
        .unwrap();
    let graph = Graph::connect(config).unwrap();
    graph.run(query("RETURN 1 AS one")).await.unwrap();
    switched.store(true, Ordering::SeqCst);
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        if execute {
            graph
                .execute(query("RETURN 1 AS one"))
                .await?
                .finish()
                .await
        } else {
            graph.run(query("RETURN 1 AS one")).await
        }
    })
    .await;
    servers.shutdown().await;
    let result = result.expect("cached former writer must not survive a routing rejection");
    if retry {
        result.unwrap();
    } else {
        assert!(matches!(result, Err(crate::Error::Neo4j(error)) if error.code() == code));
    }
    assert_eq!(routes.load(Ordering::SeqCst), if retry { 2 } else { 1 });
    assert_eq!(rejected.load(Ordering::SeqCst), 1);
    assert_eq!(accepted.load(Ordering::SeqCst), if retry { 2 } else { 1 });
}

#[tokio::test]
async fn former_writer_rejection_refreshes_before_retry_without_waiting_for_ttl() {
    former_writer_scenario("Neo.ClientError.Cluster.NotALeader", false, true).await;
}

#[tokio::test]
async fn execute_refreshes_former_writer_before_retry() {
    former_writer_scenario("Neo.ClientError.Cluster.NotALeader", true, true).await;
}

#[tokio::test]
async fn read_only_rejection_refreshes_former_writer_before_retry() {
    former_writer_scenario(
        "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase",
        false,
        true,
    )
    .await;
}

#[tokio::test]
async fn invalid_query_does_not_refresh_or_retry() {
    former_writer_scenario("Neo.ClientError.Statement.SyntaxError", false, false).await;
}

#[tokio::test]
async fn route_provider_failure_retains_the_original_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut handshake = [0; 20];
        socket.read_exact(&mut handshake).await.unwrap();
        socket.write_all(&[0, 0, 4, 4]).await.unwrap();
        while let Some(body) = message(&mut socket).await {
            match body[1] {
                0x01 => success(
                    &mut socket,
                    json!({"server":"Neo4j/4.4", "connection_id":"test"}),
                )
                .await
                .unwrap(),
                0x66 => reply(
                    &mut socket,
                    0x7f,
                    json!({"code":"Neo.ClientError.Security.Forbidden", "message":"route denied"}),
                )
                .await
                .unwrap(),
                0x0f => success(&mut socket, json!({})).await.unwrap(),
                0x02 => return,
                opcode => panic!("unexpected opcode {opcode}"),
            }
        }
    });
    let config = ConfigBuilder::default()
        .uri(format!("neo4j://{address}"))
        .user("test")
        .password("test")
        .db("default")
        .build()
        .unwrap();
    let graph = Graph::connect(config).unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        graph.run(query("RETURN 1")),
    )
    .await
    .unwrap();
    server.abort();
    let _ = server.await;
    assert!(
        matches!(result, Err(crate::Error::RoutingTableError((ref code, ref message))) if code == "Neo.ClientError.Security.Forbidden" && message == "route denied"),
        "{result:?}"
    );
}
