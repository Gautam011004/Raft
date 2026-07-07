use std::{collections::HashMap, sync::Arc, time::Duration};

use indexmap::IndexMap;
use rand::RngExt;
use tokio::{
    net::TcpListener,
    sync::Mutex,
    time::{Instant, sleep},
};

use crate::{
    connection::{connect_to_peers, handle_connection, retry_conn, send_msg},
    election::election,
    types::{
        ElectionCount, Entry, EntryCount, Logs, Peer, PermanentData,
        Role::{self, Follower},
        Rpc, TempData, ThisNode,
    },
};

pub mod connection;
pub mod distributed;
pub mod election;
pub mod types;

#[tokio::main]
async fn main() {
    let data = Arc::new(Mutex::new(PermanentData {
        commands: HashMap::new(),
    }));
    let temp_data = Arc::new(Mutex::new(TempData {
        commands: HashMap::new(),
    }));
    let logs = Arc::new(Mutex::new(Logs {
        logs: IndexMap::new(),
    }));

    let entry_vote_count = Arc::new(Mutex::new(EntryCount { term: 0, votes: 0 }));
    let election_vote_count = Arc::new(Mutex::new(ElectionCount { term: 0, votes: 0 }));

    let heartbeat = Arc::new(Mutex::new(Instant::now()));
    let peers = vec![
        Peer {
            id: 0,
            addr: "127.0.0.1:7000".into(),
            conn: None,
        },
        Peer {
            id: 1,
            addr: "127.0.0.1:7001".into(),
            conn: None,
        },
        Peer {
            id: 2,
            addr: "127.0.0.1:7002".into(),
            conn: None,
        },
    ];

    let me = Arc::new(Mutex::new(ThisNode {
        current_term: 0,
        id: 0,
        role: Follower,
        peers: peers,
        last_heartbeat: Instant::now(),
        voted_for: Some(3),
        current_leader: None,
    }));

    let node = me.clone();

    let listener = TcpListener::bind("127.0.0.1:7000").await.unwrap();

    tokio::spawn(handle_connection(
        listener,
        me.clone(),
        heartbeat.clone(),
        data.clone(),
        temp_data.clone(),
        entry_vote_count.clone(),
        election_vote_count.clone(),
        logs.clone(),
    ));

    let connector = tokio::spawn(connect_to_peers(
        me.clone(),
        heartbeat.clone(),
        data.clone(),
        temp_data.clone(),
        entry_vote_count.clone(),
        election_vote_count.clone(),
        logs.clone(),
    ));

    connector.await.unwrap();

    println!("Finished Setup");

    let watchdog = tokio::spawn(workdogfn(
        heartbeat.clone(),
        me.clone(),
        election_vote_count.clone(),
    ));

    let heartbeat_temp = temp_data.clone();
    let heartbeat_entry_vote = entry_vote_count.clone();
    let heartbeat_log = logs.clone();

    let heartbeat_task = tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(5)).await;
            consesus(
                node.clone(),
                heartbeat_temp.clone(),
                heartbeat_entry_vote.clone(),
                heartbeat_log.clone(),
            )
            .await;
        }
    });

    let retry_node = me.clone();

    tokio::spawn(async move {
        loop {
            retry_conn(
                retry_node.clone(),
                heartbeat.clone(),
                data.clone(),
                temp_data.clone(),
                entry_vote_count.clone(),
                election_vote_count.clone(),
                logs.clone(),
            )
            .await;
            sleep(Duration::from_secs(2)).await;
        }
    });

    let _ = tokio::join!(watchdog, heartbeat_task);
}

pub async fn consesus(
    me: Arc<Mutex<ThisNode>>,
    temp_data: Arc<Mutex<TempData>>,
    entry_vote_count: Arc<Mutex<EntryCount>>,
    logs_guard: Arc<Mutex<Logs>>,
) {
    let mut node = me.lock().await;
    if node.role == Role::Leader {
        let mut temp = temp_data.lock().await;
        let mut entries: Vec<Entry> = Vec::new();
        for i in temp.commands.drain() {
            entries.push(Entry {
                term: i.0,
                command: i.1,
            });
        }
        let leader_id = node.id.clone();
        let msg = Rpc::Hearbeat {
            term: node.current_term,
            leader_id: leader_id,
            entries: entries.clone(),
        };
        let bytes = serde_json::to_vec(&msg).unwrap();
        loop {
            for i in node.peers.iter_mut() {
                if i.id == leader_id || i.conn.is_none() {
                    continue;
                }
                println!("Writin to {}", i.addr);
                send_msg(bytes.clone(), i).await;
            }

            if entries.len() == 0 {
                sleep(Duration::from_secs(2)).await;
                continue;
            }

            sleep(Duration::from_secs(2)).await;

            let mut votes = entry_vote_count.lock().await;

            if votes.votes >= 2 {
                votes.votes = 0;

                let mut msg = serde_json::to_vec(&Rpc::AppendEntries {
                    term: votes.term,
                    append: true,
                })
                .unwrap();
                msg.push(b'\n');

                for i in node.peers.iter_mut() {
                    if i.id == leader_id || i.conn.is_none() {
                        continue;
                    }
                    println!("Writin to {}", i.addr);
                    send_msg(msg.clone(), i).await;
                }

                let mut logs = logs_guard.lock().await;
                let last_index = logs.logs.last().unwrap().0.clone();
                logs.logs.insert(last_index + 1, votes.term);
            };
        }
    }
}

async fn workdogfn(
    heartbeat_guard: Arc<Mutex<Instant>>,
    me: Arc<Mutex<ThisNode>>,
    election_vote_count: Arc<Mutex<ElectionCount>>,
) {
    let mut beat: Instant;
    let mut x;
    loop {
        sleep(Duration::from_secs(2)).await;
        {
            let heartbeat = heartbeat_guard.lock().await;
            beat = *heartbeat;
        }
        if Instant::now().duration_since(beat) > Duration::from_secs(5) {
            println!("Leader died");
            {
                let mut rng = rand::rng();
                x = rng.random_range(1..5);
            }
            sleep(Duration::from_secs(1)).await;
            {
                let heartbeat = heartbeat_guard.lock().await;
                beat = *heartbeat;
            }
            if Instant::now().duration_since(beat) < Duration::from_secs(5) {
                continue;
            }
            election(me, election_vote_count).await;
            break;
        }
    }
}
