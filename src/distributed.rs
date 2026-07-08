use std::{sync::Arc};

use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt}, net::{tcp::OwnedReadHalf}, sync::Mutex, time::Instant,
};

use crate::types::{ ElectionCount, EntryCount, Logs, PermanentData, Rpc, TempData, ThisNode};

pub async fn request_reader(
    mut conn: OwnedReadHalf,
    me: Arc<Mutex<ThisNode>>,
    heartbeat_guard: Arc<Mutex<Instant>>,
    data: Arc<Mutex<PermanentData>>,
    temp_data: Arc<Mutex<TempData>>,
    entry_vote_count: Arc<Mutex<EntryCount>>,
    election_vote_count: Arc<Mutex<ElectionCount>>,
    logs_guard: Arc<Mutex<Logs>>
) {
    let mut buf = BytesMut::new();
    loop {
        if let Some(s) = buf.iter().position(|x| *x == b'\n') {
            message_processor(
                &mut buf,
                s,
                heartbeat_guard.clone(),
                me.clone(),
                data.clone(),
                temp_data.clone(),
                entry_vote_count.clone(),
                election_vote_count.clone(),
                logs_guard.clone()
            )
            .await;
        }

        let n = conn.read_buf(&mut buf).await.unwrap();

        if n == 0 {
            println!("Broke");
            break;
        }

        if let Some(s) = buf.iter().position(|x| *x == b'\n') {
            message_processor(
                &mut buf,
                s,
                heartbeat_guard.clone(),
                me.clone(),
                data.clone(),
                temp_data.clone(),
                entry_vote_count.clone(),
                election_vote_count.clone(),
                logs_guard.clone()
            )
            .await;
        }
    }
}

pub async fn message_processor(
    buf: &mut BytesMut,
    pos: usize,
    heartbeat_guard: Arc<Mutex<Instant>>,
    me: Arc<Mutex<ThisNode>>,
    data: Arc<Mutex<PermanentData>>,
    temp_data: Arc<Mutex<TempData>>,
    entry_vote_count: Arc<Mutex<EntryCount>>,
    election_vote_count: Arc<Mutex<ElectionCount>>,
    logs_guard: Arc<Mutex<Logs>>
) {
    let bytes = buf.split_to(pos + 1);
    println!("{}", String::from_utf8(bytes.to_vec()).unwrap());
    let msg: Rpc = serde_json::from_slice(&bytes).unwrap();
    match msg {
        Rpc::RequestVote { term, candidate_id } => {
            let mut node = me.lock().await;
            let conn = node.peers.get_mut(candidate_id as usize).unwrap().conn.as_mut().unwrap();
            let mut vote = serde_json::to_vec(&Rpc::VoteResponse {
                term,
                granted: true,
            })
            .unwrap();
            vote.push(b'\n');
            conn.write_all(&vote).await.unwrap();
        }
        Rpc::VoteResponse { term, granted } => {
            if granted == true {
                let mut guard = election_vote_count.lock().await;
                guard.votes += 1
            }
        }
        Rpc::Hearbeat {
            term,
            leader_id,
            entries,
        } => {
            let mut heartbeat = heartbeat_guard.lock().await;
            let mut node = me.lock().await;
            let conn = node.peers.get_mut(leader_id as usize).unwrap().conn.as_mut().unwrap();
            *heartbeat = Instant::now();
            if entries.len() > 0 {
                let mut data_guard = temp_data.lock().await;
                for i in entries.iter() {
                    data_guard.commands.insert(term, i.command.clone());
                }
            };
            let mut msg = serde_json::to_vec(&Rpc::HearbeatResponse {term: term,  recieved: true }).unwrap();
            msg.push(b'\n');
            let _ = conn.write_all(&msg).await;
        }
        Rpc::HearbeatResponse { term, recieved } => {
            let mut votes = entry_vote_count.lock().await;
            if recieved == true {
                votes.votes += 1
            } 
        }
        Rpc::LeaderAnnounce { leader_id } => {
            let mut node = me.lock().await;
            node.current_leader = Some(leader_id);
        }
        Rpc::SendEntry { entries } => {
            if entries.len() > 0 {
                let mut data = temp_data.lock().await;
                println!("Got lock");
                for i in entries.iter() {
                    data.commands.insert(i.term, i.command.clone());
                }
            }
        }
        Rpc::AppendEntries { term, append } => {
            if append == true {
                let mut perm_data = data.lock().await;
                let mut temp_data = temp_data.lock().await;
                for i in temp_data.commands.drain() {
                    perm_data.commands.insert(i.0, i.1);
                }
                let mut logs = logs_guard.lock().await;
                let last_index = match logs.logs.last() {
                    Some(index) => {
                        index.0.clone()
                    },
                    None => {
                        0
                    }
                };
                logs.logs.insert(last_index +  1, term);
            }
        }
        _ => {}
    }
}