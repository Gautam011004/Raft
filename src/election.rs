use std::{sync::Arc, time::Duration};
use tokio::{ sync::Mutex, time::sleep};

use crate::{connection::send_msg, types::{ElectionCount, Peer, Role::{self, Candidate}, Rpc, ThisNode}};

pub async fn election(me: Arc<Mutex<ThisNode>>, election_vote_count: Arc<Mutex<ElectionCount>>) {
    println!("Starting election");
    let mut me_guard = me.lock().await;
    me_guard.current_term += 1;
    me_guard.role = Candidate;

    let vote = Rpc::RequestVote {
        term: me_guard.current_term,
        candidate_id: me_guard.id,
    };

    let my_id = me_guard.id;
    for mut i in me_guard.peers.iter_mut() {
        if i.id == my_id|| i.conn.is_none() {
            continue;
        }
        send_request(&mut i, &vote).await;
        
        sleep(Duration::from_secs(2)).await;

        let election_guard = election_vote_count.lock().await;

        println!("{}", election_guard.votes);
        if election_guard.votes >= 2 {
            announce_leadership(&mut me_guard.peers, my_id).await;
            break;
        }
    }
    me_guard.role = Role::Leader;
}

pub async fn send_request(mut peer: &mut Peer, vote: &Rpc) {
    let msg = serde_json::to_vec(vote).unwrap();
    send_msg(msg, &mut peer ).await;
}

pub async fn announce_leadership(peers: &mut Vec<Peer>, id: u64) {
    let msg = serde_json::to_vec(&Rpc::LeaderAnnounce { leader_id: id }).unwrap();
    for i in peers.iter_mut() {
        if i.id == id || i.conn.is_none() {
            continue;
        };
        send_msg(msg.clone(), i).await;
    }
}