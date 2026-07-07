use std::collections::HashMap;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use tokio::{net::{TcpStream, tcp::{OwnedReadHalf, OwnedWriteHalf}}, time::Instant};

pub struct Logs {
    pub logs: IndexMap<u64, u64>
}

pub struct EntryCount {
    pub term: u64,
    pub votes: u64
}

pub struct ElectionCount {
    pub term: u64,
    pub votes: u64
}

pub struct TempData {
    pub commands: HashMap<u64, String>
}
pub struct PermanentData {
    pub commands: HashMap<u64, String>
}

pub struct Peer {
    pub id: u64,
    pub addr: String,
    pub conn: Option<OwnedWriteHalf>
}
pub struct Node {
    pub id: u64,
    pub peers: Vec<Peer>
}

#[derive(PartialEq)]
pub enum Role {
    Leader,
    Follower,
    Candidate
}



pub struct ThisNode {
    pub id: u64,
    pub role: Role,
    pub current_term: u64,
    pub peers: Vec<Peer>,
    pub last_heartbeat: Instant,
    pub voted_for: Option<u64>,
    pub current_leader: Option<u64>
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Entry {
    pub term: u64,
    pub command: String
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum Rpc {
    Hearbeat {
        term: u64,
        leader_id: u64,
        entries: Vec<Entry>
    },
    HearbeatResponse {
        term: u64,
        recieved: bool
    },
    RequestVote {
        term: u64,
        candidate_id: u64
    },
    VoteResponse {
        term: u64,
        granted: bool
    },
    LeaderAnnounce {
        leader_id: u64 
    },
    AppendEntries {
        term: u64,
        append: bool
    },
    SendEntry {
        entries: Vec<Entry>
    }
}