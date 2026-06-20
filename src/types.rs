use serde::{Deserialize, Serialize};

pub struct Node {
    id: u64,
    current_term: u64,
    role: Role
}

pub enum Role {
    Leader,
    Follower,
    Candidate
}


#[derive(Serialize, Deserialize)]
pub enum Rpc {
    Hearbeat {
        term: u64,
        leader_id: u64
    },
    RequestVote {
        term: u64,
        candidate_id: u64
    },
    VoteResponse {
        term: u64,
        granted: bool
    }
}