use std::{thread, time::Duration};

use tokio::{io::AsyncWriteExt, net::{TcpListener, TcpStream}, time::sleep_until};

use crate::types::Rpc;

pub mod types;



#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    loop {
        let (socket , _) = listener.accept().await.unwrap();
        tokio::spawn(heartbeat(socket));
    }

}

async fn heartbeat(mut socket: TcpStream) {
    loop {
        thread::sleep(Duration::from_secs(1));
        let msg = Rpc::Hearbeat { term: 1, leader_id: 1 };
        let mut send_bytes = serde_json::to_vec(&msg).unwrap();
        send_bytes.push(b'\n');
        let _ = socket.write_all(&send_bytes).await;
    }
}
