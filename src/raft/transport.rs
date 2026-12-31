//! Raft RPCs between nodes over TCP (#1625).
//!
//! Each message is a frame: a 4-byte big-endian length, then that many bytes
//! of JSON. A client keeps one connection per peer and sends one request at a
//! time on it, reading the reply before the next -- openraft already runs one
//! replication stream per follower, so there is nothing to multiplex. A
//! connection that fails is dropped and redialled on the next call, and the
//! failure goes back to openraft as `Unreachable`, which makes it back off
//! instead of retrying hot.
//!
//! The listener answers every connection on its own task and hands each
//! request to the local [`Raft`], so a slow snapshot install on one link does
//! not hold up heartbeats on another.

// openraft's traits return its own errors, which are large; not ours to shrink.
#![allow(clippy::result_large_err)]

use std::io;
use std::net::SocketAddr;

use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, RPCTypes, Raft};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::types::TypeConfig;

/// The largest frame either side accepts. A snapshot travels in chunks of
/// openraft's `snapshot_max_chunk_size` (3 MiB by default), so a frame this
/// large is a corrupt length, not a message, and is refused before the
/// allocation it asks for.
pub const MAX_FRAME: u32 = 64 * 1024 * 1024;

/// A request from one node to another.
#[derive(Serialize, Deserialize)]
enum Request {
    Append(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<u64>),
    Snapshot(InstallSnapshotRequest<TypeConfig>),
}

/// The reply to a [`Request`], carrying the remote node's own error if it
/// refused.
#[derive(Serialize, Deserialize)]
enum Reply {
    Append(Result<AppendEntriesResponse<u64>, RaftError<u64>>),
    Vote(Result<VoteResponse<u64>, RaftError<u64>>),
    Snapshot(Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>),
}

async fn write_frame<T: Serialize>(s: &mut TcpStream, msg: &T) -> io::Result<()> {
    let body = serde_json::to_vec(msg).map_err(io::Error::other)?;
    let len = u32::try_from(body.len())
        .ok()
        .filter(|&n| n <= MAX_FRAME)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "frame too large"))?;
    s.write_all(&len.to_be_bytes()).await?;
    s.write_all(&body).await?;
    s.flush().await
}

async fn read_frame<T: DeserializeOwned>(s: &mut TcpStream) -> io::Result<T> {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len);
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame of {len} bytes is over the {MAX_FRAME}-byte limit"),
        ));
    }
    let mut body = vec![0u8; len as usize];
    s.read_exact(&mut body).await?;
    serde_json::from_slice(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Accept peers on `listener` and answer their requests with `raft`, until
/// the task is dropped.
pub async fn serve(listener: TcpListener, raft: Raft<TypeConfig>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let _ = stream.set_nodelay(true);
        tokio::spawn(answer(stream, raft.clone()));
    }
}

async fn answer(mut stream: TcpStream, raft: Raft<TypeConfig>) {
    // The peer closing the connection ends the loop; so does a frame that
    // cannot be read, since the stream is then out of step.
    while let Ok(req) = read_frame::<Request>(&mut stream).await {
        let reply = match req {
            Request::Append(r) => Reply::Append(raft.append_entries(r).await),
            Request::Vote(r) => Reply::Vote(raft.vote(r).await),
            Request::Snapshot(r) => Reply::Snapshot(raft.install_snapshot(r).await),
        };
        if write_frame(&mut stream, &reply).await.is_err() {
            return;
        }
    }
}

/// Makes a [`TcpPeer`] for each node openraft talks to. `BasicNode::addr` is
/// the peer's `host:port`.
#[derive(Clone)]
pub struct TcpNetwork {
    /// This node's id, which timeouts report as the caller.
    pub id: u64,
}

impl RaftNetworkFactory<TypeConfig> for TcpNetwork {
    type Network = TcpPeer;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> TcpPeer {
        TcpPeer {
            id: self.id,
            target,
            addr: node.addr.clone(),
            stream: None,
        }
    }
}

/// One node's connection to one peer.
pub struct TcpPeer {
    id: u64,
    target: u64,
    addr: String,
    stream: Option<TcpStream>,
}

/// Why a call to a peer failed before its Raft answered.
enum Failure {
    /// It could not be reached, or the link broke: back off.
    Unreachable(io::Error),
    /// It did not answer within the RPC's deadline.
    Timeout,
}

impl TcpPeer {
    async fn exchange(&mut self, req: &Request) -> io::Result<Reply> {
        if self.stream.is_none() {
            let addr: SocketAddr = tokio::net::lookup_host(&self.addr)
                .await?
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no address"))?;
            let s = TcpStream::connect(addr).await?;
            s.set_nodelay(true)?;
            self.stream = Some(s);
        }
        let s = self.stream.as_mut().expect("connected above");
        write_frame(s, req).await?;
        read_frame(s).await
    }

    async fn call(&mut self, req: Request, option: &RPCOption) -> Result<Reply, Failure> {
        match tokio::time::timeout(option.hard_ttl(), self.exchange(&req)).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(e)) => {
                self.stream = None;
                Err(Failure::Unreachable(e))
            }
            // A late reply would arrive as the answer to the next request.
            Err(_) => {
                self.stream = None;
                Err(Failure::Timeout)
            }
        }
    }

    fn failed<E: std::error::Error>(
        &self,
        f: Failure,
        action: RPCTypes,
        option: &RPCOption,
    ) -> RPCError<u64, BasicNode, E> {
        match f {
            Failure::Unreachable(e) => RPCError::Unreachable(Unreachable::new(&e)),
            Failure::Timeout => RPCError::Timeout(openraft::error::Timeout {
                action,
                id: self.id,
                target: self.target,
                timeout: option.hard_ttl(),
            }),
        }
    }

    fn mismatched<E: std::error::Error>() -> RPCError<u64, BasicNode, E> {
        let e = io::Error::new(io::ErrorKind::InvalidData, "reply to a different request");
        RPCError::Network(NetworkError::new(&e))
    }
}

impl RaftNetwork<TypeConfig> for TcpPeer {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        match self.call(Request::Append(rpc), &option).await {
            Ok(Reply::Append(r)) => {
                r.map_err(|e| RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(_) => Err(Self::mismatched()),
            Err(f) => Err(self.failed(f, RPCTypes::AppendEntries, &option)),
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        match self.call(Request::Snapshot(rpc), &option).await {
            Ok(Reply::Snapshot(r)) => {
                r.map_err(|e| RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(_) => Err(Self::mismatched()),
            Err(f) => Err(self.failed(f, RPCTypes::InstallSnapshot, &option)),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        match self.call(Request::Vote(rpc), &option).await {
            Ok(Reply::Vote(r)) => {
                r.map_err(|e| RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(_) => Err(Self::mismatched()),
            Err(f) => Err(self.failed(f, RPCTypes::Vote, &option)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn pair() -> (TcpStream, TcpStream) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        (a, l.accept().await.unwrap().0)
    }

    #[tokio::test]
    async fn a_frame_round_trips() {
        let (mut a, mut b) = pair().await;
        write_frame(&mut a, &vec![1u64, 2, 3]).await.unwrap();
        assert_eq!(read_frame::<Vec<u64>>(&mut b).await.unwrap(), vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn a_length_over_the_limit_is_refused_before_allocating() {
        // A corrupt or hostile length must not make the reader allocate it.
        let (mut a, mut b) = pair().await;
        a.write_all(&(MAX_FRAME + 1).to_be_bytes()).await.unwrap();
        let e = read_frame::<Vec<u64>>(&mut b).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
    }
}
