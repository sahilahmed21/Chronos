//! A client of the cluster. It finds the leader, keeps a session, and repeats a write under the same
//! number until it knows the outcome or gives up.

use std::fmt;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use chronos_protocol::{ClientError, ClientResp, Cmd, RequestId, SessionId};

use crate::timer::random_up_to;
use crate::wire::{
    decode_answer, encode_request, read_frame, write_frame, Request, MAX_CLIENT_FRAME,
};

/// An answer is a value and a few bytes, so a value that was written fits.
const MAX_ANSWER_FRAME: usize = MAX_CLIENT_FRAME + 1024;
/// How long one node may take to answer before the next one is asked.
const ATTEMPT: Duration = Duration::from_secs(1);
/// Pause after a node that could not help, at most.
const PAUSE: Duration = Duration::from_millis(40);
/// Set in the numbers of requests that are not a `Put`, whose own numbers start at 1.
const NOT_A_PUT: u64 = 1 << 63;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// It did not happen and will not.
    NotDone,
    /// It may have happened, or may still happen.
    Unknown,
    /// The cluster does not take this request, for example because it is too large.
    Invalid,
    /// The answer to a `put` was not the value that was put.
    WrongAnswer,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::NotDone => "not done: no node could do it in time",
            Error::Unknown => "outcome unknown",
            Error::Invalid => "the request is not valid",
            Error::WrongAnswer => "wrong answer",
        })
    }
}

impl std::error::Error for Error {}

/// One request at a time.
pub struct Client {
    nodes: Vec<SocketAddr>,
    /// The node that is asked next. Stays at the leader once found.
    at: usize,
    stream: Option<TcpStream>,
    session: Option<SessionId>,
    puts: u64,
    others: u64,
    timeout: Duration,
}

impl Client {
    /// `nodes` are the client addresses of the nodes. `timeout` is for one `get` or `put`, all
    /// attempts together.
    pub fn new(nodes: Vec<SocketAddr>, timeout: Duration) -> Self {
        Self {
            nodes,
            at: 0,
            stream: None,
            session: None,
            puts: 0,
            others: 0,
            timeout,
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let number = self.other_number();
        let key = key.to_vec();
        let until = Instant::now() + self.timeout;
        match self.request(number, &Request::Cmd(Cmd::Get { key }), until) {
            Ok(ClientResp::Ok { value }) => Ok(Some(value)),
            Ok(ClientResp::Err(ClientError::NotFound)) => Ok(None),
            Ok(_) => Err(Error::WrongAnswer),
            // A read that nobody heard of changed nothing.
            Err(Error::Unknown) => Err(Error::NotDone),
            Err(e) => Err(e),
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        let until = Instant::now() + self.timeout;
        let session = match self.session {
            Some(session) => session,
            None => self.open_session(until)?,
        };
        self.puts += 1;
        let cmd = Cmd::Put {
            session,
            key: key.to_vec(),
            value: value.to_vec(),
        };
        match self.request(RequestId(self.puts), &Request::Cmd(cmd), until)? {
            ClientResp::Ok { value: put } if put == value => Ok(()),
            ClientResp::Err(ClientError::Expired) => {
                self.session = None;
                Err(Error::Unknown)
            }
            _ => Err(Error::WrongAnswer),
        }
    }

    /// The counters of the node at `addr`, as lines of `name value`.
    pub fn stats(addr: SocketAddr) -> io::Result<String> {
        let mut stream = connect(addr, ATTEMPT)?;
        let number = RequestId(NOT_A_PUT);
        let request = encode_request(number, &Request::Stats);
        let answer = exchange(&mut stream, number, &request)?;
        match answer {
            ClientResp::Ok { value } => String::from_utf8(value).map_err(|_| invalid("not text")),
            _ => Err(invalid("no counters")),
        }
    }

    fn other_number(&mut self) -> RequestId {
        self.others += 1;
        RequestId(NOT_A_PUT | self.others)
    }

    fn open_session(&mut self, until: Instant) -> Result<SessionId, Error> {
        let number = self.other_number();
        match self.request(number, &Request::Cmd(Cmd::OpenSession), until) {
            Ok(ClientResp::Session { id }) => {
                self.session = Some(id);
                self.puts = 0;
                Ok(id)
            }
            Ok(_) => Err(Error::WrongAnswer),
            // At worst there is a session that nobody uses. The write was never sent.
            Err(Error::Unknown) => Err(Error::NotDone),
            Err(e) => Err(e),
        }
    }

    /// Asks one node after the other until one gives a final answer.
    fn request(
        &mut self,
        number: RequestId,
        request: &Request,
        until: Instant,
    ) -> Result<ClientResp, Error> {
        let request = encode_request(number, request);
        if request.len() > MAX_CLIENT_FRAME {
            return Err(Error::Invalid);
        }
        let mut maybe_done = false;
        while Instant::now() < until {
            match self.attempt(number, &request, until) {
                Ok(ClientResp::Err(ClientError::Invalid)) => return Err(Error::Invalid),
                Ok(ClientResp::Err(ClientError::NotLeader)) => self.next_node(),
                Ok(ClientResp::Err(ClientError::Busy)) => {}
                Ok(ClientResp::Err(ClientError::Io)) => maybe_done = true,
                Ok(answer) => return Ok(answer),
                Err(sent) => {
                    maybe_done |= sent;
                    // A late answer must not be taken for the answer to the next request.
                    self.next_node();
                }
            }
            thread::sleep(PAUSE / 4 + random_up_to(PAUSE * 3 / 4));
        }
        Err(if maybe_done {
            Error::Unknown
        } else {
            Error::NotDone
        })
    }

    fn next_node(&mut self) {
        self.stream = None;
        self.at = (self.at + 1) % self.nodes.len().max(1);
    }

    /// `Err` says whether the node may have received the request.
    fn attempt(
        &mut self,
        number: RequestId,
        request: &[u8],
        until: Instant,
    ) -> Result<ClientResp, bool> {
        let mut stream = match self.stream.take() {
            Some(stream) => stream,
            None => {
                let addr = self.nodes.get(self.at).ok_or(false)?;
                connect(*addr, ATTEMPT).map_err(|_| false)?
            }
        };
        let left = until.saturating_duration_since(Instant::now());
        let left = left.clamp(Duration::from_millis(1), ATTEMPT);
        stream.set_read_timeout(Some(left)).map_err(|_| false)?;
        let answer = exchange(&mut stream, number, request).map_err(|_| true)?;
        self.stream = Some(stream);
        Ok(answer)
    }
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

fn connect(addr: SocketAddr, timeout: Duration) -> io::Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&addr, timeout)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    Ok(stream)
}

fn exchange(stream: &mut TcpStream, number: RequestId, request: &[u8]) -> io::Result<ClientResp> {
    write_frame(stream, request, MAX_CLIENT_FRAME)?;
    let bytes = read_frame(stream, MAX_ANSWER_FRAME)?;
    match decode_answer(&bytes) {
        Some((echo, answer)) if echo == number => Ok(answer),
        _ => Err(invalid("not the answer to this request")),
    }
}
