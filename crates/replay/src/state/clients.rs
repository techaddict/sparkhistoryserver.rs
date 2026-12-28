//! What the clients of a Spark Connect server or a Thrift server did, after
//! `SparkConnectServerListener` and `HiveThriftServer2Listener` in Spark. The two do nearly the
//! same.
use super::kept::Kept;
use super::shared::Shared;
use crate::events::{ClientEvent, ClientStep, Server};
use crate::limits::number_to_remove;
use anyhow::Result;
use prost::Message;
use shs_format::container::{BlockKind, Writer, pack};
use shs_format::proto::{ClientOperation, ClientSession, ClientTexts, Clients};
use std::collections::{BTreeMap, BTreeSet};

const STARTED: &str = "STARTED";

#[derive(Clone)]
pub struct ServerState {
    server: Server,
    /// Open and closed ones. Those of Connect have the user and the ID as their key.
    sessions: BTreeMap<String, Session>,
    /// By the tag of their jobs for Connect, and by ID for Thrift.
    operations: BTreeMap<String, Operation>,
    /// Whether it is open, its job group, and its key, for each operation that Spark would still
    /// have. This way a job needn't look at all of them. Only for Thrift.
    groups: BTreeSet<(bool, String, String)>,
    /// Those of closed operations.
    texts: Shared,
    next_texts: i64,
    kept_sessions: Kept<String>,
    kept_operations: Kept<String>,
    session_limit: i32,
    operation_limit: i32,
}

#[derive(Clone)]
struct Session {
    data: ClientSession,
    open: bool,
}

#[derive(Clone)]
struct Operation {
    data: ClientOperation,
    /// Empty once it is closed.
    texts: ClientTexts,
    open: bool,
}

impl ServerState {
    pub fn new(server: Server, session_limit: i32, operation_limit: i32) -> Self {
        Self {
            server,
            sessions: BTreeMap::new(),
            operations: BTreeMap::new(),
            groups: BTreeSet::new(),
            texts: Shared::new(BlockKind::ClientTexts),
            // Both servers have their texts under the same kind.
            next_texts: (server as i64) << 32,
            kept_sessions: Kept::default(),
            kept_operations: Kept::default(),
            session_limit,
            operation_limit,
        }
    }

    pub fn apply(&mut self, step: ClientStep, e: ClientEvent, writer: &mut Writer) -> Result<()> {
        match step {
            ClientStep::SessionStarted => self.session_started(e),
            ClientStep::SessionClosed => self.session_closed(&e),
            ClientStep::Started => self.started(e),
            ClientStep::Changed(state) => self.changed(state, e),
            ClientStep::Closed => self.closed(&e, writer)?,
        }
        Ok(())
    }

    fn session_key(&self, e: &ClientEvent) -> String {
        match self.server {
            Server::Connect => format!("{}/{}", e.user(), e.session_id),
            Server::Thrift => e.session_id.clone(),
        }
    }

    fn session_started(&mut self, e: ClientEvent) {
        let key = self.session_key(&e);
        if self.sessions.get(&key).is_some_and(|session| session.open) {
            return;
        }
        let data = ClientSession {
            user: e.user().to_owned(),
            id: e.session_id,
            ip: e.ip,
            start_time: e.time,
            ..Default::default()
        };
        self.sessions.insert(key.clone(), Session { data, open: true });
        self.session_saved(&key, None, false);
    }

    fn session_closed(&mut self, e: &ClientEvent) {
        let key = self.session_key(e);
        if let Some(session) = self.sessions.get_mut(&key).filter(|session| session.open) {
            session.open = false;
            session.data.finish_time = e.time;
            self.session_saved(&key, (e.time > 0).then_some(e.time), true);
        }
    }

    /// Spark saves an entry when it ends. For Connect, it also does so when the entry starts.
    fn session_saved(&mut self, key: &String, age: Option<i64>, ended: bool) {
        if ended || self.server == Server::Connect {
            self.kept_sessions.save(key, age);
            let count = number_to_remove(self.kept_sessions.len() as i64, self.session_limit);
            self.kept_sessions.drop_oldest(count);
        }
    }

    fn operation_saved(&mut self, key: &String, age: Option<i64>, ended: bool) {
        if ended || self.server == Server::Connect {
            self.kept_operations.save(key, age);
            let count = number_to_remove(self.kept_operations.len() as i64, self.operation_limit);
            for key in self.kept_operations.drop_oldest(count) {
                self.leave_group(false, &key);
            }
        }
    }

    fn started(&mut self, e: ClientEvent) {
        let session = self.session_key(&e);
        let key = e.key.clone();
        // It can have an entry from before, open or closed.
        self.leave_group(true, &key);
        self.leave_group(false, &key);
        match self.operations.get_mut(&key).filter(|operation| operation.open) {
            Some(operation) => {
                operation.data.state = STARTED.into();
                operation.data.group = e.group;
            }
            None => {
                let data = ClientOperation {
                    user: e.user().to_owned(),
                    key: e.key,
                    id: e.operation_id,
                    session_id: e.session_id,
                    start_time: e.time,
                    state: STARTED.into(),
                    tags: e.tags.into_iter().collect(),
                    group: e.group,
                    texts: self.next_texts,
                    ..Default::default()
                };
                self.next_texts += 1;
                let texts = ClientTexts { statement: e.statement, ..Default::default() };
                self.operations.insert(key.clone(), Operation { data, texts, open: true });
                self.operation_saved(&key, None, false);
            }
        }
        self.join_group(true, &key);
        if let Some(session) = self.sessions.get_mut(&session).filter(|session| session.open) {
            session.data.operations += 1;
        }
    }

    fn join_group(&mut self, open: bool, key: &str) {
        if self.server == Server::Thrift {
            let group = self.operations[key].data.group.clone();
            self.groups.insert((open, group, key.to_owned()));
        }
    }

    fn leave_group(&mut self, open: bool, key: &str) {
        if let Some(operation) = self.operations.get(key).filter(|_| self.server == Server::Thrift)
        {
            self.groups.remove(&(open, operation.data.group.clone(), key.to_owned()));
        }
    }

    fn in_group(&self, open: bool, group: &str) -> Vec<String> {
        let from = (open, group.to_owned(), String::new());
        let found = self.groups.range(from..).take_while(|(o, g, _)| (*o, &g[..]) == (open, group));
        found.map(|(_, _, key)| key.clone()).collect()
    }

    fn changed(&mut self, state: &str, e: ClientEvent) {
        let operation = self.operations.get_mut(&e.key).filter(|operation| operation.open);
        let Some(Operation { data, texts, .. }) = operation else { return };
        data.state = state.into();
        match state {
            "COMPILED" => texts.plan = e.plan,
            "READY" => {}
            _ => data.finish_time = e.time,
        }
        if state == "FAILED" {
            texts.error = e.error;
        }
    }

    fn closed(&mut self, e: &ClientEvent, writer: &mut Writer) -> Result<()> {
        let operation = self.operations.get_mut(&e.key).filter(|operation| operation.open);
        let Some(Operation { data, texts, open }) = operation else { return Ok(()) };
        *open = false;
        data.state = "CLOSED".into();
        data.close_time = e.time;
        let finish = data.finish_time;
        self.texts.add(data.texts, std::mem::take(texts).encode_to_vec(), writer)?;
        self.leave_group(true, &e.key);
        self.join_group(false, &e.key);
        self.operation_saved(&e.key, (finish > 0).then_some(finish), true);
        Ok(())
    }

    /// A job that belongs to an operation. `tags` is what the job has, separated by commas.
    pub fn job_started(&mut self, job: i32, tags: Option<&str>, group: Option<&str>) {
        if self.operations.is_empty() {
            return;
        }
        let keys = match self.server {
            Server::Connect => {
                let mut tags: Vec<_> = tags.unwrap_or_default().split(',').collect();
                tags.sort_unstable();
                operation_tag(tags.into_iter()).into_iter().collect()
            }
            Server::Thrift => {
                let Some(group) = group else { return };
                let open = self.in_group(true, group);
                if open.is_empty() { self.in_group(false, group) } else { open }
            }
        };
        for key in keys {
            self.add(&key, |data| data.jobs.push(job), |data| data.jobs.clear());
        }
    }

    /// A SQL query that belongs to an operation. Only Connect has these.
    pub fn query_started(&mut self, query: i64, tags: &[String]) {
        if let Some(key) = operation_tag(tags.iter().map(String::as_str)) {
            let add = |data: &mut ClientOperation| {
                if !data.queries.contains(&query) {
                    data.queries.push(query);
                }
            };
            self.add(&key, add, |data| data.queries.clear());
        }
    }

    /// When something still comes for a closed operation, Spark starts the operation over with
    /// little of what it had. `clear` empties what Spark does not copy.
    fn add(
        &mut self,
        key: &String,
        add: impl FnOnce(&mut ClientOperation),
        clear: impl FnOnce(&mut ClientOperation),
    ) {
        let Some(operation) = self.operations.get_mut(key) else { return };
        if operation.open {
            return add(&mut operation.data);
        }
        if !self.kept_operations.contains(key) {
            return;
        }
        self.leave_group(false, key);
        let data = &mut self.operations.get_mut(key).expect("it was there").data;
        data.state = STARTED.into();
        (data.finish_time, data.close_time) = (0, 0);
        data.only_statement = true;
        data.group.clear();
        clear(data);
        add(data);
        self.join_group(false, key);
        self.operation_saved(key, None, true);
    }

    /// Forgets what Spark dropped. Returns whether there was something.
    pub fn forget_dropped(&mut self, writer: &mut Writer) -> bool {
        let before = self.sessions.len() + self.operations.len();
        self.sessions.retain(|key, session| {
            let keep = session.open || self.kept_sessions.contains(key);
            if !keep {
                self.kept_sessions.forget(key);
            }
            keep
        });
        self.operations.retain(|key, operation| {
            let keep = operation.open || self.kept_operations.contains(key);
            if !keep {
                self.kept_operations.forget(key);
                self.texts.remove(operation.data.texts, writer);
            }
            keep
        });
        self.sessions.len() + self.operations.len() < before
    }

    pub fn finish(mut self, writer: &mut Writer) -> Result<()> {
        if self.sessions.is_empty() && self.operations.is_empty() {
            return Ok(());
        }
        let mut clients = Clients::default();
        for (key, Session { mut data, open }) in self.sessions {
            if open {
                self.kept_sessions.save(&key, None);
            }
            data.dropped = !self.kept_sessions.contains(&key);
            clients.sessions.push(data);
        }
        for (key, Operation { mut data, texts, open }) in self.operations {
            if open {
                self.texts.add(data.texts, texts.encode_to_vec(), writer)?;
                self.kept_operations.save(&key, None);
            }
            data.dropped = !self.kept_operations.contains(&key);
            clients.operations.push(data);
        }
        self.texts.write(writer)?;
        writer.add(BlockKind::Clients, self.server as u64, 0, &pack(&clients)?)
    }
}

fn operation_tag<'a>(mut tags: impl Iterator<Item = &'a str>) -> Option<String> {
    tags.find(|tag| tag.starts_with("SparkConnect_OperationTag")).map(str::to_owned)
}
