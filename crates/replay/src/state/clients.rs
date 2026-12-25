//! What the clients of a Spark Connect server or a Thrift server did, after
//! `SparkConnectServerListener` and `HiveThriftServer2Listener` in Spark. The two do nearly the
//! same.
use super::kept::Kept;
use crate::events::{ClientEvent, ClientStep, Server};
use crate::limits::number_to_remove;
use anyhow::Result;
use shs_format::container::{BlockKind, Writer, pack};
use shs_format::proto::{ClientOperation, ClientSession, Clients};
use std::collections::{BTreeMap, BTreeSet, HashMap};

const STARTED: &str = "STARTED";

pub struct ServerState {
    server: Server,
    /// Open and closed ones. Those of Connect have the user and the ID as their key.
    sessions: BTreeMap<String, Session>,
    /// By the tag of their jobs for Connect, and by ID for Thrift.
    operations: BTreeMap<String, Operation>,
    /// The operations that ever had each job group, so that a job needn't look at all of them.
    groups: HashMap<String, BTreeSet<String>>,
    kept_sessions: Kept<String>,
    kept_operations: Kept<String>,
    session_limit: usize,
    operation_limit: usize,
}

struct Session {
    data: ClientSession,
    open: bool,
}

struct Operation {
    data: ClientOperation,
    open: bool,
}

impl ServerState {
    pub fn new(server: Server, session_limit: usize, operation_limit: usize) -> Self {
        Self {
            server,
            sessions: BTreeMap::new(),
            operations: BTreeMap::new(),
            groups: HashMap::new(),
            kept_sessions: Kept::default(),
            kept_operations: Kept::default(),
            session_limit,
            operation_limit,
        }
    }

    pub fn apply(&mut self, step: ClientStep, e: ClientEvent) {
        match step {
            ClientStep::SessionStarted => self.session_started(e),
            ClientStep::SessionClosed => self.session_closed(&e),
            ClientStep::Started => self.started(e),
            ClientStep::Changed(state) => self.changed(state, e),
            ClientStep::Closed => self.closed(&e),
        }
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
            let count = number_to_remove(self.kept_sessions.len(), self.session_limit);
            self.kept_sessions.drop_oldest(count);
        }
    }

    fn operation_saved(&mut self, key: &String, age: Option<i64>, ended: bool) {
        if ended || self.server == Server::Connect {
            self.kept_operations.save(key, age);
            let count = number_to_remove(self.kept_operations.len(), self.operation_limit);
            self.kept_operations.drop_oldest(count);
        }
    }

    fn started(&mut self, e: ClientEvent) {
        let session = self.session_key(&e);
        let key = e.key.clone();
        self.in_group(&e.group, &key);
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
                    statement: e.statement,
                    start_time: e.time,
                    state: STARTED.into(),
                    tags: e.tags.into_iter().collect(),
                    group: e.group,
                    ..Default::default()
                };
                self.operations.insert(key.clone(), Operation { data, open: true });
                self.operation_saved(&key, None, false);
            }
        }
        if let Some(session) = self.sessions.get_mut(&session).filter(|session| session.open) {
            session.data.operations += 1;
        }
    }

    fn in_group(&mut self, group: &str, key: &str) {
        if self.server == Server::Thrift {
            self.groups.entry(group.to_owned()).or_default().insert(key.to_owned());
        }
    }

    fn changed(&mut self, state: &str, e: ClientEvent) {
        let operation = self.operations.get_mut(&e.key).filter(|operation| operation.open);
        let Some(Operation { data, .. }) = operation else { return };
        data.state = state.into();
        match state {
            "COMPILED" => data.plan = e.plan,
            "READY" => {}
            _ => data.finish_time = e.time,
        }
        if state == "FAILED" {
            data.error = e.error;
        }
    }

    fn closed(&mut self, e: &ClientEvent) {
        let operation = self.operations.get_mut(&e.key).filter(|operation| operation.open);
        let Some(Operation { data, open }) = operation else { return };
        *open = false;
        data.state = "CLOSED".into();
        data.close_time = e.time;
        let finish = data.finish_time;
        self.operation_saved(&e.key, (finish > 0).then_some(finish), true);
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
                let Some(keys) = self.groups.get(group) else { return };
                let in_group = |open: bool| {
                    let found = keys.iter().filter(|key| {
                        let operation = &self.operations[*key];
                        operation.open == open
                            && operation.data.group == group
                            && (open || self.kept_operations.contains(key))
                    });
                    found.cloned().collect::<Vec<_>>()
                };
                let open = in_group(true);
                if open.is_empty() { in_group(false) } else { open }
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
        let data = &mut operation.data;
        data.state = STARTED.into();
        (data.finish_time, data.close_time) = (0, 0);
        for text in [&mut data.error, &mut data.plan, &mut data.group] {
            text.clear();
        }
        clear(data);
        add(data);
        self.in_group("", key);
        self.operation_saved(key, None, true);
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
        for (key, Operation { mut data, open }) in self.operations {
            if open {
                self.kept_operations.save(&key, None);
            }
            data.dropped = !self.kept_operations.contains(&key);
            clients.operations.push(data);
        }
        writer.add(BlockKind::Clients, self.server as u64, 0, &pack(&clients)?)
    }
}

fn operation_tag<'a>(mut tags: impl Iterator<Item = &'a str>) -> Option<String> {
    tags.find(|tag| tag.starts_with("SparkConnect_OperationTag")).map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thrift_job_goes_to_the_open_operations_of_its_group_or_else_to_the_closed_ones() {
        let mut thrift = ServerState::new(Server::Thrift, 10, 10);
        let event = |key: &str, group: &str| ClientEvent {
            key: key.into(),
            group: group.into(),
            ..Default::default()
        };
        for (key, group) in [("a", "g"), ("b", "g"), ("c", "other")] {
            thrift.apply(ClientStep::Started, event(key, group));
        }
        thrift.apply(ClientStep::Closed, event("a", ""));
        thrift.job_started(1, None, Some("g"));
        thrift.apply(ClientStep::Closed, event("b", ""));
        // Both start over, and then have no group.
        thrift.job_started(2, None, Some("g"));
        thrift.job_started(3, None, Some("g"));
        thrift.job_started(4, None, Some(""));
        let jobs = |key: &str| thrift.operations[key].data.jobs.clone();
        assert_eq!(jobs("a"), [4]);
        assert_eq!(jobs("b"), [4]);
        assert!(jobs("c").is_empty());
    }
}
