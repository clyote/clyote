//! What each event of the binary log means for a capture, and where the next run may start.
//!
//! A position is saved only at the end of a complete transaction, and every event before it was
//! read. An event that cannot be read, a change the log does not carry as rows and a position the
//! server cannot send its log from refuse the run: the position never passes a change that was
//! not delivered.

use std::io::Read;

use clyote_core::commit::MAX_OBJECT_DECODE_MEMORY_BYTES;
use clyote_core::execution::{ExecutionError, Limits, SourceRefusal};
use mysql_async::binlog::events::{Event, EventData, RowsEventData, TransactionPayloadEvent};
use mysql_async::binlog::{EventFlags, EventType, TransactionPayloadCompressionType};
use mysql_async::{Error, IoError};

use crate::statements::{self, Effect};

/// A change of the log could not be read, or the log does not carry it as rows.
pub(crate) const LOG_UNREADABLE_CODE: &str = "CLY-SOURCE-CDC-LOG-UNREADABLE";

/// `ER_MASTER_FATAL_ERROR_READING_BINLOG`: the server cannot send its log from the position.
const CANNOT_SEND_LOG: u16 = 1236;

/// The bytes of an event header, and where it holds the size of the event.
const HEADER_BYTES: usize = 19;
const SIZE_AT: usize = 9;

/// The refusal. `what` names positions, tables and event types, never a value.
pub(crate) fn unreadable(what: &str) -> ExecutionError {
    ExecutionError::SourceRefused(SourceRefusal {
        code: LOG_UNREADABLE_CODE,
        detail: format!("{what}."),
    })
}

/// What a failure of the stream after `place` is: a refusal when asking again cannot help.
pub(crate) fn stream_error(error: &Error, place: &str) -> ExecutionError {
    match error {
        Error::Server(server) if server.code == CANNOT_SEND_LOG => unreadable(&format!(
            "The server cannot send its binary log from {place} (error 1236): the file was \
             purged, the server's log was reset, an event is too large to send, or another reader \
             connected with the same server_id; give each capture pipeline its own"
        )),
        Error::Io(IoError::Io(io)) if io.kind() == std::io::ErrorKind::InvalidData => {
            unreadable(&format!("The event after {place} could not be decoded"))
        }
        _ => ExecutionError::Http,
    }
}

/// A rows event without its table map changes a table nobody can name. One that holds no row
/// changes nothing.
pub(crate) fn require_no_rows(rows: &RowsEventData<'_>, place: &str) -> Result<(), ExecutionError> {
    if rows.rows_data().is_empty() {
        Ok(())
    } else {
        Err(unreadable(&format!(
            "A row event at {place} has no table map, so its table is unknown"
        )))
    }
}

/// The most bytes one compressed transaction may unpack to in a run with `limits`: what decoding
/// one committed object may hold, or the run's `max_total_bytes` where that is more, so that a
/// Pipeline can take a larger transaction.
pub(crate) fn unpacked_limit(limits: &Limits) -> u64 {
    u64::try_from(MAX_OBJECT_DECODE_MEMORY_BYTES.max(limits.total_bytes)).unwrap_or(u64::MAX)
}

/// The refusal of a compressed transaction at `place` that says it unpacks to `size` bytes.
fn too_large(place: &str, size: u64, limit: u64) -> ExecutionError {
    ExecutionError::SourceRefused(SourceRefusal {
        code: "CLY-RUN-BUDGET",
        detail: format!(
            "The compressed transaction at {place} unpacks to {size} bytes, over the {limit} a \
             run takes: limits.max_total_bytes of the Pipeline raises that."
        ),
    })
}

/// The bytes a compressed transaction says it unpacks to.
fn unpacked_size(payload: &TransactionPayloadEvent<'_>) -> u64 {
    if payload.algorithm() == TransactionPayloadCompressionType::NONE {
        payload.payload_size()
    } else {
        payload.uncompressed_size()
    }
}

/// How many events a compressed transaction of `size` bytes holds, after unpacking all of them.
/// The library that reads the stream drops a payload it cannot unpack and goes on, so each one is
/// unpacked here. `None` for one that does not unpack to `size` bytes, or to whole events: no
/// more than `size` is read.
fn events_in(payload: &TransactionPayloadEvent<'_>, size: u64) -> Option<u64> {
    let mut bytes = Vec::new();
    payload
        .decompressed()
        .ok()?
        .take(size.saturating_add(1))
        .read_to_end(&mut bytes)
        .ok()?;
    if u64::try_from(bytes.len()).ok()? != size {
        return None;
    }
    let mut rest = bytes.as_slice();
    let mut events = 0;
    while !rest.is_empty() {
        let length: [u8; 4] = rest.get(SIZE_AT..SIZE_AT + 4)?.try_into().ok()?;
        let length = usize::try_from(u32::from_le_bytes(length)).ok()?;
        if length < HEADER_BYTES {
            return None;
        }
        rest = rest.get(length..)?;
        events += 1;
    }
    Some(events)
}

/// What a capture of one table does with an event.
pub(crate) enum Change<'a> {
    Nothing,
    /// Rows of some table: the table map says which.
    Rows(RowsEventData<'a>),
    /// The captured table was emptied.
    Truncate,
}

/// The transaction the reading is in.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Group {
    /// Between two transactions.
    Outside,
    /// Its identifier was read: one statement, or a `BEGIN`, follows.
    Named,
    /// Past its `BEGIN`: it ends with a commit.
    Open,
}

/// Where the reading of the log stands.
pub(crate) struct LogReading {
    file: String,
    /// The end of the last complete transaction in `file`: where the next run starts.
    complete: u64,
    /// The end of the event last read.
    at: u64,
    group: Group,
    /// Inside a compressed transaction: where it ends, and how many of its events are to come.
    payload: Option<(u64, u64)>,
    /// The most bytes a compressed transaction may unpack to: [`unpacked_limit`].
    max_unpacked: u64,
}

impl LogReading {
    pub(crate) fn new(file: String, pos: u64, max_unpacked: u64) -> Self {
        Self {
            file,
            complete: pos,
            at: pos,
            group: Group::Outside,
            payload: None,
            max_unpacked,
        }
    }

    /// The position of the event last read, as a record carries it.
    pub(crate) fn place(&self) -> String {
        format!("{}:{}", self.file, self.at)
    }

    /// The position the next run starts at.
    pub(crate) fn position(&self) -> (&str, u64) {
        (&self.file, self.complete)
    }

    /// Refuse a log that ended while a compressed transaction still had events to give.
    pub(crate) fn finish(&self) -> Result<(), ExecutionError> {
        match self.payload {
            None => Ok(()),
            Some(_) => Err(unreadable(&format!(
                "The compressed transaction at {} did not unpack",
                self.place()
            ))),
        }
    }

    /// Take in the next event of the stream, for a capture of `database`.`table`.
    pub(crate) fn read<'a>(
        &mut self,
        event: &'a Event,
        database: &str,
        table: &str,
    ) -> Result<Change<'a>, ExecutionError> {
        // An event inside a compressed transaction carries no position of its own: the
        // transaction ends where the event that packed it does.
        let packed = self.payload.as_mut().map(|(_, left)| *left -= 1).is_some();
        let header = event.header();
        let end = u64::from(header.log_pos());
        let before = self.at;
        if !packed && end > 0 {
            self.at = end;
        }
        let change = self.take_in(event, database, table, before)?;
        match self.payload {
            Some((payload_end, 0)) => {
                self.payload = None;
                self.group = Group::Outside;
                self.complete = self.complete.max(payload_end);
            }
            None if !packed && self.group == Group::Outside => {
                // A rotation has set both to the start of the next file.
                self.complete = self.complete.max(self.at);
            }
            _ => {}
        }
        Ok(change)
    }

    fn take_in<'a>(
        &mut self,
        event: &'a Event,
        database: &str,
        table: &str,
        before: u64,
    ) -> Result<Change<'a>, ExecutionError> {
        let header = event.header();
        let kind = header.event_type_raw();
        if matches!(
            header.event_type(),
            Ok(EventType::GTID_EVENT
                | EventType::ANONYMOUS_GTID_EVENT
                | EventType::GTID_TAGGED_LOG_EVENT)
        ) {
            // Whatever came before the next transaction is complete. The identifier itself is not
            // read: a tagged one (MySQL 8.3) has a form the library does not decode.
            self.complete = self.complete.max(before);
            self.group = Group::Named;
            return Ok(Change::Nothing);
        }
        let data = event.read_data().map_err(|_| {
            unreadable(&format!(
                "The event of type {kind} at {} could not be decoded",
                self.place()
            ))
        })?;
        match data {
            // A type this build does not know may be passed only when the server says so.
            None | Some(EventData::UnknownEvent) => {
                if !header.flags().contains(EventFlags::LOG_EVENT_IGNORABLE_F) {
                    return Err(unreadable(&format!(
                        "The event at {} is of type {kind}, which this version does not read",
                        self.place()
                    )));
                }
            }
            Some(EventData::RowsEvent(rows)) => return Ok(Change::Rows(rows)),
            Some(EventData::QueryEvent(query)) => {
                return self.statement(&query.query(), &query.schema(), database, table);
            }
            Some(EventData::ExecuteLoadQueryEvent(load)) => {
                return self.statement(&load.query(), &load.schema(), database, table);
            }
            Some(EventData::TableMapEvent(_)) => self.group = Group::Open,
            Some(EventData::XidEvent(_) | EventData::XaPrepareLogEvent(_)) => {
                self.group = Group::Outside;
            }
            Some(EventData::TransactionPayloadEvent(payload)) => {
                let size = unpacked_size(&payload);
                if size > self.max_unpacked {
                    return Err(too_large(&self.place(), size, self.max_unpacked));
                }
                let events = events_in(&payload, size).ok_or_else(|| {
                    unreadable(&format!(
                        "The compressed transaction at {} could not be unpacked",
                        self.place()
                    ))
                })?;
                self.payload = Some((self.at, events));
            }
            Some(EventData::RotateEvent(rotate)) => {
                let name = rotate.name().into_owned();
                if !name.is_empty() && name != self.file {
                    self.file = name;
                    self.complete = rotate.position();
                    self.at = rotate.position();
                } else {
                    // The server starts each stream by naming the file and position asked for.
                    self.at = before.max(rotate.position());
                }
                self.group = Group::Outside;
            }
            Some(EventData::IncidentEvent(_)) => {
                return Err(unreadable(&format!(
                    "The server reports at {} that changes are missing from its binary log",
                    self.place()
                )));
            }
            // Rows and loads in the forms of servers older than 5.0.
            Some(
                EventData::PreGaWriteRowsEvent(_)
                | EventData::PreGaUpdateRowsEvent(_)
                | EventData::PreGaDeleteRowsEvent(_)
                | EventData::LoadEvent(_)
                | EventData::NewLoadEvent(_)
                | EventData::CreateFileEvent(_)
                | EventData::ExecLoadEvent(_),
            ) => {
                return Err(unreadable(&format!(
                    "The event at {} is of type {kind}, which this version does not read",
                    self.place()
                )));
            }
            // None of these changes a row.
            Some(
                EventData::StartEventV3(_)
                | EventData::GtidEvent(_)
                | EventData::AnonymousGtidEvent(_)
                | EventData::StopEvent
                | EventData::IntvarEvent(_)
                | EventData::SlaveEvent
                | EventData::AppendBlockEvent(_)
                | EventData::DeleteFileEvent(_)
                | EventData::RandEvent(_)
                | EventData::UserVarEvent(_)
                | EventData::FormatDescriptionEvent(_)
                | EventData::BeginLoadQueryEvent(_)
                | EventData::HeartbeatEvent
                | EventData::IgnorableEvent(_)
                | EventData::RowsQueryEvent(_)
                | EventData::PreviousGtidsEvent(_)
                | EventData::TransactionContextEvent(_)
                | EventData::ViewChangeEvent(_),
            ) => {}
        }
        Ok(Change::Nothing)
    }

    /// A statement of the log: a transaction boundary, or a change written as text.
    fn statement<'a>(
        &mut self,
        statement: &str,
        default_database: &str,
        database: &str,
        table: &str,
    ) -> Result<Change<'a>, ExecutionError> {
        let effect = statements::effect(statement, default_database, database, table);
        match effect {
            Effect::Opens => self.group = Group::Open,
            Effect::Closes => self.group = Group::Outside,
            // Outside a `BEGIN`, a statement is a transaction of its own.
            _ if self.group == Group::Named => self.group = Group::Outside,
            _ => {}
        }
        match effect {
            Effect::Truncates => Ok(Change::Truncate),
            Effect::Changes => Err(unreadable(&format!(
                "A statement at {} may have changed {database}.{table} with no row events: a \
                 DROP, RENAME or partition change, or a session without binlog_format=ROW",
                self.place()
            ))),
            _ => Ok(Change::Nothing),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mysql_async::binlog::BinlogVersion;
    use mysql_async::binlog::events::FormatDescriptionEvent;

    const QUERY: u8 = 0x02;
    const ROTATE: u8 = 0x04;
    const XID: u8 = 0x10;
    const TABLE_MAP: u8 = 0x13;
    const WRITE_ROWS: u8 = 0x1e;
    const GTID: u8 = 0x22;
    const PAYLOAD: u8 = 0x28;
    const IGNORABLE: u16 = 0x80;

    /// An event of the wire: its header, then `body`, without a checksum.
    fn raw(kind: u8, log_pos: u32, flags: u16, body: &[u8]) -> Vec<u8> {
        let size = u32::try_from(HEADER_BYTES + body.len()).expect("a size");
        let mut bytes = vec![0; 4];
        bytes.push(kind);
        bytes.extend(1u32.to_le_bytes());
        bytes.extend(size.to_le_bytes());
        bytes.extend(log_pos.to_le_bytes());
        bytes.extend(flags.to_le_bytes());
        bytes.extend(body);
        bytes
    }

    fn event(kind: u8, log_pos: u32, flags: u16, body: &[u8]) -> Event {
        let format = FormatDescriptionEvent::new(BinlogVersion::Version4);
        Event::read(&format, raw(kind, log_pos, flags, body).as_slice()).expect("an event")
    }

    fn query(log_pos: u32, statement: &str) -> Event {
        let mut body = Vec::new();
        body.extend(7u32.to_le_bytes()); // thread
        body.extend(0u32.to_le_bytes()); // seconds
        body.push(4); // length of the database name
        body.extend(0u16.to_le_bytes()); // error
        body.extend(0u16.to_le_bytes()); // status variables
        body.extend(b"shop\0");
        body.extend(statement.as_bytes());
        event(QUERY, log_pos, 0, &body)
    }

    fn xid(log_pos: u32) -> Event {
        event(XID, log_pos, 0, &9u64.to_le_bytes())
    }

    /// The identifier of a transaction without a GTID.
    fn gtid(log_pos: u32) -> Event {
        let mut body = vec![0];
        body.extend([0; 16]);
        body.extend(0u64.to_le_bytes());
        event(GTID, log_pos, 0, &body)
    }

    /// A row of one `int` column written to the table of id 5.
    fn write_rows(log_pos: u32) -> Event {
        let mut body = vec![5, 0, 0, 0, 0, 0];
        body.extend(1u16.to_le_bytes()); // end of statement
        body.extend(2u16.to_le_bytes()); // no extra data
        body.push(1); // columns
        body.push(1); // the columns present
        body.push(0); // no null
        body.extend(4i32.to_le_bytes());
        event(WRITE_ROWS, log_pos, 0, &body)
    }

    /// A transaction packed as `inner`, which says it is compressed with zstd when `zstd` is.
    fn payload(log_pos: u32, zstd: bool, inner: &[u8]) -> Event {
        let length = u8::try_from(inner.len()).expect("a short payload");
        // Fields of type, length and value: the compression, the size unpacked, the size packed.
        let mut body = if zstd {
            vec![2, 1, 0]
        } else {
            vec![2, 3, 0xfc, 0xff, 0x00]
        };
        body.extend([3, 1, length, 1, 1, length, 0]);
        body.extend(inner);
        event(PAYLOAD, log_pos, 0, &body)
    }

    fn refused(result: Result<Change<'_>, ExecutionError>) -> String {
        match result {
            Err(ExecutionError::SourceRefused(refusal)) => {
                assert_eq!(refusal.code, LOG_UNREADABLE_CODE);
                refusal.detail
            }
            Ok(_) => panic!("passed"),
            Err(other) => panic!("another error: {other:?}"),
        }
    }

    fn take<'a>(reading: &mut LogReading, event: &'a Event) -> Change<'a> {
        reading.read(event, "shop", "orders").expect("read")
    }

    fn reading() -> LogReading {
        LogReading::new("binlog.000001".to_owned(), 100, 1024)
    }

    #[test]
    fn an_event_that_cannot_be_decoded_refuses_the_run() {
        let short = event(XID, 130, 0, &[1, 2]);
        let detail = refused(reading().read(&short, "shop", "orders"));
        assert!(detail.contains("binlog.000001:130"), "{detail}");
    }

    #[test]
    fn an_unknown_event_passes_only_when_it_may_be_ignored() {
        let mut log = reading();
        refused(log.read(&event(0x70, 130, 0, &[1]), "shop", "orders"));
        let mut log = reading();
        let ignorable = event(0x70, 130, IGNORABLE, &[1]);
        take(&mut log, &ignorable);
        assert_eq!(log.position(), ("binlog.000001", 130));
    }

    #[test]
    fn a_tagged_transaction_identifier_is_passed_without_being_read() {
        let mut log = reading();
        take(&mut log, &event(0x2a, 150, 0, &[1, 2]));
        assert_eq!(log.position().1, 100);
        take(&mut log, &query(220, "BEGIN"));
        take(&mut log, &xid(260));
        assert_eq!(log.position().1, 260);
    }

    #[test]
    fn a_row_event_without_a_table_map_is_refused() {
        let rows = write_rows(130);
        let mut log = reading();
        let Change::Rows(rows) = take(&mut log, &rows) else {
            panic!("not rows");
        };
        assert!(require_no_rows(&rows, &log.place()).is_err());
    }

    #[test]
    fn the_position_stays_at_the_end_of_the_last_complete_transaction() {
        let events = [
            gtid(150),
            query(200, "BEGIN"),
            event(TABLE_MAP, 230, 0, &table_map()),
            write_rows(260),
            xid(290),
            gtid(340),
            query(390, "BEGIN"),
            event(TABLE_MAP, 420, 0, &table_map()),
            write_rows(450),
        ];
        let mut log = reading();
        for (index, event) in events.iter().enumerate() {
            take(&mut log, event);
            // Only the commit of the first transaction completes one.
            let expected = if index < 4 { 100 } else { 290 };
            assert_eq!(log.position().1, expected, "event {index}");
        }
    }

    /// The table map of `shop.orders` as table 5, with one `int` column.
    fn table_map() -> Vec<u8> {
        let mut body = vec![5, 0, 0, 0, 0, 0];
        body.extend(1u16.to_le_bytes());
        body.extend(b"\x04shop\0\x06orders\0");
        body.extend([1, 3, 0, 0]); // one column, of type int, no metadata, none nullable
        body
    }

    #[test]
    fn a_statement_of_its_own_is_a_whole_transaction() {
        let mut log = reading();
        let events = [gtid(150), query(220, "ALTER TABLE orders ADD c INT")];
        for event in &events {
            take(&mut log, event);
        }
        assert_eq!(log.position().1, 220);
        let truncate = query(300, "TRUNCATE TABLE orders");
        assert!(matches!(take(&mut log, &truncate), Change::Truncate));
        assert_eq!(log.place(), "binlog.000001:300");
        let dropped = query(360, "DROP TABLE `orders` /* generated by server */");
        refused(log.read(&dropped, "shop", "orders"));
    }

    #[test]
    fn a_rotation_moves_to_the_start_of_the_next_file() {
        let mut log = reading();
        let mut body = 4u64.to_le_bytes().to_vec();
        body.extend(b"binlog.000002");
        take(&mut log, &event(ROTATE, 0, 0x20, &body));
        assert_eq!(log.position(), ("binlog.000002", 4));
        // An event the server makes up for the stream has no position of its own.
        take(&mut log, &event(0x70, 0, IGNORABLE, &[]));
        assert_eq!(log.position(), ("binlog.000002", 4));
    }

    #[test]
    fn a_packed_transaction_ends_where_the_event_that_packed_it_does() {
        let inner = [
            raw(XID, 0, 0, &9u64.to_le_bytes()),
            raw(XID, 0, 0, &9u64.to_le_bytes()),
        ];
        let mut log = reading();
        let first = gtid(150);
        take(&mut log, &first);
        let packed = payload(400, false, &inner.concat());
        take(&mut log, &packed);
        assert_eq!(log.position().1, 100);
        assert!(log.finish().is_err(), "its events are still to come");

        let format = FormatDescriptionEvent::new(BinlogVersion::Version4);
        let inner: Vec<Event> = inner
            .iter()
            .map(|bytes| Event::read(&format, bytes.as_slice()).expect("an inner event"))
            .collect();
        take(&mut log, &inner[0]);
        assert_eq!(
            (log.position().1, log.place().as_str()),
            (100, "binlog.000001:400")
        );
        take(&mut log, &inner[1]);
        assert_eq!(log.position().1, 400);
        log.finish().expect("complete");
    }

    #[test]
    fn a_payload_that_does_not_unpack_is_refused() {
        let inner = raw(XID, 0, 0, &9u64.to_le_bytes());
        // Bytes zstd cannot unpack, and bytes that are not a whole event.
        for (zstd, bytes) in [(true, &inner[..]), (false, &inner[..10])] {
            let packed = payload(400, zstd, bytes);
            refused(reading().read(&packed, "shop", "orders"));
        }
    }

    /// A compressed transaction is held to a limit of the run's own, whatever size the server
    /// says it has, and the refusal names the setting that raises it.
    #[test]
    fn a_compressed_transaction_is_held_to_the_limit_of_the_run() {
        let inner = raw(XID, 0, 0, &9u64.to_le_bytes());
        let size = u64::try_from(inner.len()).expect("a size");
        let packed = payload(400, false, &inner);
        let read = |max_unpacked: u64| {
            let mut log = LogReading::new("binlog.000001".to_owned(), 100, max_unpacked);
            log.read(&packed, "shop", "orders").map(|_| ())
        };
        assert!(read(size).is_ok(), "a transaction of the limit is read");
        let Err(ExecutionError::SourceRefused(refusal)) = read(size - 1) else {
            panic!("a transaction over the limit is refused");
        };
        assert_eq!(refusal.code, "CLY-RUN-BUDGET");
        for part in [
            "binlog.000001:400",
            &format!("{size} bytes"),
            "limits.max_total_bytes",
        ] {
            assert!(refusal.detail.contains(part), "{}", refusal.detail);
        }
    }

    #[test]
    fn the_limit_of_a_compressed_transaction_rises_with_the_pipeline() {
        let with = |total_bytes| {
            unpacked_limit(&Limits {
                total_bytes,
                ..Limits::default()
            })
        };
        let least = u64::try_from(MAX_OBJECT_DECODE_MEMORY_BYTES).expect("a size");
        assert_eq!(unpacked_limit(&Limits::default()), least);
        assert_eq!(with(MAX_OBJECT_DECODE_MEMORY_BYTES + 1), least + 1);
    }

    #[test]
    fn a_log_the_server_cannot_send_names_the_way_out() {
        let server = |code| {
            Error::Server(mysql_async::ServerError {
                code,
                message: "Could not find first log file name".into(),
                state: "HY000".into(),
            })
        };
        assert!(matches!(
            stream_error(&server(1236), "binlog.000001:4"),
            ExecutionError::SourceRefused(refusal)
                if refusal.code == LOG_UNREADABLE_CODE && refusal.detail.contains("server_id")
        ));
        assert!(matches!(
            stream_error(&server(1317), "binlog.000001:4"),
            ExecutionError::Http
        ));
    }
}
