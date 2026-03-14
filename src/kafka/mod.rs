mod consumer;
mod tracker;

pub(crate) use consumer::create_consumer;
pub(crate) use consumer::run_consumer_loop;
pub(crate) use tracker::OffsetTracker;
pub(crate) use tracker::TrackerMessage;

#[derive(Debug)]
pub struct DocumentEvent {
    pub document_id: String,
    pub payload: Vec<u8>,
    pub partition: i32,
    pub offset: i64,
}
