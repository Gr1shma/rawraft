#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Response {
    Value(Option<Vec<u8>>),
    Stored,
    Deleted {
        existed: bool,
    },
    Cas {
        success: bool,
        current: Option<Vec<u8>>,
    },
}
