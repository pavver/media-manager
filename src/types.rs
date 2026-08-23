use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MediaCategory {
    Image,
    Video,
    Music,
    Voice,
    VideoNote,
    Sticker,
    VideoSticker,
    Document,
    Other,
}

impl MediaCategory {
    pub fn to_u8(&self) -> u8 {
        match self {
            Self::Image => 1,
            Self::Video => 2,
            Self::Music => 3,
            Self::Voice => 4,
            Self::VideoNote => 5,
            Self::Sticker => 6,
            Self::VideoSticker => 7,
            Self::Document => 8,
            Self::Other => 9,
        }
    }

    pub fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Image,
            2 => Self::Video,
            3 => Self::Music,
            4 => Self::Voice,
            5 => Self::VideoNote,
            6 => Self::Sticker,
            7 => Self::VideoSticker,
            8 => Self::Document,
            _ => Self::Other,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MediaSourceType {
    Chat,
    Channel,
    Group,
    Camera,
    System,
    Other,
}

impl MediaSourceType {
    pub fn to_u8(&self) -> u8 {
        match self {
            Self::Chat => 1,
            Self::Channel => 2,
            Self::Group => 3,
            Self::Camera => 4,
            Self::System => 5,
            Self::Other => 6,
        }
    }

    pub fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Chat,
            2 => Self::Channel,
            3 => Self::Group,
            4 => Self::Camera,
            5 => Self::System,
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Debug)]
pub enum DownloadCommand {
    Stop,
    SeekPriority(u64),
}

#[derive(Clone, Debug)]
pub enum DownloadEvent {
    Progress {
        file_id: String,
        loaded_bytes: u64,
        total_bytes: u64,
        bytes_per_second: u64,
    },
    Completed {
        file_id: String,
        file_path: String,
    },
    Failed {
        file_id: String,
        error: String,
    },
}

pub trait MediaDownloadCallback: Send + Sync + 'static {
    fn on_download_event(&self, event: DownloadEvent);
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct MediaCacheEntry {
    pub file_id: String,
    pub url: Option<String>,
    pub file_path: String,
    pub total_size: u64,
    pub category: MediaCategory,
    pub source_type: MediaSourceType,
    pub source_id: Option<String>,
    pub created_at: u64,
    pub last_accessed_at: u64,
    pub keep_forever: bool,
    pub is_fully_loaded: bool,
    pub is_recording: bool,
    pub meta_json: Option<String>,
    pub loaded_ranges: Vec<(u64, u64)>,
}

pub fn merge_ranges(ranges: &mut Vec<(u64, u64)>, new_range: (u64, u64)) {
    ranges.push(new_range);
    ranges.sort_by_key(|r| r.0);
    let mut merged = Vec::new();
    if ranges.is_empty() {
        return;
    }
    let mut current = ranges[0];
    for &next in ranges.iter().skip(1) {
        if next.0 <= current.1 {
            current.1 = std::cmp::max(current.1, next.1);
        } else {
            merged.push(current);
            current = next;
        }
    }
    merged.push(current);
    *ranges = merged;
}

pub fn is_byte_loaded(ranges: &[(u64, u64)], offset: u64) -> bool {
    for &(start, end) in ranges {
        if offset >= start && offset < end {
            return true;
        }
    }
    false
}

pub fn get_available_bytes_from(ranges: &[(u64, u64)], offset: u64) -> u64 {
    for &(start, end) in ranges {
        if offset >= start && offset < end {
            return end - offset;
        }
    }
    0
}
