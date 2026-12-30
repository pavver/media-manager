//! The database side of the store: every query lives here. Rows whose deletion has begun are
//! hidden from every read except [`Index::deleting`].

use super::entity::{file, setting};
use crate::error::Error;
use crate::ranges::RangeSet;
use crate::source::Headers;
use crate::types::{Category, CopyKind, FileAttrs, FileId, FileInfo, FileState, Origin, Ownership};
use sea_orm::{
    ActiveModelTrait, ActiveValue::Set, ColumnTrait, Condition, ConnectionTrait,
    DatabaseConnection, DbBackend, EntityTrait, QueryFilter, QueryOrder, QuerySelect, Schema,
    TransactionTrait,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::path::PathBuf;

const SCHEMA_VERSION: &str = "2";
/// Ids in one `IN (...)`, below the parameter limit of every database.
const IDS_PER_QUERY: usize = 500;

/// Which files to list, newest first. Unset fields do not narrow the list.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListQuery {
    pub namespace: Option<String>,
    pub owner: Option<String>,
    pub category: Option<Category>,
    pub parent: Option<FileId>,
    pub offset: u64,
    pub limit: Option<u64>,
}

/// A file as the index knows it. The ranges of a complete file are the whole file.
#[derive(Clone)]
pub(super) struct Record {
    pub info: FileInfo,
    pub ranges: RangeSet,
    /// Kept out of `FileInfo`, which applications print and pass on.
    pub headers: Headers,
}

/// What a writer or a download has achieved, saved in one step.
pub(super) struct Progress<'a> {
    pub ranges: &'a RangeSet,
    pub size: Option<u64>,
    pub state: FileState,
    pub last_error: Option<&'a str>,
    pub interrupted: bool,
}

/// What the source says about the content.
pub(super) struct Content<'a> {
    pub size: Option<u64>,
    pub version: Option<&'a str>,
    pub mime: Option<&'a str>,
    pub category: &'a Category,
}

pub(super) struct Index {
    db: DatabaseConnection,
    /// Turns an id into the path of a managed file.
    files_dir: PathBuf,
}

impl Index {
    pub async fn open(db: DatabaseConnection, files_dir: PathBuf) -> Result<Self, Error> {
        let index = Self { db, files_dir };
        index.create_tables().await?;
        match index.setting("schema_version").await? {
            None => index.set_setting("schema_version", SCHEMA_VERSION).await?,
            Some(version) if version == SCHEMA_VERSION => {}
            Some(version) => {
                return Err(Error::OtherSchema {
                    found: version,
                    needed: SCHEMA_VERSION,
                });
            }
        }
        Ok(index)
    }

    async fn create_tables(&self) -> Result<(), Error> {
        let backend = self.db.get_database_backend();
        let schema = Schema::new(backend);
        let mut settings = schema.create_table_from_entity(setting::Entity);
        self.db.execute(settings.if_not_exists()).await?;
        // MySQL has no CREATE INDEX IF NOT EXISTS, so there the indexes come with the table.
        if backend == DbBackend::MySql {
            let mut files = schema.create_table_with_index_from_entity(file::Entity);
            // Its usual collation takes "a" and "A" for one, and a URL is not like that.
            files.character_set("utf8mb4").collate("utf8mb4_bin");
            self.db.execute(files.if_not_exists()).await?;
            return Ok(());
        }
        let mut files = schema.create_table_from_entity(file::Entity);
        self.db.execute(files.if_not_exists()).await?;
        for mut index in schema.create_index_from_entity(file::Entity) {
            self.db.execute(index.if_not_exists()).await?;
        }
        Ok(())
    }

    pub async fn setting(&self, name: &str) -> Result<Option<String>, Error> {
        let row = setting::Entity::find_by_id(name).one(&self.db).await?;
        Ok(row.map(|row| row.value))
    }

    pub async fn set_setting(&self, name: &str, value: &str) -> Result<(), Error> {
        let row = setting::ActiveModel {
            name: Set(name.to_owned()),
            value: Set(value.to_owned()),
        };
        row.insert(&self.db).await?;
        Ok(())
    }

    pub async fn insert(&self, record: &Record) -> Result<(), Error> {
        file::Entity::insert(to_row(record)?)
            .exec_without_returning(&self.db)
            .await?;
        Ok(())
    }

    pub async fn get(&self, id: FileId) -> Result<Record, Error> {
        let row = file::Entity::find_by_id(id.0)
            .filter(file::Column::Deleting.eq(false))
            .one(&self.db)
            .await?
            .ok_or(Error::NotFound)?;
        self.to_record(row)
    }

    pub async fn find_origin(
        &self,
        namespace: &str,
        origin: &Origin,
    ) -> Result<Option<FileId>, Error> {
        let id = file::Entity::find()
            .select_only()
            .column(file::Column::Id)
            .filter(file::Column::Deleting.eq(false))
            .filter(file::Column::Namespace.eq(namespace))
            .filter(file::Column::OriginSource.eq(origin.source.as_str()))
            .filter(file::Column::OriginKey.eq(origin.key.as_str()))
            .into_tuple::<uuid::Uuid>()
            .one(&self.db)
            .await?;
        Ok(id.map(FileId))
    }

    pub async fn list(&self, query: &ListQuery) -> Result<Vec<Record>, Error> {
        let mut select = file::Entity::find().filter(file::Column::Deleting.eq(false));
        if let Some(namespace) = &query.namespace {
            select = select.filter(file::Column::Namespace.eq(namespace.as_str()));
        }
        if let Some(owner) = &query.owner {
            select = select.filter(file::Column::Owner.eq(owner.as_str()));
        }
        if let Some(category) = &query.category {
            select = select.filter(file::Column::Category.eq(to_json(category)?));
        }
        if let Some(parent) = query.parent {
            select = select.filter(file::Column::Parent.eq(parent.0));
        }
        // MySQL and SQLite accept OFFSET only after LIMIT.
        let limit = query.limit.unwrap_or(i64::MAX as u64);
        let rows = select
            .order_by_desc(file::Column::CreatedAt)
            .order_by_desc(file::Column::Id)
            .offset(query.offset)
            .limit(limit)
            .all(&self.db)
            .await?;
        rows.into_iter().map(|row| self.to_record(row)).collect()
    }

    /// The file and everything derived from it, the file first.
    pub async fn group(&self, id: FileId) -> Result<Vec<Record>, Error> {
        let mut group = vec![self.get(id).await?];
        let mut parents = vec![id.0];
        while !parents.is_empty() {
            let mut next = Vec::new();
            for some in parents.chunks(IDS_PER_QUERY) {
                let rows = file::Entity::find()
                    .filter(file::Column::Deleting.eq(false))
                    .filter(file::Column::Parent.is_in(some.iter().copied()))
                    .all(&self.db)
                    .await?;
                for row in rows {
                    next.push(row.id);
                    group.push(self.to_record(row)?);
                }
            }
            parents = next;
        }
        Ok(group)
    }

    /// Mark all of them in one transaction: from here on the deletion only goes forward.
    pub async fn begin_delete(&self, ids: &[FileId]) -> Result<(), Error> {
        let row = file::ActiveModel {
            deleting: Set(true),
            ..Default::default()
        };
        self.update_all(ids, row).await
    }

    pub async fn set_all_locked(&self, ids: &[FileId], locked: bool) -> Result<(), Error> {
        let row = file::ActiveModel {
            locked: Set(locked),
            ..Default::default()
        };
        self.update_all(ids, row).await
    }

    pub async fn set_all_consumed(&self, ids: &[FileId], at: Option<i64>) -> Result<(), Error> {
        let row = file::ActiveModel {
            consumed_at: Set(at),
            ..Default::default()
        };
        self.update_all(ids, row).await
    }

    /// Change all of them or none. Those deleted meanwhile are left out.
    async fn update_all(&self, ids: &[FileId], row: file::ActiveModel) -> Result<(), Error> {
        let tx = self.db.begin().await?;
        for some in ids.chunks(IDS_PER_QUERY) {
            file::Entity::update_many()
                .set(row.clone())
                .filter(file::Column::Id.is_in(some.iter().map(|id| id.0)))
                .filter(file::Column::Deleting.eq(false))
                .exec(&tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn deleting(&self) -> Result<Vec<Record>, Error> {
        let rows = file::Entity::find()
            .filter(file::Column::Deleting.eq(true))
            .all(&self.db)
            .await?;
        rows.into_iter().map(|row| self.to_record(row)).collect()
    }

    pub async fn forget(&self, id: FileId) -> Result<(), Error> {
        file::Entity::delete_by_id(id.0).exec(&self.db).await?;
        Ok(())
    }

    /// Save what is on the disk. [`Error::Removed`] when the file has been deleted meanwhile.
    pub async fn save_progress(&self, id: FileId, progress: &Progress<'_>) -> Result<(), Error> {
        let row = file::ActiveModel {
            size: Set(progress.size.map(to_db_size).transpose()?),
            state: Set(state_to_db(progress.state)),
            ranges: Set(ranges_to_db(progress.state, progress.ranges)?),
            last_error: Set(progress.last_error.map(str::to_owned)),
            interrupted: Set(progress.interrupted),
            ..Default::default()
        };
        self.update(id, row).await
    }

    pub async fn save_content(&self, id: FileId, content: &Content<'_>) -> Result<(), Error> {
        let row = file::ActiveModel {
            size: Set(content.size.map(to_db_size).transpose()?),
            version: Set(content.version.map(str::to_owned)),
            mime: Set(content.mime.map(str::to_owned)),
            category: Set(to_json(content.category)?),
            ..Default::default()
        };
        self.update(id, row).await
    }

    pub async fn set_headers(&self, id: FileId, headers: &Headers) -> Result<(), Error> {
        let row = file::ActiveModel {
            headers: Set(headers_to_db(headers)?),
            ..Default::default()
        };
        self.update(id, row).await
    }

    pub async fn set_locked(&self, id: FileId, locked: bool) -> Result<(), Error> {
        let row = file::ActiveModel {
            locked: Set(locked),
            ..Default::default()
        };
        self.update(id, row).await
    }

    pub async fn set_copy_kind(&self, id: FileId, copy: CopyKind) -> Result<(), Error> {
        let row = file::ActiveModel {
            sole_copy: Set(copy == CopyKind::Sole),
            ..Default::default()
        };
        self.update(id, row).await
    }

    pub async fn touch(&self, id: FileId, accessed_at: i64) -> Result<(), Error> {
        let row = file::ActiveModel {
            accessed_at: Set(accessed_at),
            ..Default::default()
        };
        self.update(id, row).await
    }

    pub async fn set_consumed(&self, id: FileId, at: Option<i64>) -> Result<(), Error> {
        let row = file::ActiveModel {
            consumed_at: Set(at),
            ..Default::default()
        };
        self.update(id, row).await
    }

    async fn update(&self, id: FileId, row: file::ActiveModel) -> Result<(), Error> {
        let live = Condition::all()
            .add(file::Column::Id.eq(id.0))
            .add(file::Column::Deleting.eq(false));
        let done = file::Entity::update_many()
            .set(row)
            .filter(live.clone())
            .exec(&self.db)
            .await?;
        // MySQL does not count a row that already held these values.
        if done.rows_affected == 0
            && file::Entity::find()
                .filter(live)
                .one(&self.db)
                .await?
                .is_none()
        {
            return Err(Error::Removed);
        }
        Ok(())
    }

    pub fn managed_path(&self, id: FileId) -> PathBuf {
        let name = id.to_string();
        self.files_dir.join(&name[..2]).join(name)
    }

    fn to_record(&self, row: file::Model) -> Result<Record, Error> {
        let id = FileId(row.id);
        let size = row.size.map(|size| size as u64);
        let state = state_from_db(row.state)?;
        let ranges = match (&row.ranges, state, size) {
            (Some(ranges), _, _) => from_json(ranges)?,
            (None, FileState::Complete, Some(size)) => RangeSet::full(size),
            _ => RangeSet::default(),
        };
        let origin = match (row.origin_source, row.origin_key) {
            (Some(source), Some(key)) => Some(Origin { source, key }),
            _ => None,
        };
        let (ownership, path) = match row.external_path {
            Some(path) => (Ownership::External, PathBuf::from(path)),
            None => (Ownership::Managed, self.managed_path(id)),
        };
        let info = FileInfo {
            id,
            attrs: FileAttrs {
                namespace: row.namespace,
                owner: row.owner,
                parent: row.parent.map(FileId),
                name: row.name,
                category: from_json(&row.category)?,
                mime: row.mime,
                tags: from_json(&row.tags)?,
                meta: from_json(&row.meta)?,
            },
            origin,
            version: row.version,
            ownership,
            path,
            locked: row.locked,
            sole_copy: row.sole_copy,
            size,
            loaded: ranges.total(),
            state,
            last_error: row.last_error,
            interrupted: row.interrupted,
            created_at: row.created_at,
            accessed_at: row.accessed_at,
            consumed_at: row.consumed_at,
        };
        let headers = match &row.headers {
            Some(headers) => from_json(headers)?,
            None => Headers::default(),
        };
        Ok(Record {
            info,
            ranges,
            headers,
        })
    }
}

fn to_row(record: &Record) -> Result<file::ActiveModel, Error> {
    let info = &record.info;
    let external_path = match info.ownership {
        Ownership::Managed => None,
        Ownership::External => Some(
            info.path
                .to_str()
                .ok_or_else(|| Error::Corrupt(format!("{:?} is not UTF-8", info.path)))?
                .to_owned(),
        ),
    };
    let attrs = &info.attrs;
    Ok(file::ActiveModel {
        id: Set(info.id.0),
        namespace: Set(attrs.namespace.clone()),
        owner: Set(attrs.owner.clone()),
        parent: Set(attrs.parent.map(|id| id.0)),
        name: Set(attrs.name.clone()),
        category: Set(to_json(&attrs.category)?),
        mime: Set(attrs.mime.clone()),
        tags: Set(to_json(&attrs.tags)?),
        meta: Set(to_json(&attrs.meta)?),
        origin_source: Set(info.origin.as_ref().map(|o| o.source.clone())),
        origin_key: Set(info.origin.as_ref().map(|o| o.key.clone())),
        headers: Set(headers_to_db(&record.headers)?),
        version: Set(info.version.clone()),
        external_path: Set(external_path),
        locked: Set(info.locked),
        sole_copy: Set(info.sole_copy),
        size: Set(info.size.map(to_db_size).transpose()?),
        state: Set(state_to_db(info.state)),
        deleting: Set(false),
        last_error: Set(info.last_error.clone()),
        interrupted: Set(info.interrupted),
        ranges: Set(ranges_to_db(info.state, &record.ranges)?),
        created_at: Set(info.created_at),
        accessed_at: Set(info.accessed_at),
        consumed_at: Set(info.consumed_at),
    })
}

fn headers_to_db(headers: &Headers) -> Result<Option<String>, Error> {
    let some = Some(headers).filter(|headers| !headers.is_empty());
    some.map(to_json).transpose()
}

fn ranges_to_db(state: FileState, ranges: &RangeSet) -> Result<Option<String>, Error> {
    match state {
        FileState::Complete | FileState::Missing => Ok(None),
        FileState::Partial | FileState::Recording | FileState::Failed => to_json(ranges).map(Some),
    }
}

fn to_db_size(size: u64) -> Result<i64, Error> {
    i64::try_from(size).map_err(|_| Error::TooLarge(size))
}

fn state_to_db(state: FileState) -> i16 {
    match state {
        FileState::Partial => 0,
        FileState::Recording => 1,
        FileState::Complete => 2,
        FileState::Failed => 3,
        FileState::Missing => 4,
    }
}

fn state_from_db(number: i16) -> Result<FileState, Error> {
    Ok(match number {
        0 => FileState::Partial,
        1 => FileState::Recording,
        2 => FileState::Complete,
        3 => FileState::Failed,
        4 => FileState::Missing,
        other => return Err(Error::Corrupt(format!("unknown file state {other}"))),
    })
}

fn to_json<T: Serialize>(value: &T) -> Result<String, Error> {
    serde_json::to_string(value).map_err(|e| Error::Corrupt(e.to_string()))
}

fn from_json<T: DeserializeOwned>(text: &str) -> Result<T, Error> {
    serde_json::from_str(text).map_err(|e| Error::Corrupt(e.to_string()))
}
