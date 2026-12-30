//! Tables of the index: one row per file, and the identity of the store.

pub(super) mod file {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "media_files")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: Uuid,
        #[sea_orm(indexed)]
        pub namespace: String,
        #[sea_orm(indexed)]
        pub owner: Option<String>,
        #[sea_orm(indexed)]
        pub parent: Option<Uuid>,
        #[sea_orm(column_type = "Text", nullable)]
        pub name: Option<String>,
        /// JSON of `Category`.
        pub category: String,
        pub mime: Option<String>,
        /// JSON list.
        #[sea_orm(column_type = "Text")]
        pub tags: String,
        /// JSON of the application.
        #[sea_orm(column_type = "Text")]
        pub meta: String,
        pub origin_source: Option<String>,
        #[sea_orm(column_type = "Text", nullable)]
        pub origin_key: Option<String>,
        #[sea_orm(column_type = "Text", nullable)]
        pub version: Option<String>,
        /// JSON of the headers to send to the source.
        #[sea_orm(column_type = "Text", nullable)]
        pub headers: Option<String>,
        /// Set for an external file; a managed one lies where its id says.
        #[sea_orm(column_type = "Text", nullable)]
        pub external_path: Option<String>,
        pub locked: bool,
        pub sole_copy: bool,
        pub size: Option<i64>,
        /// Number from `state_to_db`.
        #[sea_orm(indexed)]
        pub state: i16,
        /// The deletion has begun and must be carried through.
        #[sea_orm(indexed)]
        pub deleting: bool,
        #[sea_orm(column_type = "Text", nullable)]
        pub last_error: Option<String>,
        pub interrupted: bool,
        /// JSON of the ranges on the disk; `None` for a complete file.
        #[sea_orm(column_type = "Text", nullable)]
        pub ranges: Option<String>,
        pub created_at: i64,
        pub accessed_at: i64,
        pub consumed_at: Option<i64>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod setting {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "media_store")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub name: String,
        pub value: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}
