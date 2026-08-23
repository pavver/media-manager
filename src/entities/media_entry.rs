use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "media_entries")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false, column_type = "Text")]
    pub file_id: String,
    #[sea_orm(column_type = "Text", nullable)]
    pub url: Option<String>,
    #[sea_orm(column_type = "Text")]
    pub file_path: String,
    pub total_size: i64,
    pub category: u8,
    pub source_type: u8,
    #[sea_orm(column_type = "Text", nullable)]
    pub source_id: Option<String>,
    pub created_at: i64,
    pub last_accessed_at: i64,
    pub keep_forever: bool,
    pub is_fully_loaded: bool,
    #[sea_orm(default_value = "false")]
    pub is_recording: bool,
    #[sea_orm(column_type = "Text", nullable)]
    pub meta_json: Option<String>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(has_many = "super::loaded_range::Entity")]
    LoadedRange,
}

impl Related<super::loaded_range::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::LoadedRange.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
