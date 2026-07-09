use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "loaded_ranges")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false, column_type = "Text")]
    pub file_id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub start_offset: i64,
    pub end_offset: i64,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "super::media_entry::Entity",
        from = "Column::FileId",
        to = "super::media_entry::Column::FileId",
        on_update = "NoAction",
        on_delete = "Cascade"
    )]
    MediaEntry,
}

impl Related<super::media_entry::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::MediaEntry.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
