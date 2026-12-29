use firehawk::{Schema, SchemaService, ServiceRecord};
use mongodb::{
    IndexModel,
    bson::{self, Document, doc},
};
use serde::Serialize;

use crate::{MongoError, MongoQuery, MongoSchema, MongoWriteSchema};

impl<D: Schema> MongoSchema for SchemaService<D>
where
    D::Id: Clone + Serialize,
    D::Filter: Serialize,
{
    const COLLECTION: &'static str = D::METADATA.name;

    fn query(filter: D::Filter, (): (), after: Option<D::Id>) -> Result<MongoQuery, MongoError> {
        let mut query = Document::new();
        for (field, value) in bson::to_document(&filter)? {
            if !D::METADATA
                .fields
                .iter()
                .any(|metadata| metadata.channel && metadata.name == field)
            {
                return Err(MongoError::InvalidSchema(
                    "filter field is not a declared channel",
                ));
            }
            query.insert(format!("data.{field}"), doc! { "$eq": value });
        }
        if let Some(after) = after {
            query.insert("_id", doc! { "$gt": bson::to_bson(&after)? });
        }
        Ok(MongoQuery {
            filter: query,
            sort: doc! { "_id": 1 },
        })
    }

    fn cursor(record: &ServiceRecord<Self>) -> D::Id {
        record.id.clone()
    }

    fn indexes() -> Vec<IndexModel> {
        D::METADATA
            .channels
            .iter()
            .map(|channel| {
                let mut keys = Document::new();
                for field in *channel {
                    keys.insert(format!("data.{field}"), 1);
                }
                keys.insert("_id", 1);
                IndexModel::builder().keys(keys).build()
            })
            .collect()
    }
}

impl<D: Schema> MongoWriteSchema for SchemaService<D>
where
    D::Id: Clone + Serialize,
    D::Filter: Serialize,
    D::Update: Serialize,
    D::Patch: Serialize,
{
    const MUTABLE_FIELDS: &'static [&'static str] = D::MUTABLE_FIELDS;

    fn create_data(input: D::Create) -> D {
        D::create_data(input)
    }

    fn update_fields(input: D::Update) -> Result<Document, MongoError> {
        bson::to_document(&input).map_err(MongoError::from)
    }

    fn patch_fields(input: D::Patch) -> Result<Document, MongoError> {
        bson::to_document(&input).map_err(MongoError::from)
    }
}

#[cfg(test)]
mod tests {
    use firehawk::{Patch, Schema};
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Schema, Serialize, Deserialize)]
    #[firehawk(name = "cats", id = String, serde, channel = [cafe, room])]
    struct Cat {
        #[firehawk(immutable, channel)]
        cafe: Document,
        #[firehawk(immutable)]
        room: String,
        name: String,
        note: Option<String>,
    }

    type Cats = SchemaService<Cat>;

    #[test]
    fn generated_mapping_handles_literal_filters_and_nullable_patches() {
        let cafe = doc! { "$ne": "not a query operator" };
        let filter = CatFilter {
            cafe: Some(cafe.clone()),
            room: Some("room".into()),
        };
        let query = Cats::query(filter, (), Some("cursor".into())).expect("query");
        assert_eq!(
            query.filter,
            doc! { "data.cafe": { "$eq": cafe }, "data.room": { "$eq": "room" }, "_id": { "$gt": "cursor" } }
        );
        assert_eq!(query.sort, doc! { "_id": 1 });
        assert!(
            matches!(Cats::indexes().as_slice(), [single, compound] if single.keys == doc! { "data.cafe": 1, "_id": 1 } && compound.keys == doc! { "data.cafe": 1, "data.room": 1, "_id": 1 })
        );
        assert_eq!(Cats::MUTABLE_FIELDS, ["name", "note"]);
        assert_eq!(
            Cats::update_fields(CatUpdate {
                name: "Mochi".into(),
                note: None
            })
            .expect("update"),
            doc! { "name": "Mochi", "note": null }
        );
        assert_eq!(
            Cats::patch_fields(CatPatch {
                note: Patch::Set(None),
                ..CatPatch::default()
            })
            .expect("patch"),
            doc! { "note": null }
        );
    }
}
