use std::marker::PhantomData;

use crate::{Record, Service};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FieldMetadata {
    pub name: &'static str,
    /// Rust type spelling, not a wire schema.
    pub rust_type: &'static str,
    pub immutable: bool,
    pub supplied_on_create: bool,
    pub channel: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchemaMetadata {
    pub name: &'static str,
    pub id_type: &'static str,
    pub fields: &'static [FieldMetadata],
    pub channels: &'static [&'static [&'static str]],
}

/// Structural schema for generated inputs. Application-specific policies remain separate.
///
/// ```compile_fail
/// use firehawk::Schema;
/// #[derive(Schema)]
/// #[firehawk(name = "cats", id = String)]
/// struct Cat {
///     #[firehawk(immutable)]
///     owner: String,
///     name: String,
/// }
/// let _ = CatUpdate { owner: "other".into(), name: "Mochi".into() };
/// ```
/// ```compile_fail
/// use firehawk::Schema;
/// #[derive(Schema)]
/// #[firehawk(name = "cats", id = String)]
/// struct Cat {
///     #[firehawk(channel)]
///     name: String,
/// }
/// ```
pub trait Schema: Sized + Send + Sync {
    type Id: Send + Sync;
    type Create: Send + Sync;
    type Update: Send + Sync;
    type Patch: Send + Sync;
    type Filter: Send;

    const METADATA: SchemaMetadata;
    const MUTABLE_FIELDS: &'static [&'static str];

    fn create_data(input: Self::Create) -> Self;
}

/// Opt in with `#[firehawk(subscriptions)]` and mark each client-visible field with
/// `#[firehawk(project)]`. The generated default projection selects no data fields.
///
/// Channel keys are cloned for snapshot queries and compared by equality for live
/// routing. Selected values are cloned into the projected record.
pub trait SubscriptionSchema: Schema {
    type Channel: SubscriptionChannel<Self>;
    type Projection: Send + Sync;
    type Projected: Send;

    const PROJECTABLE_FIELDS: &'static [&'static str];

    fn project(&self, selection: &Self::Projection) -> Self::Projected;
}

pub enum SubscriptionScope<'a, D: Schema> {
    Id(&'a D::Id),
    Filter(D::Filter),
}

pub trait SubscriptionChannel<D: Schema>: Send + Sync {
    fn scope(&self) -> SubscriptionScope<'_, D>;
    fn matches(&self, record: &Record<D::Id, D>) -> bool;
}

/// Default service for a derived schema; define a custom Service for specialised contracts.
pub struct SchemaService<D>(PhantomData<fn() -> D>);

impl<D: Schema> Service for SchemaService<D> {
    type Id = D::Id;
    type Data = D;
    type Create = D::Create;
    type Update = D::Update;
    type Patch = D::Patch;
    type Filter = D::Filter;
    type Order = ();
    type Cursor = D::Id;

    fn schema_metadata() -> Option<SchemaMetadata> {
        Some(D::METADATA)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NonEmptyString, Patch};

    #[derive(crate::Schema)]
    #[firehawk(name = "cats", id = NonEmptyString)]
    struct Cat {
        #[firehawk(immutable, channel)]
        cafe: NonEmptyString,
        name: NonEmptyString,
        #[firehawk(create_with = initial_note)]
        note: Option<String>,
    }

    const fn initial_note() -> Option<String> {
        None
    }

    #[test]
    fn derived_inputs_preserve_immutable_and_server_initialised_fields() {
        let cafe = NonEmptyString::new("cafe").expect("cafe");
        let name = NonEmptyString::new("Mochi").expect("name");
        let data = Cat::create_data(CatCreate {
            cafe: cafe.clone(),
            name: name.clone(),
        });
        assert_eq!(data.cafe, cafe);
        assert_eq!(data.name, name);
        assert_eq!(data.note, None);
        let update = CatUpdate {
            name,
            note: Some("nap".into()),
        };
        assert_eq!(update.name.as_str(), "Mochi");
        assert_eq!(update.note.as_deref(), Some("nap"));
        let patch = CatPatch::default();
        assert_eq!(patch.name, Patch::Unchanged);
        assert_eq!(patch.note, Patch::Unchanged);
        assert_eq!(CatFilter::default().cafe, None);
        assert_eq!(Cat::MUTABLE_FIELDS, ["name", "note"]);
        let metadata = SchemaService::<Cat>::schema_metadata().expect("metadata");
        assert_eq!(metadata.name, "cats");
        assert!(
            metadata
                .fields
                .iter()
                .any(|field| field.name == "cafe" && field.immutable && field.channel)
        );
        assert!(
            metadata
                .fields
                .iter()
                .any(|field| field.name == "note" && !field.supplied_on_create)
        );
    }

    #[cfg(feature = "serde")]
    #[test]
    fn serde_inputs_distinguish_missing_null_and_set_and_reject_immutable_fields() {
        use serde_json::{from_str, json, to_value};

        #[derive(crate::Schema)]
        #[firehawk(name = "rooms", id = String, serde)]
        struct Room {
            #[firehawk(immutable, channel)]
            owner: Option<String>,
            note: Option<String>,
        }

        let create: RoomCreate = from_str(r#"{"owner":null,"note":null}"#).expect("explicit nulls");
        let data = Room::create_data(create);
        assert_eq!(data.owner, None);
        assert_eq!(data.note, None);
        assert!(from_str::<RoomCreate>(r#"{"note":null}"#).is_err());
        assert!(from_str::<RoomUpdate>("{}").is_err());
        assert!(from_str::<RoomUpdate>(r#"{"owner":"someone","note":null}"#).is_err());
        assert!(from_str::<RoomPatch>(r#"{"owner":"someone"}"#).is_err());
        let omitted: RoomPatch = from_str("{}").expect("omitted");
        assert_eq!(omitted.note, Patch::Unchanged);
        assert_eq!(to_value(omitted).expect("serialize omitted"), json!({}));
        let clear: RoomPatch = from_str(r#"{"note":null}"#).expect("clear");
        assert_eq!(clear.note, Patch::Set(None));
        assert_eq!(
            to_value(clear).expect("serialize clear"),
            json!({"note": null})
        );
        let set: RoomPatch = from_str(r#"{"note":"hello"}"#).expect("set");
        assert_eq!(set.note, Patch::Set(Some("hello".into())));
        let filter: RoomFilter = from_str(r#"{"owner":null}"#).expect("null filter");
        assert_eq!(filter.owner, Some(None));
        assert_eq!(
            to_value(filter).expect("serialize filter"),
            json!({"owner":null})
        );
        assert_eq!(from_str::<RoomFilter>("{}").expect("all").owner, None);
    }
    #[cfg(feature = "serde")]
    #[test]
    fn generated_wire_types_reject_undeclared_fields_and_preserve_selected_nulls() {
        use serde_json::{from_str, json, to_value};

        #[derive(crate::Schema)]
        #[firehawk(name = "rooms", id = String, serde, subscriptions, channel = [owner, floor])]
        struct Room {
            #[firehawk(immutable, channel)]
            owner: Option<String>,
            #[firehawk(immutable)]
            floor: u32,
            #[firehawk(project)]
            note: Option<String>,
            secret: String,
        }

        let channel: RoomChannel =
            from_str(r#"{"channel":"by_owner_and_floor","key":{"owner":"player","floor":2}}"#)
                .expect("compound channel");
        assert!(matches!(channel.scope(), SubscriptionScope::Filter(filter)
            if filter.owner.as_ref().and_then(Option::as_deref) == Some("player") && filter.floor == Some(2)));
        assert!(from_str::<RoomChannel>(r#"{"channel":"by_floor","key":{"floor":2}}"#).is_err());
        assert!(
            from_str::<RoomChannel>(r#"{"channel":"by_owner_and_floor","key":{"owner":"player"}}"#)
                .is_err()
        );
        assert!(from_str::<RoomChannel>(r#"{"channel":"by_owner","key":{}}"#).is_err());
        let nullable: RoomChannel = from_str(r#"{"channel":"by_owner","key":{"owner":null}}"#)
            .expect("explicit nullable key");
        assert!(
            matches!(nullable.scope(), SubscriptionScope::Filter(filter) if filter.owner == Some(None))
        );
        assert!(from_str::<RoomProjection>(r#"{"secret":true}"#).is_err());
        let room = Room {
            owner: Some("player".into()),
            floor: 2,
            note: None,
            secret: "hidden".into(),
        };
        assert_eq!(room.secret, "hidden");
        assert_eq!(Room::PROJECTABLE_FIELDS, ["note"]);
        assert_eq!(
            to_value(room.project(&RoomProjection::default())).expect("empty projection"),
            json!({})
        );
        assert_eq!(
            to_value(room.project(&RoomProjection { note: true })).expect("selected null"),
            json!({"note":null})
        );
    }
}
