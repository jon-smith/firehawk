use firehawk::{Error, Mutation, WriteTarget};
use mongodb::{
    Namespace,
    options::{DeleteOneModel, InsertOneModel, UpdateOneModel, WriteModel},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    MongoError, MongoWriteSchema,
    write::{mutation, mutation_filter, prepare_create, replacement_fields, target_filter},
};

#[derive(Clone, Copy)]
pub enum WriteKind {
    Insert,
    Update,
    Delete,
}

pub struct WriteSpec<Id> {
    pub target: WriteTarget<Id>,
    pub kind: WriteKind,
}

pub type PreparedWrite<Id> = (WriteSpec<Id>, WriteModel);
pub type PreparationError = (usize, Error<MongoError>);

pub fn prepare_batch<S>(
    namespace: &Namespace,
    mutations: Vec<Mutation<S>>,
) -> Result<Vec<PreparedWrite<S::Id>>, PreparationError>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned,
    S::Data: Serialize,
{
    mutations
        .into_iter()
        .enumerate()
        .map(|(index, operation)| {
            prepare::<S>(namespace.clone(), operation).map_err(|error| (index, error))
        })
        .collect()
}

fn prepare<S>(
    namespace: Namespace,
    operation: Mutation<S>,
) -> Result<PreparedWrite<S::Id>, Error<MongoError>>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned,
    S::Data: Serialize,
{
    match operation {
        Mutation::Create(input) => {
            let (record, document) = prepare_create::<S>(input)?;
            let spec = WriteSpec {
                target: record.id.into(),
                kind: WriteKind::Insert,
            };
            let model = InsertOneModel::builder()
                .namespace(namespace)
                .document(document)
                .build();
            Ok((spec, model.into()))
        }
        Mutation::Update { target, input } => {
            let fields = replacement_fields::<S>(input)?;
            let update = mutation(fields, S::MUTABLE_FIELDS)?;
            prepare_update(namespace, target, update)
        }
        Mutation::Patch { target, input } => {
            let fields = S::patch_fields(input).map_err(Error::Storage)?;
            let update = mutation(fields, S::MUTABLE_FIELDS)?;
            prepare_update(namespace, target, update)
        }
        Mutation::Remove(target) => {
            let model = DeleteOneModel::builder()
                .namespace(namespace)
                .filter(target_filter(&target)?)
                .build();
            Ok((
                WriteSpec {
                    target,
                    kind: WriteKind::Delete,
                },
                model.into(),
            ))
        }
    }
}

fn prepare_update<Id: Serialize>(
    namespace: Namespace,
    target: WriteTarget<Id>,
    update: mongodb::bson::Document,
) -> Result<PreparedWrite<Id>, Error<MongoError>> {
    let model = UpdateOneModel::builder()
        .namespace(namespace)
        .filter(mutation_filter(&target)?)
        .update(update)
        .build();
    Ok((
        WriteSpec {
            target,
            kind: WriteKind::Update,
        },
        model.into(),
    ))
}
