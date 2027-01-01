use std::hash::Hash;

use firehawk::{
    BatchError, BatchOutcome, BatchResult, CreateManyStorage, Mutation, PatchManyStorage,
    RemoveManyStorage, ServiceReceipt, UpdateManyStorage, WriteTarget,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{MongoError, MongoStorage, MongoWriteSchema, plan, response::BulkReport};

impl<S> CreateManyStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn create_many(
        &self,
        inputs: Vec<S::Create>,
    ) -> BatchResult<ServiceReceipt<S>, MongoError> {
        self.write_many(inputs.into_iter().map(Mutation::Create).collect())
            .await
    }
}

impl<S> UpdateManyStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn update_many(
        &self,
        inputs: Vec<(WriteTarget<S::Id>, S::Update)>,
    ) -> BatchResult<ServiceReceipt<S>, MongoError> {
        self.write_many(
            inputs
                .into_iter()
                .map(|(target, input)| Mutation::Update { target, input })
                .collect(),
        )
        .await
    }
}

impl<S> PatchManyStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn patch_many(
        &self,
        inputs: Vec<(WriteTarget<S::Id>, S::Patch)>,
    ) -> BatchResult<ServiceReceipt<S>, MongoError> {
        self.write_many(
            inputs
                .into_iter()
                .map(|(target, input)| Mutation::Patch { target, input })
                .collect(),
        )
        .await
    }
}

impl<S> RemoveManyStorage<S> for MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn remove_many(
        &self,
        targets: Vec<WriteTarget<S::Id>>,
    ) -> BatchResult<ServiceReceipt<S>, MongoError> {
        self.write_many(targets.into_iter().map(Mutation::Remove).collect())
            .await
    }
}

impl<S> MongoStorage<S>
where
    S: MongoWriteSchema,
    S::Id: Serialize + DeserializeOwned + Clone + Eq + Hash,
    S::Data: Serialize + DeserializeOwned + Clone,
{
    async fn write_many(
        &self,
        mutations: Vec<Mutation<S>>,
    ) -> BatchResult<ServiceReceipt<S>, MongoError> {
        let count = mutations.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        let prepared = plan::prepare_batch::<S>(&self.collection.namespace(), mutations).map_err(
            |(_, error)| BatchError::Interrupted {
                error,
                outcomes: (0..count).map(|_| BatchOutcome::NotAttempted).collect(),
            },
        )?;
        let (specs, models): (Vec<_>, Vec<_>) = prepared.into_iter().unzip();
        let report = self.execute_bulk(models).await;
        let outcomes = self.resolve_writes(&specs, &report, None).await;
        if !report.interrupted()
            && outcomes.iter().all(|outcome| {
                matches!(
                    outcome,
                    BatchOutcome::Succeeded(_) | BatchOutcome::Failed(_)
                )
            })
        {
            Ok(outcomes
                .into_iter()
                .filter_map(|outcome| match outcome {
                    BatchOutcome::Succeeded(receipt) => Some(Ok(receipt)),
                    BatchOutcome::Failed(error) => Some(Err(error)),
                    _ => None,
                })
                .collect())
        } else {
            Err(BatchError::Interrupted {
                error: report.root_error(),
                outcomes,
            })
        }
    }
    pub(crate) async fn execute_bulk(
        &self,
        models: Vec<mongodb::options::WriteModel>,
    ) -> BulkReport {
        BulkReport::from_result(
            self.collection
                .client()
                .bulk_write(models)
                .ordered(false)
                .write_concern(self.collection.write_concern().cloned().unwrap_or_default())
                .verbose_results()
                .await,
        )
    }
}
