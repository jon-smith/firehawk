mod support;

use support::ready;

use std::{
    convert::Infallible,
    future::{Future, ready as immediate},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use firehawk::{
    BatchError, BatchOutcome, BatchResult, CreateStorage, Error, PatchStorage, Query, Service,
    ServiceEngine, ServicePage, ServiceRecord, Storage, UpdateStorage, ValidationError,
};

enum TestWritePolicy {
    Allow,
    Reject,
}

impl TestWritePolicy {
    fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Allow => Ok(()),
            Self::Reject => Err(ValidationError("rejected by test policy".into())),
        }
    }
}

struct ValidationFixture;

impl Service for ValidationFixture {
    type Id = ();
    type Data = ();
    type Create = TestWritePolicy;
    type Update = TestWritePolicy;
    type Patch = TestWritePolicy;
    type Filter = ();
    type Order = ();
    type Cursor = ();

    fn validate_create(input: &TestWritePolicy) -> Result<(), ValidationError> {
        input.validate()
    }

    fn validate_update(input: &TestWritePolicy) -> Result<(), ValidationError> {
        input.validate()
    }

    fn validate_patch(input: &TestWritePolicy) -> Result<(), ValidationError> {
        input.validate()
    }
}

type Record = ServiceRecord<ValidationFixture>;
type Result<T, E = Error<Infallible>> = std::result::Result<T, E>;

#[derive(Clone, Default)]
struct StorageSpy {
    calls: Arc<AtomicUsize>,
}

impl StorageSpy {
    fn unexpected_call(&self) -> Error<Infallible> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Error::Unsupported("unexpected storage call")
    }

    fn unexpected_batch(&self, count: usize) -> BatchResult<Record, Infallible> {
        Err(BatchError::Interrupted {
            error: self.unexpected_call(),
            outcomes: (0..count).map(|_| BatchOutcome::NotAttempted).collect(),
        })
    }
}

impl Storage<ValidationFixture> for StorageSpy {
    type Error = Infallible;

    fn get(&self, _id: &()) -> impl Future<Output = Result<Option<Record>>> + Send {
        immediate(Err(self.unexpected_call()))
    }

    fn get_many(
        &self,
        ids: Vec<()>,
    ) -> impl Future<Output = BatchResult<Record, Infallible>> + Send {
        immediate(self.unexpected_batch(ids.len()))
    }

    fn find(
        &self,
        _query: Query<(), ()>,
    ) -> impl Future<Output = Result<ServicePage<ValidationFixture>>> + Send {
        immediate(Err(self.unexpected_call()))
    }
}

impl CreateStorage<ValidationFixture> for StorageSpy {
    fn create(&self, _input: TestWritePolicy) -> impl Future<Output = Result<Record>> + Send {
        immediate(Err(self.unexpected_call()))
    }

    fn create_many(
        &self,
        inputs: Vec<TestWritePolicy>,
    ) -> impl Future<Output = BatchResult<Record, Infallible>> + Send {
        immediate(self.unexpected_batch(inputs.len()))
    }
}

impl UpdateStorage<ValidationFixture> for StorageSpy {
    fn update(
        &self,
        _id: (),
        _input: TestWritePolicy,
    ) -> impl Future<Output = Result<Record>> + Send {
        immediate(Err(self.unexpected_call()))
    }

    fn update_many(
        &self,
        inputs: Vec<((), TestWritePolicy)>,
    ) -> impl Future<Output = BatchResult<Record, Infallible>> + Send {
        immediate(self.unexpected_batch(inputs.len()))
    }
}

impl PatchStorage<ValidationFixture> for StorageSpy {
    fn patch(
        &self,
        _id: (),
        _input: TestWritePolicy,
    ) -> impl Future<Output = Result<Record>> + Send {
        immediate(Err(self.unexpected_call()))
    }

    fn patch_many(
        &self,
        inputs: Vec<((), TestWritePolicy)>,
    ) -> impl Future<Output = BatchResult<Record, Infallible>> + Send {
        immediate(self.unexpected_batch(inputs.len()))
    }
}

#[test]
fn validation_rejects_single_and_bulk_writes_before_storage() {
    use TestWritePolicy::{Allow, Reject};

    let storage = StorageSpy::default();
    let engine = ServiceEngine::<ValidationFixture, _>::new(storage.clone());
    assert!(matches!(
        ready(engine.create(Reject)),
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        ready(engine.update((), Reject)),
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        ready(engine.patch((), Reject)),
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        ready(engine.create_many(vec![Allow, Reject])),
        Err(BatchError::Validation { index: 1, .. })
    ));
    assert!(matches!(
        ready(engine.update_many(vec![((), Allow), ((), Reject)])),
        Err(BatchError::Validation { index: 1, .. })
    ));
    assert!(matches!(
        ready(engine.patch_many(vec![((), Allow), ((), Reject)])),
        Err(BatchError::Validation { index: 1, .. })
    ));
    assert_eq!(storage.calls.load(Ordering::Relaxed), 0);
}
