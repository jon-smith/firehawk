use std::future::{Future, ready};

use firehawk::{
    Mutation, PatchCheck, Policy, PolicyError, RemoveCheck, Service, ServiceQuery, UpdateCheck,
};

pub struct AllowAll;

impl<S: Service> Policy<S> for AllowAll {
    type Context = ();

    fn before_get(
        &self,
        (): &(),
        _: &[&S::Id],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_find(
        &self,
        (): &(),
        query: ServiceQuery<S>,
    ) -> impl Future<Output = Result<ServiceQuery<S>, PolicyError>> + Send {
        ready(Ok(query))
    }

    fn before_create(
        &self,
        (): &(),
        _: &[&S::Create],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_update(
        &self,
        (): &(),
        _: &[UpdateCheck<'_, S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_patch(
        &self,
        (): &(),
        _: &[PatchCheck<'_, S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_remove(
        &self,
        (): &(),
        _: &[RemoveCheck<'_, S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }

    fn before_atomic(
        &self,
        (): &(),
        _: &[Mutation<S>],
    ) -> impl Future<Output = Result<(), PolicyError>> + Send {
        ready(Ok(()))
    }
}
