use std::{fmt, num::NonZeroU64, time::SystemTime};

use crate::ValidationError;

/// Contains at least one character; whitespace is preserved and counts as non-empty.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[cfg_attr(feature = "serde", derive(serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "String"))]
pub struct NonEmptyString(String);

impl NonEmptyString {
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        let value = value.into();
        if value.is_empty() {
            Err(ValidationError("must not be empty".into()))
        } else {
            Ok(Self(value))
        }
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl TryFrom<String> for NonEmptyString {
    type Error = ValidationError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<NonEmptyString> for String {
    fn from(value: NonEmptyString) -> Self {
        value.into_string()
    }
}

impl fmt::Display for NonEmptyString {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for NonEmptyString {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct Revision(NonZeroU64);

impl Revision {
    pub const INITIAL: Self = Self(NonZeroU64::MIN);

    #[must_use]
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Returns `None` when the revision space is exhausted.
    #[must_use]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

/// Identifies one creation of a record, even when an ID is reused after deletion.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct Incarnation(uuid::Uuid);

impl Incarnation {
    #[must_use]
    pub fn generate() -> Self {
        Self(uuid::Uuid::now_v7())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriteCondition {
    Revision(Revision),
    Observed {
        revision: Revision,
        incarnation: Incarnation,
    },
}

/// Adapters must atomically enforce every condition, including incarnation for observed-record targets.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteTarget<Id> {
    pub id: Id,
    condition: Option<WriteCondition>,
}

impl<Id> WriteTarget<Id> {
    #[must_use]
    pub const fn at_revision(id: Id, revision: Revision) -> Self {
        Self {
            id,
            condition: Some(WriteCondition::Revision(revision)),
        }
    }

    #[must_use]
    pub fn at_record<Data>(record: &Record<Id, Data>) -> Self
    where
        Id: Clone,
    {
        Self {
            id: record.id.clone(),
            condition: Some(WriteCondition::Observed {
                revision: record.metadata.revision,
                incarnation: record.metadata.incarnation,
            }),
        }
    }

    #[must_use]
    pub const fn expected_revision(&self) -> Option<Revision> {
        match self.condition {
            Some(
                WriteCondition::Revision(revision) | WriteCondition::Observed { revision, .. },
            ) => Some(revision),
            None => None,
        }
    }

    #[must_use]
    pub const fn expected_incarnation(&self) -> Option<Incarnation> {
        match self.condition {
            Some(WriteCondition::Observed { incarnation, .. }) => Some(incarnation),
            _ => None,
        }
    }
}

impl<Id> From<Id> for WriteTarget<Id> {
    fn from(id: Id) -> Self {
        Self {
            id,
            condition: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Patch<T> {
    #[default]
    Unchanged,
    Set(T),
}

impl<T> Patch<T> {
    #[must_use]
    pub const fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged)
    }

    #[must_use]
    pub fn apply(self, current: T) -> T {
        match self {
            Self::Unchanged => current,
            Self::Set(value) => value,
        }
    }
}

/// Serialise a set value directly. Omit unchanged fields at the containing schema.
#[cfg(feature = "serde")]
impl<T: serde::Serialize> serde::Serialize for Patch<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Set(value) => value.serialize(serializer),
            Self::Unchanged => Err(serde::ser::Error::custom("omit unchanged patch fields")),
        }
    }
}

#[cfg(feature = "serde")]
impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Patch<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self::Set)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Metadata {
    /// Generated once per creation and preserved by updates.
    pub incarnation: Incarnation,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
    pub revision: Revision,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record<Id, Data> {
    pub id: Id,
    pub data: Data,
    pub metadata: Metadata,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteReceipt<Id> {
    pub id: Id,
}

impl<Id, Data> From<Record<Id, Data>> for WriteReceipt<Id> {
    fn from(record: Record<Id, Data>) -> Self {
        Self { id: record.id }
    }
}

#[cfg(test)]
mod tests {
    use super::{NonEmptyString, NonZeroU64, Patch, Revision};

    #[test]
    fn non_empty_strings_reject_empty_values_without_trimming() {
        assert!(NonEmptyString::new("").is_err());
        assert_eq!(
            NonEmptyString::new("Mochi").expect("name").as_str(),
            "Mochi"
        );
        assert_eq!(
            NonEmptyString::new("猫")
                .expect("unicode name")
                .into_string(),
            "猫"
        );
        assert_eq!(NonEmptyString::new(" ").expect("whitespace").as_str(), " ");
    }

    #[cfg(feature = "serde")]
    #[test]
    fn deserialization_preserves_restricted_type_invariants() {
        assert!(serde_json::from_str::<NonEmptyString>("\"\"").is_err());
        assert!(serde_json::from_str::<Revision>("0").is_err());
        let name: NonEmptyString = serde_json::from_str("\"Mochi\"").expect("name");
        assert_eq!(
            serde_json::to_string(&name).expect("serialize"),
            "\"Mochi\""
        );
    }

    #[test]
    fn nullable_patches_distinguish_omission_clear_and_set() {
        assert_eq!(Patch::Unchanged.apply(Some(1)), Some(1));
        assert_eq!(Patch::Set(None).apply(Some(1)), None);
        assert_eq!(Patch::Set(Some(2)).apply(Some(1)), Some(2));
    }

    #[test]
    fn revisions_never_wrap() {
        assert_eq!(Revision::INITIAL.checked_next().map(Revision::get), Some(2));
        assert_eq!(Revision::new(NonZeroU64::MAX).checked_next(), None);
    }
}
