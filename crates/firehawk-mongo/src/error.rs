use std::{error::Error as StdError, fmt};

use mongodb::bson;

#[derive(Clone, Debug)]
pub enum MongoError {
    Driver(Box<mongodb::error::Error>),
    Encode(Box<bson::ser::Error>),
    Decode(Box<bson::de::Error>),
    InvalidConfiguration(&'static str),
    InvalidSchema(&'static str),
    InvalidRecord(&'static str),
}

impl fmt::Display for MongoError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Driver(error) => error.fmt(formatter),
            Self::Encode(error) => error.fmt(formatter),
            Self::Decode(error) => error.fmt(formatter),
            Self::InvalidConfiguration(message)
            | Self::InvalidSchema(message)
            | Self::InvalidRecord(message) => formatter.write_str(message),
        }
    }
}

impl StdError for MongoError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Driver(error) => Some(error.as_ref()),
            Self::Encode(error) => Some(error.as_ref()),
            Self::Decode(error) => Some(error.as_ref()),
            Self::InvalidConfiguration(_) | Self::InvalidSchema(_) | Self::InvalidRecord(_) => None,
        }
    }
}

impl From<mongodb::error::Error> for MongoError {
    fn from(error: mongodb::error::Error) -> Self {
        Self::Driver(Box::new(error))
    }
}

impl From<bson::ser::Error> for MongoError {
    fn from(error: bson::ser::Error) -> Self {
        Self::Encode(Box::new(error))
    }
}

impl From<bson::de::Error> for MongoError {
    fn from(error: bson::de::Error) -> Self {
        Self::Decode(Box::new(error))
    }
}
