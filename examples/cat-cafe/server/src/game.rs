use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Cat {
    Miso,
    Mochi,
    Nori,
}

impl Cat {
    const ALL: [Self; 3] = [Self::Miso, Self::Mochi, Self::Nori];

    const fn initial_care(self) -> Care {
        match self {
            Self::Miso => Care::Feed,
            Self::Mochi => Care::Play,
            Self::Nori => Care::Rest,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Care {
    Feed,
    Play,
    Rest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Care(Care),
    Introduce,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Turn {
    pub cat: Cat,
    pub action: Action,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum TurnRejection {
    ShiftComplete,
    WrongCat,
    NotReady(Care),
    WrongCare { needed: Option<Care> },
}

const REQUESTS: [Cat; 5] = [Cat::Mochi, Cat::Miso, Cat::Nori, Cat::Miso, Cat::Mochi];

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Visits {
    requests: [Cat; 5],
    completed: Vec<Cat>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Needs {
    #[serde(deserialize_with = "Option::deserialize")]
    miso: Option<Care>,
    #[serde(deserialize_with = "Option::deserialize")]
    mochi: Option<Care>,
    #[serde(deserialize_with = "Option::deserialize")]
    nori: Option<Care>,
}

impl Needs {
    const fn get(&self, cat: Cat) -> Option<Care> {
        match cat {
            Cat::Miso => self.miso,
            Cat::Mochi => self.mochi,
            Cat::Nori => self.nori,
        }
    }

    const fn set(&mut self, cat: Cat, need: Option<Care>) {
        match cat {
            Cat::Miso => self.miso = need,
            Cat::Mochi => self.mochi = need,
            Cat::Nori => self.nori = need,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "StoredGame")]
pub struct Game {
    visits: Visits,
    needs: Needs,
}

#[derive(Deserialize)]
struct StoredGame {
    visits: Visits,
    needs: Needs,
}

impl TryFrom<StoredGame> for Game {
    type Error = &'static str;

    fn try_from(stored: StoredGame) -> Result<Self, Self::Error> {
        if !stored.visits.requests.starts_with(&stored.visits.completed) {
            return Err("completed visits must match the request sequence");
        }

        let game = Self {
            visits: stored.visits,
            needs: stored.needs,
        };

        if Cat::ALL.into_iter().any(|cat| {
            game.need(cat)
                .is_some_and(|need| need != game.required_care(cat))
        }) {
            return Err("cat needs must match their visit history");
        }
        if game.visitor().is_none()
            && game
                .visits()
                .last()
                .is_some_and(|&cat| game.need(cat) != Some(Care::Rest))
        {
            return Err("the last introduced cat must rest after the shift");
        }
        Ok(game)
    }
}

impl Game {
    pub(crate) const fn open() -> Self {
        Self {
            visits: Visits {
                requests: REQUESTS,
                completed: Vec::new(),
            },
            needs: Needs {
                miso: Some(Cat::Miso.initial_care()),
                mochi: Some(Cat::Mochi.initial_care()),
                nori: Some(Cat::Nori.initial_care()),
            },
        }
    }

    #[must_use]
    pub fn visits(&self) -> &[Cat] {
        &self.visits.completed
    }

    #[must_use]
    pub fn visitor(&self) -> Option<Cat> {
        self.visits.requests.get(self.visits().len()).copied()
    }

    #[must_use]
    pub const fn need(&self, cat: Cat) -> Option<Care> {
        self.needs.get(cat)
    }

    fn required_care(&self, cat: Cat) -> Care {
        if self.visits().contains(&cat) {
            Care::Rest
        } else {
            cat.initial_care()
        }
    }

    pub(crate) fn play(&self, turn: Turn) -> Result<Self, TurnRejection> {
        let guest = self.visitor().ok_or(TurnRejection::ShiftComplete)?;
        let need = self.need(turn.cat);
        let mut next = self.clone();
        match turn.action {
            Action::Care(care) if need == Some(care) => next.needs.set(turn.cat, None),
            Action::Care(_) => return Err(TurnRejection::WrongCare { needed: need }),
            Action::Introduce => {
                if let Some(need) = need {
                    return Err(TurnRejection::NotReady(need));
                }
                if turn.cat != guest {
                    return Err(TurnRejection::WrongCat);
                }
                next.visits.completed.push(turn.cat);
                next.needs.set(turn.cat, Some(Care::Rest));
            }
        }
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use mongodb::bson::{self, Bson};

    use super::*;

    fn play(game: &Game, cat: Cat, action: Action) -> Result<Game, TurnRejection> {
        game.play(Turn { cat, action })
    }

    #[test]
    fn care_and_introductions_require_the_right_cat_and_action() {
        let game = Game::open();
        assert_eq!(
            play(&game, Cat::Mochi, Action::Introduce),
            Err(TurnRejection::NotReady(Care::Play))
        );
        assert_eq!(
            play(&game, Cat::Mochi, Action::Care(Care::Feed)),
            Err(TurnRejection::WrongCare {
                needed: Some(Care::Play)
            })
        );
        let miso_ready = play(&game, Cat::Miso, Action::Care(Care::Feed)).expect("feed Miso");
        assert_eq!(
            play(&miso_ready, Cat::Miso, Action::Introduce),
            Err(TurnRejection::WrongCat)
        );
        assert_eq!(miso_ready.need(Cat::Mochi), Some(Care::Play));
        assert_eq!(game.need(Cat::Miso), Some(Care::Feed));
        assert_eq!(miso_ready.visits(), []);
    }

    #[test]
    fn complete_shift_requires_recovery_between_visits() {
        let mut game = Game::open();
        for (cat, care) in [
            (Cat::Mochi, Care::Play),
            (Cat::Miso, Care::Feed),
            (Cat::Nori, Care::Rest),
            (Cat::Miso, Care::Rest),
            (Cat::Mochi, Care::Rest),
        ] {
            assert_eq!(game.visitor(), Some(cat));
            assert_eq!(
                play(&game, cat, Action::Introduce),
                Err(TurnRejection::NotReady(care))
            );
            game = play(
                &play(&game, cat, Action::Care(care)).expect("care"),
                cat,
                Action::Introduce,
            )
            .expect("introduce");
            assert_eq!(game.need(cat), Some(Care::Rest));
        }
        assert_eq!(
            game.visits(),
            &[Cat::Mochi, Cat::Miso, Cat::Nori, Cat::Miso, Cat::Mochi]
        );
        assert_eq!(game.visitor(), None);
        assert_eq!(
            play(&game, Cat::Mochi, Action::Care(Care::Rest)),
            Err(TurnRejection::ShiftComplete)
        );
    }

    #[test]
    fn persisted_visits_must_be_a_valid_prefix() {
        let ready = play(&Game::open(), Cat::Mochi, Action::Care(Care::Play)).expect("care");
        let game = play(&ready, Cat::Mochi, Action::Introduce).expect("introduce");
        let mut stored = bson::to_document(&game).expect("serialize");
        assert_eq!(
            bson::from_document::<Game>(stored.clone()).expect("deserialize"),
            game
        );
        stored
            .get_document_mut("visits")
            .expect("visits")
            .insert("completed", vec![Bson::String("Miso".into())]);
        assert!(bson::from_document::<Game>(stored).is_err());
    }

    #[test]
    fn missing_and_impossible_persisted_needs_are_rejected() {
        let game = Game::open();
        let stored = bson::to_document(&game).expect("serialize");

        let mut missing = stored.clone();
        missing
            .get_document_mut("needs")
            .expect("needs")
            .remove("mochi");
        assert!(bson::from_document::<Game>(missing).is_err());

        let mut wrong_initial_care = stored;
        wrong_initial_care
            .get_document_mut("needs")
            .expect("needs")
            .insert("mochi", "Feed");
        assert!(bson::from_document::<Game>(wrong_initial_care).is_err());

        let ready = play(&game, Cat::Mochi, Action::Care(Care::Play)).expect("care");
        let stored = bson::to_document(&ready).expect("serialize");
        assert_eq!(
            bson::from_document::<Game>(stored).expect("ready cat round trip"),
            ready
        );

        let introduced = play(&ready, Cat::Mochi, Action::Introduce).expect("introduce");
        let mut wrong_recovery = bson::to_document(&introduced).expect("serialize");
        wrong_recovery
            .get_document_mut("needs")
            .expect("needs")
            .insert("mochi", "Play");
        assert!(bson::from_document::<Game>(wrong_recovery).is_err());
    }

    #[test]
    fn completed_shift_cannot_have_a_ready_last_cat() {
        let mut stored = bson::to_document(&Game::open()).expect("serialize");
        stored
            .get_document_mut("visits")
            .expect("visits")
            .insert("completed", bson::to_bson(&REQUESTS).expect("requests"));
        let needs = stored.get_document_mut("needs").expect("needs");
        needs.insert("miso", "Rest");
        needs.insert("mochi", "Rest");
        assert!(bson::from_document::<Game>(stored.clone()).is_ok());

        stored
            .get_document_mut("needs")
            .expect("needs")
            .insert("mochi", Bson::Null);
        assert!(bson::from_document::<Game>(stored).is_err());
    }
}
